# vrpc/adapter.py

"""
VrpcAdapter keeps what a program offers - classes, and the instances made of
them - and calls it for the requests an agent hands over.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import importlib.util
import inspect
import json
import logging
import os
import sys
import typing
from collections.abc import Callable, Sequence
from functools import partial
from pathlib import Path
from typing import Any

from docstring_parser import parse
from nanoid import generate as nanoid
from pyee.asyncio import AsyncIOEventEmitter

from . import _function_list, _json, _pattern, registrations
from ._json import quoted
from .registrations import Registrations
from .types import MetaData

logger = logging.getLogger(__name__)

# What every class offers besides its own static functions (protocol, 5.2)
_RESERVED = [
    "__createIsolated__",
    "__createShared__",
    "__callAll__",
    "__callMatching__",
    "__delete__",
]

# The functions of an event emitter that take a listener back, as Node.js
# names them and as pyee does
_REMOVERS = {"off", "removeListener", "remove_listener"}
_REMOVE_ALL = {"removeAllListeners", "remove_all_listeners"}

# What an EventEmitter of pyee offers to others: its own listeners to each.
# Its emit() would fake events to every subscriber (protocol, SEC-3).
_EMITTER_FUNCTIONS = {
    "on",
    "add_listener",
    "once",
    "remove_listener",
    "remove_all_listeners",
}


class VrpcAdapter:
    """
    Keeps what a program offers and calls it, as VrpcAdapter.js does. There
    is one adapter for a program: the class is not instantiated, all its
    functions are those of the class itself.

        VrpcAdapter.register(Calc)
        calc = VrpcAdapter.create("Calc", "calc-1", [4])
    """

    # --- Static Member Initialization ---
    _function_registry: dict[str, dict[str, Any]] = {}
    _instances: dict[str, dict[str, Any]] = {}
    _emitter = AsyncIOEventEmitter()
    _callback: Callable[[dict[str, Any]], Any] | None = None
    _correlation_id = 0
    # Tells the promises of this process from those of every other (CALL-6)
    _process_id = nanoid(size=8)
    # The tasks that wait for promises: a loop does not keep them by itself
    _pending: set[Any] = set()
    # The book of who listens to which event (protocol, section 12)
    _registrations: Registrations | None = None
    _must_track_client = False
    # How long a deleted instance gets to give back what it holds, in seconds
    dispose_timeout: float = 10
    # Functions that should not be exposed via RPC
    _blacklist = {
        "__init__",
        "__new__",
        "__str__",
        "__repr__",
        "__dict__",
        "__module__",
        "__weakref__",
        "__doc__",
        "__hash__",
        "__eq__",
        "__lt__",
        "__le__",
        "__gt__",
        "__ge__",
        "__getattribute__",
        "__setattr__",
        "__delattr__",
        "__dir__",
    }

    # --- Public API ---

    @staticmethod
    def _beside(path, depth=2):
        """
        A path as the file that names it means it: one that is not absolute
        starts where that file is, wherever the program was started from
        """
        path = Path(path)
        if path.is_absolute():
            return path
        naming = Path(sys._getframe(depth).f_code.co_filename)
        # (code that is in no file, typed at a prompt say, is where the
        # program runs)
        return (naming.parent if naming.is_file() else Path.cwd()) / path

    @classmethod
    def add_plugin_path(
        cls, dir_path: str | os.PathLike[str], max_level: float = float("inf")
    ) -> None:
        """
        Runs the Python files of a directory and of those below it, as deep
        as told: what they register is offered.

        :param dir_path: absolute, or from where the file is that calls this
        :param max_level: how deep to descend, 0 for the directory alone
        """
        root = cls._beside(dir_path)
        if not root.is_dir():
            raise FileNotFoundError(f"No such directory: {root}")
        cls._add_plugins(root, max_level)

    @classmethod
    def _add_plugins(cls, directory, levels):
        for path in sorted(directory.iterdir()):
            if path.is_dir():
                if levels > 0:
                    cls._add_plugins(path, levels - 1)
            elif path.suffix == ".py":
                cls._run_file(path)

    @staticmethod
    def _run_file(path):
        """Runs a Python file as a module named like it, and returns that module"""
        spec = importlib.util.spec_from_file_location(path.stem, path)
        if spec is None or spec.loader is None:
            raise ImportError(f"Cannot load {path}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    @classmethod
    def register(
        cls,
        code: type | str,
        only_public: bool = True,
        schema: dict[str, Any] | None = None,
        meta: MetaData | None = None,
        include: Sequence[str] | None = None,
        exclude: Sequence[str] | None = None,
    ) -> None:
        """
        Registers a class, given as the class or as the path of the file that
        defines it: absolute, or from where the file is that registers it.

        :param only_public: functions whose name begins with an underscore
            are not offered
        :param schema: a JSON Schema the first argument of the constructor is
            validated against, and whose defaults it gets. Needs the package
            jsonschema (`pip install vrpc[schema]`).
        :param meta: declares meta data per function for code whose
            docstrings cannot carry it, merged over what the docstrings give,
            e.g. `{"read": {"nosideeffects": True}}`
        :param include: offers these functions and no other. `@nosideeffects`
            stands for all that are declared free of side effects, `@create`
            (or `@createShared`, `@createIsolated`) and `@delete` for making
            and deleting instances by request.
        :param exclude: offers all functions but these
        """
        options = (only_public, schema, meta, include, exclude)
        if isinstance(code, str):
            abs_path = cls._beside(code).resolve()
            if not abs_path.is_file() and abs_path.suffix != ".py":
                abs_path = abs_path.with_name(f"{abs_path.name}.py")
            if not abs_path.is_file():
                raise FileNotFoundError(f"No such file: {abs_path}")
            module_name = abs_path.stem
            module = cls._run_file(abs_path)

            # the class named like its file, else the first the file defines
            found = getattr(module, module_name, None)
            if not inspect.isclass(found):
                found = next(
                    (
                        obj
                        for _, obj in inspect.getmembers(module, inspect.isclass)
                        if obj.__module__ == module_name
                    ),
                    None,
                )
            if found is None:
                raise ValueError(f"No class is defined in {abs_path}")
            cls._register_class(found, *options)
        elif inspect.isclass(code):
            cls._register_class(code, *options)
        else:
            raise TypeError("Registration requires a class or a module path string.")

    @classmethod
    def register_instance(
        cls,
        obj: object,
        class_name: str,
        instance: str,
        only_public: bool = True,
        meta: MetaData | None = None,
        include: Sequence[str] | None = None,
        exclude: Sequence[str] | None = None,
    ) -> None:
        """
        Registers an object the program made itself as an instance of a
        class of that name. No request makes or deletes instances of it;
        `meta`, `include` and `exclude` are those of register().
        """
        what = f"instance {quoted(instance)} of class {quoted(class_name)}"
        selection = _function_list.given(include, exclude, what)
        # the instance's name is no class's, and the class's name no instance's
        cls._check_instance_name(instance)
        registered = cls._function_registry.get(class_name)
        if not registered:
            if class_name == instance:
                raise ValueError(
                    f"Invalid instance name: {quoted(instance)} is the name of a class"
                )
            cls._check_class_name(class_name)
        member_functions = cls._extract_functions(type(obj), only_public)[0]
        # what the object itself was given to offer, next to its class
        for name, value in vars(obj).items() if hasattr(obj, "__dict__") else ():
            is_offered = inspect.isfunction(value) or inspect.ismethod(value)
            if is_offered and name not in member_functions:
                if not (only_public and name.startswith("_")):
                    member_functions.append(name)
        documented = cls._parse_docstrings(type(obj), only_public)
        documented.pop("__createShared__", None)
        meta = cls._compose_meta(type(obj), documented, meta, member_functions)
        if selection:
            _, member_functions, meta = _function_list.publish(
                selection, [], member_functions, meta, what
            )
        if not registered:
            cls._function_registry[class_name] = {
                # no request makes instances of it
                "Klass": None,
                "static_functions": [],
                "member_functions": member_functions,
                "schema": None,
                "meta": meta,
                "listed": bool(selection),
            }
            cls._registered(class_name, None)
        elif selection and set(registered["member_functions"]) != set(member_functions):
            # the class publishes what its registration said: a list that
            # says otherwise would be read by nobody
            option = "include" if include is not None else "exclude"
            raise ValueError(
                f"Cannot register {what}: the class is registered and publishes"
                f" other functions than `{option}` says"
            )

        # a name that was another class's leaves that class
        replaced = cls._instances.get(instance)
        is_moved = replaced is not None and replaced["class_name"] != class_name
        if is_moved:
            cls._instance_gone(instance, replaced)
        cls._instances[instance] = {
            "instance": obj,
            "class_name": class_name,
            "is_isolated": False,
            "owner": None,
            "told": replaced is not None and not is_moved and replaced["told"],
        }
        cls._instance_new(instance)

    @classmethod
    def create(
        cls,
        class_name: str,
        instance: str | None = None,
        args: Sequence[Any] | None = None,
        is_isolated: bool = False,
    ) -> Any:
        """
        Creates an instance and returns it. One that exists under the name is
        returned as it is: nothing is constructed (protocol, INST-4).
        """
        if instance is None:
            instance = nanoid(size=8)
        json_obj = {"c": class_name, "a": [instance, *(args or [])]}
        return cls._handle_create(json_obj, is_isolated)

    @classmethod
    def delete(cls, instance: str | object) -> bool:
        """
        Deletes an instance, given by its name or as the object itself, and
        returns whether there was one. What it holds it gives back through
        aclose() or close(), or as the end of a with statement would.
        """
        if isinstance(instance, str):
            return cls._delete(instance)
        elif isinstance(instance, object):
            for name, data in list(cls._instances.items()):
                if data["instance"] is instance:
                    return cls._delete(name)
        return False

    @classmethod
    def on(cls, event: str, listener: Callable[[dict[str, Any]], Any]) -> None:
        """
        Calls a function when something happens:

        'register' ({className}): a class is offered, or offered anew
        'create' ({className, instance, isIsolated, args}): a request, or
          create(), made an instance
        'instanceNew' and 'instanceGone' ({className, instance, isIsolated,
          owner}): an instance is there, or gone, by whichever door
        'beforeDelete' and 'delete' ({className, instance}): a request
          deletes an instance
        'disposeFailed' ({className, instance, error}): a deleted instance
          could not give back what it holds
        """
        cls._emitter.on(event, listener)

    @classmethod
    def once(cls, event: str, listener: Callable[[dict[str, Any]], Any]) -> None:
        """Calls a function the next time something happens, see on()"""
        cls._emitter.once(event, listener)

    @classmethod
    def off(cls, event: str, listener: Callable[[dict[str, Any]], Any]) -> None:
        """Takes back a function given to on() or once()"""
        cls._emitter.remove_listener(event, listener)

    @classmethod
    def remove_all_listeners(cls, event: str | None = None) -> None:
        """Takes back every function given to on() or once(): of one event, or of all"""
        cls._emitter.remove_all_listeners(event)

    @classmethod
    def get_meta_data(cls, class_name: str) -> MetaData:
        """
        What a class says about its functions, from its docstrings and the
        `meta` of its registration; nothing for a class that is not offered
        """
        entry = cls._function_registry.get(class_name)
        if entry and "meta" in entry:
            return entry["meta"]
        return {}

    @classmethod
    def get_instance(cls, instance_name: str) -> Any:
        """The instance of that name itself; raises a ValueError when there is none"""
        entry = cls._instances.get(instance_name)
        if entry:
            return entry["instance"]
        raise ValueError(f"Could not find instance: {instance_name}")

    @classmethod
    def get_available_classes(cls) -> list[str]:
        """The classes that are offered, in the order they were registered"""
        return list(cls._function_registry)

    @classmethod
    def get_available_instances(cls, class_name: str) -> list[str]:
        """The shared instances of a class, in the order they were made"""
        return [
            name
            for name, data in cls._instances.items()
            if data["class_name"] == class_name and not data["is_isolated"]
        ]

    @classmethod
    def on_callback(cls, callback: Callable[[dict[str, Any]], Any] | None) -> None:
        """
        Names the function that gets what a call has to tell after its
        answer: the result of a promise, a callback, an event - each as the
        message that is to be sent. An agent sets itself.
        """
        cls._callback = callback

    @classmethod
    def call(cls, json_string: str) -> str:
        """
        Takes a request as a JSON string and returns the answer as one. What
        is not there at once - a promise, a callback, an event - goes to the
        function given to on_callback().
        """
        json_obj = json.loads(json_string)
        cls._call(json_obj)
        if json_obj.get("r") is None:
            # a function that returned nothing has nothing to tell
            json_obj.pop("r", None)
        return cls._encode(json_obj)

    # --- Private Registration & Parsing Implementation ---

    @classmethod
    def _check_class_name(cls, class_name):
        """A class under the name of an instance would take its requests (TOP-4)"""
        if class_name in cls._instances:
            raise ValueError(
                f"Cannot register class {quoted(class_name)}: an instance has that name"
            )

    @classmethod
    def _check_instance_name(cls, name):
        """What a topic level can be, and no class of the same name (TOP-4)"""
        if (
            not isinstance(name, str)
            or not name
            or name == "__static__"
            or any(character in name for character in "/+#*")
        ):
            raise ValueError(f"Invalid instance name: {quoted(name)}")
        if name in cls._function_registry:
            raise ValueError(
                f"Invalid instance name: {quoted(name)} is the name of a class"
            )

    @classmethod
    def _check_owner(cls, name, sender):
        """An isolated instance serves the connection that created it (INST-3)"""
        known = cls._instances.get(name)
        if known and known["is_isolated"] and known["owner"] not in (None, sender):
            raise PermissionError(
                f"Instance '{name}' is isolated to another connection"
            )

    @classmethod
    def _register_class(
        cls, klass, only_public, schema, declared=None, include=None, exclude=None
    ):
        class_name = klass.__name__
        what = f"class {quoted(class_name)}"
        selection = _function_list.given(include, exclude, what)
        previous = cls._function_registry.get(class_name)
        cls._check_same_code(klass, previous, what)
        if schema is not None:
            cls._validator(schema)
        member_functions, static_functions = cls._extract_functions(klass, only_public)
        static_functions += _RESERVED

        meta = cls._compose_meta(
            klass,
            cls._parse_docstrings(klass, only_public),
            declared,
            static_functions + member_functions,
        )
        if selection:
            # a class offered in part lists what it offers, and nothing else
            # is reached (protocol, section 16.5)
            static_functions, member_functions, meta = _function_list.publish(
                selection, static_functions, member_functions, meta, what
            )

        cls._check_class_name(class_name)
        cls._function_registry[class_name] = {
            "Klass": klass,
            "static_functions": static_functions,
            "member_functions": member_functions,
            "schema": schema,
            "meta": meta,
            "listed": bool(selection),
        }
        cls._registered(class_name, previous)

    @classmethod
    def _check_same_code(cls, klass, previous, what):
        """
        Instances are judged by what their class publishes: other code under
        the name of a class that has instances would publish what they are
        not
        """
        if not previous or previous["Klass"] is None or previous["Klass"] is klass:
            return
        instances = [
            name
            for name, data in cls._instances.items()
            if data["class_name"] == klass.__name__
        ]
        if instances:
            named = ", ".join(instances[:5]) + (", ..." if len(instances) > 5 else "")
            raise ValueError(
                f"Cannot register {what} again with other code while it has"
                f" instances ({named}): delete them first"
            )

    @classmethod
    def _registered(cls, class_name, previous):
        """
        A class is offered. One that was offered before may offer less now:
        who subscribed to what it no longer offers is told (AG-16, EV-18).
        """
        if previous:
            entry = cls._function_registry[class_name]
            end = {"reason": "no longer offered", "by": "agent"}
            cls._registrations.end_functions(
                class_name, lambda name: name not in entry["static_functions"], end
            )
            for name, data in list(cls._instances.items()):
                if data["class_name"] == class_name:
                    cls._registrations.end_functions(
                        name, lambda f: f not in entry["member_functions"], end
                    )
        cls._emitter.emit("register", {"className": class_name})

    @classmethod
    def _instance_new(cls, name):
        """Tells of an instance, once: by whichever door it came"""
        known = cls._instances.get(name)
        if not known or known["told"]:
            return
        known["told"] = True
        cls._emitter.emit("instanceNew", cls._told(name, known))

    @classmethod
    def _instance_gone(cls, name, known):
        """An instance that was told of is gone, by whichever door it went"""
        if not known["told"]:
            return
        known["told"] = False
        cls._emitter.emit("instanceGone", cls._told(name, known))

    @staticmethod
    def _told(name, known):
        return {
            "className": known["class_name"],
            "instance": name,
            "isIsolated": known["is_isolated"],
            "owner": known["owner"],
        }

    @classmethod
    def _parse_docstrings(cls, klass, only_public=True):
        """
        What the docstrings and the signatures of a class say about its
        functions (protocol, section 16.3). Returns the meta data, with the
        names of the functions a `:private:` field keeps inside under None.
        """
        meta = {}
        empty = inspect.Parameter.empty

        def type_name(annotation, documented):
            if annotation is empty:
                return documented or ""
            return getattr(annotation, "__name__", None) or str(annotation)

        def callback_of(annotation, name):
            """The signature a function-typed parameter is called with, if it says one"""
            call = None
            if inspect.isclass(annotation):
                # a class that says how it is called, a typing.Protocol say
                call = annotation.__dict__.get("__call__")
            if call is not None:
                described = describe_function(call, True, inspect.getdoc(call))
                documented = inspect.getdoc(annotation)
                short = parse(documented).short_description if documented else None
                return {
                    "name": annotation.__name__,
                    "description": short or described["description"],
                    "params": described["params"],
                }
            if typing.get_origin(annotation) is not None and str(annotation).startswith(
                ("typing.Callable", "collections.abc.Callable")
            ):
                taken = (typing.get_args(annotation) or [[]])[0]
                if not isinstance(taken, (list, tuple)):
                    return None
                return {
                    "name": name,
                    "description": "",
                    "params": [
                        {
                            "name": f"arg{position}",
                            "optional": False,
                            "description": "",
                            "type": type_name(kind, None),
                        }
                        for position, kind in enumerate(taken)
                    ],
                }
            return None

        def describe_function(function, is_member, doc):
            parsed = parse(doc or "")
            try:
                signature = inspect.signature(function)
                parameters = list(signature.parameters.values())
                returns = signature.return_annotation
            except (ValueError, TypeError):
                parameters, returns = [], empty
            # the object itself is no argument of a call
            signed = {p.name: p for p in (parameters[1:] if is_member else parameters)}
            params = []
            for documented in parsed.params:
                signed_as = signed.get(documented.arg_name)
                default = signed_as.default if signed_as else empty
                annotation = signed_as.annotation if signed_as else empty
                param = {
                    "name": documented.arg_name,
                    "optional": default is not empty,
                    "description": documented.description or "",
                    "type": type_name(annotation, documented.type_name),
                }
                if default is not empty:
                    # as written in the code
                    param["defaultValue"] = repr(default)
                callback = callback_of(annotation, documented.arg_name)
                if callback:
                    param["callback"] = callback
                params.append(param)
            ret = None
            if returns is None or returns is type(None):
                returns = empty
            if parsed.returns or returns is not empty:
                documented = parsed.returns.type_name if parsed.returns else None
                description = parsed.returns.description if parsed.returns else ""
                ret = {
                    "description": description or "",
                    "type": type_name(returns, documented),
                }
            description = parsed.short_description or parsed.long_description or ""
            entry = {"description": description, "params": params, "ret": ret}
            fields = {m.args[0]: m.description for m in parsed.meta if m.args}
            # a `:nosideeffects:` field, JSDoc's @nosideeffects: calling the
            # function changes nothing another caller, a device or storage
            # could observe
            if "nosideeffects" in fields:
                entry["nosideeffects"] = True
            # a function on its way out says so, and what to use instead:
            # `.. deprecated::` or a `:deprecated:` field
            if parsed.deprecation or "deprecated" in fields:
                said = fields.get("deprecated")
                if parsed.deprecation:
                    said = parsed.deprecation.description
                entry["deprecated"] = " ".join(said.split()) if said else True
            if "private" in fields:
                entry["private"] = True
            return entry

        def describe(name, is_member):
            """What is said about a function of the class, or None without docstring"""
            doc, is_own = cls._docstring(klass, name)
            if not doc:
                return None
            entry = describe_function(getattr(klass, name), is_member, doc)
            if not is_own:
                # the documentation of the function it overrides counts, but
                # not that promise: it was made for other code
                entry.pop("nosideeffects", None)
            return entry

        # the constructor an instance is made with: the class's own, or the
        # one it inherits
        constructor = describe("__init__", True)
        if constructor:
            constructor.pop("nosideeffects", None)
            constructor.pop("private", None)
            constructor["params"].insert(
                0,
                {
                    "name": "instanceName",
                    "optional": False,
                    "description": "Name of the instance to be created",
                    "type": "string",
                },
            )
            meta["__createShared__"] = constructor

        member_functions, static_functions = cls._extract_functions(
            klass, only_public, with_private=True
        )
        for name in member_functions + static_functions:
            if cls._is_of_emitter(klass, name):
                # what pyee says about its own functions is not the class's
                continue
            entry = describe(name, name in member_functions)
            if entry and entry.pop("private", False) and only_public:
                # stays inside, as a name with an underscore does
                meta[name] = None
            elif entry:
                meta[name] = entry
        return meta

    @classmethod
    def _docstring(cls, klass, name):
        """
        The docstring of a function, and whether it is its own: one that has
        none takes that of the function it overrides. What Python itself
        says about the functions every object has is none.
        """
        is_own = True
        for base in klass.__mro__:
            if base is object:
                break
            raw = base.__dict__.get(name)
            if raw is None:
                continue
            function = getattr(raw, "__func__", raw)
            if getattr(function, "__doc__", None):
                return inspect.cleandoc(function.__doc__), is_own
            is_own = False
        return None, False

    @classmethod
    def _compose_meta(cls, klass, documented, declared, published):
        """
        The meta data a class publishes: what its docstrings give, with the
        meta data declared at registration merged over it function by
        function, for the published functions only. Only a function that is
        declared free of side effects says so, and one nothing is said about
        is not there.
        """
        merged = {}
        if cls._is_emitter(klass):
            # an event emitter's own functions give each caller its own
            # listeners and take them back: they change nothing for others
            for name in _EMITTER_FUNCTIONS:
                if cls._is_of_emitter(klass, name):
                    merged[name] = {"nosideeffects": True}
        for layer in (documented or {}, declared or {}):
            for name, fields in layer.items():
                if fields is None:
                    continue
                merged[name] = {**merged.get(name, {}), **fields}
                if merged[name].get("nosideeffects") is not True:
                    merged[name].pop("nosideeffects", None)
                if not merged[name]:
                    del merged[name]
        return {
            name: entry
            for name, entry in merged.items()
            if name == "__createShared__" or name in published
        }

    # --- Private Execution Handling ---

    @classmethod
    def _call(cls, json_obj):
        """
        Executes a request and writes its result or its error into it. Returns
        whether its sender holds something from now on that ends with it.
        """
        cls._must_track_client = False
        # the answer is what the call yields, never what the request brought
        json_obj.pop("r", None)
        json_obj.pop("e", None)
        handlers = {
            "__createIsolated__": partial(cls._handle_create, is_isolated=True),
            "__createShared__": partial(cls._handle_create, is_isolated=False),
            "__delete__": cls._handle_delete,
            "__callAll__": cls._handle_call_all,
            "__callMatching__": cls._handle_call_matching,
            "__unsubscribe__": cls._handle_unsubscribe,
            "__registrations__": cls._handle_registrations,
            "__end__": cls._handle_end,
        }
        try:
            # no arguments are none (protocol, MSG-3)
            if not isinstance(json_obj.setdefault("a", []), list):
                raise TypeError("The arguments of a request must be an array")
            function = json_obj.get("f")
            cls._check_listed(json_obj.get("c"), function)
            is_named = isinstance(function, str)
            handlers.get(function if is_named else None, cls._handle_call)(json_obj)
        except Exception as e:
            logger.debug(f"A request failed: {e}", exc_info=True)
            json_obj.pop("r", None)
            json_obj["e"] = _json.wire_error(e)
        return cls._must_track_client

    @classmethod
    def _check_listed(cls, class_name, function):
        """
        Refuses a request for one of the protocol's own functions that the
        class's list leaves out: it is answered as for a function the class
        does not have (CALL-1). A class registered without a list offers
        them all. create() and delete() of the program itself never come
        here: a call inside the process is no request.
        """
        entry = cls._function_registry.get(class_name)
        if not entry or not entry["listed"] or function not in _RESERVED:
            return
        if function not in entry["static_functions"]:
            raise AttributeError(f"Could not find function: {function}")

    @classmethod
    def _handle_create(cls, json_obj, is_isolated):
        class_name = json_obj["c"]
        name = json_obj["a"][0] if json_obj["a"] else None
        args = json_obj["a"][1:]
        cls._check_instance_name(name)
        known = cls._instances.get(name)
        if known:
            # nothing is constructed for a name that exists (INST-4)
            if known["is_isolated"] != is_isolated:
                kind = "an isolated" if known["is_isolated"] else "a shared"
                raise ValueError(f"Instance '{name}' exists as {kind} instance")
            cls._check_owner(name, json_obj.get("s"))
            json_obj["r"] = name
            return known["instance"]
        sender = json_obj.get("s")
        instance = cls._create(class_name, *args)
        cls._instances[name] = {
            "instance": instance,
            "class_name": class_name,
            "is_isolated": is_isolated,
            # who made it with a request; one the program made is nobody's
            "owner": sender if is_isolated and isinstance(sender, str) else None,
            "told": False,
        }
        cls._emitter.emit(
            "create",
            {
                "className": class_name,
                "instance": name,
                "isIsolated": is_isolated,
                "args": args,
            },
        )
        # a listener of 'create' may refuse the instance: told is what stays
        cls._instance_new(name)
        json_obj["r"] = name
        return instance

    @classmethod
    def _handle_delete(cls, json_obj):
        name = json_obj["a"][0] if json_obj["a"] else None
        known = cls._instances.get(name) if isinstance(name, str) else None
        if known:
            # a delete names the instance's own class: the class info of
            # that class is what announces it gone
            if known["class_name"] != json_obj["c"]:
                raise ValueError(f"Instance '{name}' is not of class '{json_obj['c']}'")
            cls._check_owner(name, json_obj.get("s"))
        event = {"instance": name, "className": json_obj["c"]}
        cls._emitter.emit("beforeDelete", event)
        is_ended, disposal = cls._end(name) if known else (False, None)
        cls._emitter.emit("delete", event)
        if disposal is None:
            json_obj["r"] = is_ended
        else:
            # Answered once the object gave back what it holds, so that a
            # constructor right after it never meets a port or a session
            # the old object still has (INST-6)
            cls._settle(json_obj, disposal)

    @classmethod
    def _handle_unsubscribe(cls, json_obj):
        """Withdraws subscriptions of the sender, wherever it holds them (EV-14)"""
        # (at one instance means an instance: what is held on a class
        # itself is withdrawn by its id alone)
        entries = [
            entry
            for entry in json_obj["a"]
            if not (
                isinstance(entry, dict)
                and entry.get("context") in cls._function_registry
            )
        ]
        cls._registrations.unsubscribe(entries, json_obj.get("s"))
        json_obj["r"] = True

    @classmethod
    def _handle_registrations(cls, json_obj):
        """Lists the registrations of a class or of an instance (EV-19)"""
        cls._check_owner(json_obj["c"], json_obj.get("s"))
        json_obj["r"] = cls._registrations.list(json_obj["c"])

    @classmethod
    def _handle_end(cls, json_obj):
        """Ends a registration for all its subscriptions (EV-20)"""
        cls._check_owner(json_obj["c"], json_obj.get("s"))
        given = json_obj["a"]
        function = given[0] if given else None
        # (no arguments are none, null is one)
        args = given[1] if len(given) > 1 else []
        by = given[2] if len(given) > 2 else None
        json_obj["r"] = cls._registrations.end(json_obj["c"], function, args, by)

    @classmethod
    def _handle_call(cls, json_obj):
        context_name = json_obj.get("c")
        func_name = json_obj.get("f")
        args = json_obj["a"]
        # an isolated instance answers the connection that created it only
        cls._check_owner(context_name, json_obj.get("s"))

        # Taking all listeners back withdraws what the sender subscribed of
        # that event. The emitter itself is never touched: it holds the
        # listeners of others, and its own (protocol, EV-15).
        if func_name in _REMOVE_ALL:
            cls._registrations.withdraw_event(
                context_name, args[0] if args else None, json_obj.get("s")
            )
            json_obj["r"] = True
            return

        # Only what the class info lists is reached, whatever the object
        # behind the context happens to have (protocol, CALL-1, SEC-3)
        is_static = context_name in cls._function_registry
        if is_static:
            entry = cls._function_registry[context_name]
            target = entry["Klass"]
            listed = [f for f in entry["static_functions"] if f not in _RESERVED]
        elif context_name in cls._instances:
            target = cls._instances[context_name]["instance"]
            listed = cls._functions_of(context_name)
        else:
            raise ValueError(f"Could not find context: {context_name}")

        # a call that carries subscription ids subscribes, or withdraws
        # (protocol, CALL-8, CALL-9, EV-16)
        if Registrations.carries_event_ids(args):
            is_remover = isinstance(func_name, str) and registrations.is_remover(
                func_name, json_obj.get("v")
            )
            if not is_remover and func_name not in listed:
                raise AttributeError(f"Could not find function: {func_name}")
            cls._settle(
                json_obj, cls._subscribe(json_obj, context_name, target, listed)
            )
            return
        if func_name not in listed:
            raise AttributeError(f"Could not find function: {func_name}")
        unwrapped = cls._unwrap_arguments(json_obj, func_name)
        # Taking back a listener the adapter does not hold: the subscription
        # outlived a restart of this agent, or the request sent no listener
        # at all. There is nothing to take back, and an event emitter would
        # fail on a listener that is no function. Only a call with a place
        # for a listener is such a remover: a class's own off() - a lamp, a
        # relay - takes no event and no listener, and is called.
        if (
            func_name in _REMOVERS
            and len(unwrapped) >= 2
            and not callable(unwrapped[1])
        ):
            json_obj["r"] = True
            return

        func = getattr(target, func_name, None)
        if not callable(func):
            raise AttributeError(f"Could not find function: {func_name}")
        result = func(*unwrapped)
        if not is_static:
            result = cls._sanitize(result, unwrapped)
        cls._settle(json_obj, result)

    @classmethod
    def _functions_of(cls, instance_name):
        """What an instance offers: what its class publishes now (AG-16)"""
        class_name = cls._instances[instance_name]["class_name"]
        entry = cls._function_registry.get(class_name)
        return entry["member_functions"] if entry else []

    @classmethod
    def _sanitize(cls, result, unwrapped):
        """
        An event emitter that answers with itself to chain calls, or with
        the listener it was given as pyee's do, has nothing to tell
        """
        if cls._is_emitter(type(result)):
            return True
        if any(result is arg for arg in unwrapped if isinstance(arg, partial)):
            return True
        return result

    @classmethod
    def _subscribe(cls, json_obj, context_name, target, listed, is_call_all=False):
        """
        A call that carries subscription ids declares subscriptions, or
        withdraws them. Returns its answer, or what to await for it.
        """
        func_name = json_obj["f"] if not is_call_all else json_obj["a"][0]
        args = json_obj["a"][1:] if is_call_all else json_obj["a"]
        result, held = cls._registrations.call(
            json_obj,
            context_name,
            context_name,
            # what the class does not list is not there (CALL-1)
            target if func_name in listed else None,
            func_name,
            args,
            is_call_all=is_call_all,
            speaks=partial(cls._speaks, context_name, target),
            make_callback=lambda callback_id: cls._callback_for(
                json_obj, callback_id, context_name, is_call_all
            ),
        )
        if held:
            cls._must_track_client = True
        return result

    @classmethod
    def _speaks(cls, context_name, target):
        """Whether a context is still the one that was subscribed (EV-9)"""
        known = cls._instances.get(context_name)
        if known:
            return known["instance"] is target
        # a class is no object that could be deleted: it always speaks
        return context_name in cls._function_registry

    @classmethod
    def _handle_call_matching(cls, json_obj):
        """
        Calls a function on the shared instances of a class a selection
        names: a name pattern, or a list of them (protocol, ALL-4, ALL-5)
        """
        selection = json_obj["a"][0] if json_obj["a"] else None
        if not _pattern.is_selection(selection):
            raise ValueError(
                f"Invalid selection: {quoted(selection)} (a pattern or a list of them)"
            )
        # all else is a call of all instances without the selection
        request = {**json_obj, "a": json_obj["a"][1:]}
        cls._handle_call_all(request, partial(_pattern.selects, selection))
        json_obj["r"] = request["r"]

    @classmethod
    def _handle_call_all(cls, json_obj, is_selected=lambda name: True):
        """
        Calls a function on every shared instance of a class. The answer has
        one entry per instance: its name with its result, or with its error
        (protocol, ALL-1 to ALL-3).
        """
        class_name = json_obj["c"]
        func_name = json_obj["a"][0] if json_obj["a"] else None
        args = json_obj["a"][1:]
        is_subscription = Registrations.carries_event_ids(args)
        entry = cls._function_registry.get(class_name)
        is_remover = (
            is_subscription
            and isinstance(func_name, str)
            and registrations.is_remover(func_name, json_obj.get("v"))
        )
        # (a class that is not there offers no function)
        if not is_remover and not (entry and func_name in entry["member_functions"]):
            raise AttributeError(f"Could not find function: {func_name}")

        def failed(instance_id, e):
            return {"id": instance_id, "err": _json.wire_error(e)}

        def done(instance_id, val):
            # an instance that returned nothing has nothing next to its name
            return (
                {"id": instance_id} if val is None else {"id": instance_id, "val": val}
            )

        calls = []
        for instance_id, data in list(cls._instances.items()):
            if data["class_name"] != class_name or data["is_isolated"]:
                continue
            if not is_selected(instance_id):
                continue
            try:
                if is_subscription:
                    val = cls._subscribe(
                        json_obj,
                        instance_id,
                        data["instance"],
                        entry["member_functions"] if entry else [],
                        True,
                    )
                    calls.append({"id": instance_id, "val": val})
                    continue
                unwrapped = cls._unwrap_arguments(
                    json_obj,
                    func_name=func_name,
                    is_call_all=True,
                    instance_id=instance_id,
                )
                val = getattr(data["instance"], func_name)(*unwrapped)
                calls.append({"id": instance_id, "val": cls._sanitize(val, unwrapped)})
            except Exception as e:
                calls.append(failed(instance_id, e))

        async def await_all():
            results = []
            for call in calls:
                if cls._is_promise(call.get("val")):
                    try:
                        call = {**call, "val": await cls._awaitable(call["val"])}
                    except (Exception, asyncio.CancelledError) as e:
                        call = failed(call["id"], e)
                results.append(call if "err" in call else done(call["id"], call["val"]))
            return results

        try:
            asyncio.get_running_loop()
        except RuntimeError:
            # without an event loop there is nothing to wait for, and no way to
            if any(cls._is_promise(call.get("val")) for call in calls):
                cls._settle(json_obj, await_all())
            json_obj["r"] = [
                call if "err" in call else done(call["id"], call["val"])
                for call in calls
            ]
            return
        cls._settle(json_obj, await_all())

    @classmethod
    def _create(cls, class_name, *args):
        registry_entry = cls._function_registry.get(class_name)
        if not registry_entry:
            raise ValueError(f'"{class_name}" is not a registered class')
        if registry_entry["Klass"] is None:
            raise TypeError(
                f'Class "{class_name}" is known through instances the program'
                " registered: no request makes one"
            )
        if registry_entry["schema"] is not None:
            # the first argument, an object of options (protocol, 16.4)
            validator = cls._validator(registry_entry["schema"])
            errors = list(validator.iter_errors(args[0] if args else None))
            if errors:
                raise ValueError("; ".join(error.message for error in errors))
        return registry_entry["Klass"](*args)

    @classmethod
    def _validator(cls, schema):
        """Validates against a JSON Schema, and fills in the defaults it names"""
        try:
            import jsonschema
        except ImportError:
            raise RuntimeError(
                "A schema needs the package jsonschema: pip install vrpc[schema]"
            ) from None
        base = jsonschema.validators.validator_for(schema)
        base.check_schema(schema)
        properties = base.VALIDATORS["properties"]

        def with_defaults(validator, wanted, instance, schema):
            if isinstance(instance, dict):
                for name, described in wanted.items():
                    if isinstance(described, dict) and "default" in described:
                        instance.setdefault(name, described["default"])
            yield from properties(validator, wanted, instance, schema)

        return jsonschema.validators.extend(base, {"properties": with_defaults})(schema)

    @classmethod
    def _delete(cls, instance_id):
        """Deletes an instance and returns whether there was one"""
        is_ended, disposal = cls._end(instance_id)
        if disposal is not None:
            try:
                task = asyncio.get_running_loop().create_task(disposal)
                cls._pending.add(task)
                task.add_done_callback(cls._pending.discard)
            except RuntimeError:
                # nobody runs an event loop: this is the place to wait
                asyncio.run(disposal)
        return is_ended

    @classmethod
    def _end(cls, instance_id):
        """
        Ends an instance - the one way out behind every door: a request, the
        going of the client an isolated instance belongs to, delete() of the
        program. Its name is free at once, and the object gives back what it
        holds.

        Returns whether there was one, and what to await for its disposal,
        if anything: that results in True however it went, the instance is
        gone either way (protocol, INST-6).
        """
        known = cls._instances.pop(instance_id, None)
        if not known:
            return False, None
        cls._instance_gone(instance_id, known)
        instance = known["instance"]
        # What Python has to dispose of an object: closing it, or leaving the
        # with statement it is made for
        dispose = next(
            (
                getattr(instance, name)
                for name in ("aclose", "close", "__aexit__", "__exit__")
                if callable(getattr(instance, name, None))
            ),
            None,
        )
        # Its registrations are forgotten, without ended notices, and their
        # handlers fall silent. What they run its own disposal gives back;
        # an instance that has none gets the releases the book knows.
        cls._registrations.forget_context(instance_id, release=dispose is None)

        def failed(error):
            logger.warning(
                f"Dispose of deleted instance {known['class_name']}::{instance_id}"
                f" failed: {error}"
            )
            cls._emitter.emit(
                "disposeFailed",
                {
                    "instance": instance_id,
                    "className": known["class_name"],
                    "error": error,
                },
            )

        if dispose is None:
            return True, None
        try:
            is_exit = dispose.__name__.endswith("exit__")
            result = dispose(None, None, None) if is_exit else dispose()
        except Exception as e:
            failed(e)
            return True, None
        if not cls._is_promise(result):
            return True, None

        async def disposed():
            # A disposal that does not come to an end is told and no longer
            # waited for. It is not cut: whatever it still gives back is
            # given back.
            task = asyncio.ensure_future(cls._awaitable(result))
            cls._pending.add(task)
            task.add_done_callback(cls._pending.discard)
            done, _ = await asyncio.wait({task}, timeout=cls.dispose_timeout)
            if not done:
                failed(
                    TimeoutError(
                        f"dispose did not settle within {cls.dispose_timeout} s"
                    )
                )
                # what it ends with is nobody's to see any more
                task.add_done_callback(
                    lambda late: late.cancelled() or late.exception()
                )
            elif not task.cancelled() and task.exception():
                failed(task.exception())
            return True

        return True, disposed()

    # --- Promises ---

    @classmethod
    def _is_promise(cls, value):
        """Whether a result is not there yet: what Python has for a promise"""
        return inspect.isawaitable(value) or isinstance(
            value, concurrent.futures.Future
        )

    @classmethod
    def _awaitable(cls, value):
        if isinstance(value, concurrent.futures.Future):
            return asyncio.wrap_future(value)
        return value

    @classmethod
    def _settle(cls, json_obj, result):
        """
        Writes a result into its request. For one that is not there yet that
        is the id of a promise, under which the result is handed on once it
        is there (protocol, CALL-6).
        """
        if not cls._is_promise(result):
            json_obj["r"] = result
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            if inspect.iscoroutine(result):
                result.close()
            raise RuntimeError(
                f"{json_obj['f']}() returns what has to be awaited, which needs"
                " a running event loop"
            ) from None

        cls._correlation_id += 1
        promise_id = f"__p__{json_obj['f']}-{cls._process_id}-{cls._correlation_id}"
        json_obj["r"] = promise_id
        sender = json_obj.get("s")

        async def settle():
            try:
                answer = {"r": await cls._awaitable(result)}
            except (Exception, asyncio.CancelledError) as e:
                answer = {"e": _json.wire_error(e)}
            cls._send({"s": sender, "i": promise_id, **answer})

        task = loop.create_task(settle())
        cls._pending.add(task)
        task.add_done_callback(cls._pending.discard)

    @classmethod
    def _send(cls, message):
        """Hands on what is not the answer to a request"""
        if cls._callback:
            cls._callback(message)
        else:
            logger.warning("VrpcAdapter has no callback handler set.")

    @classmethod
    def _encode(cls, json_obj):
        """
        A message as a JSON string. A result JSON cannot carry is answered
        as an error (protocol, MSG-8).
        """
        try:
            return _json.dumps(json_obj)
        except (TypeError, ValueError) as e:
            answer = {key: value for key, value in json_obj.items() if key != "r"}
            answer["e"] = {"message": f"The result cannot be encoded as JSON: {e}"}
            return json.dumps(answer)

    # --- Event and Argument Handling ---

    @classmethod
    def _unwrap_arguments(
        cls, json_obj, func_name=None, is_call_all=False, instance_id=None
    ):
        """Puts a function in place of every one-shot callback (CALL-5)"""
        context = instance_id if is_call_all else json_obj.get("c")
        args = json_obj.get("a", [])[1:] if is_call_all else json_obj.get("a", [])
        return [
            cls._callback_for(json_obj, arg, context, is_call_all)
            if isinstance(arg, str) and arg.startswith("__f__")
            else arg
            for arg in args
        ]

    @classmethod
    def _callback_for(cls, json_obj, callback_id, context, is_call_all):
        """
        The function a callback id stands for. It speaks for the object it
        was made for: once that is deleted it falls silent, also when
        another object has its name by then (INST-6). A class always speaks.
        """
        known = cls._instances.get(context)
        return partial(
            cls._generate_callback,
            event_id=callback_id,
            client_id=json_obj.get("s"),
            is_call_all=is_call_all,
            instance_id=context,
            version=json_obj.get("v"),
            speaks_for=known["instance"] if known else None,
        )

    @classmethod
    def _generate_callback(
        cls,
        *inner_args,
        event_id,
        client_id,
        is_call_all=False,
        instance_id=None,
        version=None,
        speaks_for=None,
    ):
        if speaks_for is not None:
            known = cls._instances.get(instance_id)
            if not known or known["instance"] is not speaks_for:
                return
        a = [instance_id, *inner_args] if is_call_all else list(inner_args)
        message = {"a": a, "s": client_id, "i": event_id}
        if isinstance(version, (int, float)) and not isinstance(version, bool):
            # which protocol the caller speaks, for whoever sends the message
            message["version"] = version
        cls._send(message)

    @classmethod
    def _publish_event(cls, message, version):
        """Hands on an event or an ended notice, and which protocol its receiver speaks"""
        cls._send({**message, "version": version})

    @classmethod
    def _unregister_client(cls, client_id):
        """Called by the Agent when a client drops off: what it subscribed is withdrawn"""
        cls._registrations.withdraw_client(client_id)

    # --- Python Utilities ---

    @classmethod
    def _extract_functions(cls, klass, only_public=True, with_private=False):
        """
        The functions of a class a request can call: those of its instances,
        and those of the class itself - static methods and class methods.
        Inherited ones are among them, Python's own (__len__) never, and of
        an event emitter only what gives a caller its own listeners: its
        emit() would fake events to every subscriber (protocol, SEC-3).

        :param only_public: without the functions whose name begins with an
            underscore, and those whose docstring has a `:private:` field
        :param with_private: with the latter all the same
        """
        member_functions, static_functions = [], []
        is_emitter = cls._is_emitter(klass)
        for name in dir(klass):
            if name in cls._blacklist or (
                name.startswith("__") and name.endswith("__")
            ):
                continue
            if only_public and name.startswith("_"):
                continue
            try:
                raw = inspect.getattr_static(klass, name)
            except AttributeError:
                continue
            if isinstance(raw, (staticmethod, classmethod)):
                static_functions.append(name)
            elif inspect.isfunction(raw):
                if is_emitter and name == "emit":
                    continue
                if cls._is_of_emitter(klass, name) and name not in _EMITTER_FUNCTIONS:
                    continue
                member_functions.append(name)
        if only_public and not with_private:
            hidden = {
                name
                for name, entry in cls._parse_docstrings(klass, True).items()
                if entry is None
            }
            member_functions = [f for f in member_functions if f not in hidden]
            static_functions = [f for f in static_functions if f not in hidden]
        return member_functions, static_functions

    @classmethod
    def _is_emitter(cls, klass):
        """Whether a class is an event emitter of pyee"""
        return inspect.isclass(klass) and any(
            base.__module__.split(".")[0] == "pyee" for base in klass.__mro__
        )

    @classmethod
    def _is_of_emitter(cls, klass, name):
        """Whether a function is that of pyee's EventEmitter, not the class's own"""
        for base in klass.__mro__:
            if name in base.__dict__:
                return base.__module__.split(".")[0] == "pyee"
        return False


VrpcAdapter._registrations = Registrations(
    publish=VrpcAdapter._publish_event,
    emit=lambda event, data: VrpcAdapter._emitter.emit(event, data),
    is_emitter=lambda target, function: VrpcAdapter._is_of_emitter(
        target if inspect.isclass(target) else type(target), function
    ),
)
