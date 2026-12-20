# vrpc/adapter.py

import asyncio
import concurrent.futures
import importlib.util
import inspect
import json
import logging
from functools import partial
from pathlib import Path

from docstring_parser import parse
from nanoid import generate as nanoid
from pyee.asyncio import AsyncIOEventEmitter

from . import _function_list, _pattern, registrations
from .registrations import Registrations

logger = logging.getLogger(__name__)

# What every class offers besides its own static functions (protocol, 5.2)
_RESERVED = [
    "__createIsolated__",
    "__createShared__",
    "__callAll__",
    "__callMatching__",
    "__delete__",
]

# The functions of an event emitter that take listeners back, as Node.js names
# them and as pyee does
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
    A Python implementation mirroring the capabilities of VrpcAdapter.js.
    This class is not meant to be instantiated; it provides a static API.
    """

    # --- Static Member Initialization ---
    _function_registry = {}
    _instances = {}
    _emitter = AsyncIOEventEmitter()
    _callback = None
    _correlation_id = 0
    # Tells the promises of this process from those of every other (CALL-6)
    _process_id = nanoid(size=8)
    # The tasks that wait for promises: a loop does not keep them by itself
    _pending = set()
    # The book of who listens to which event (protocol, section 12)
    _registrations = None
    _must_track_client = False
    # How long a deleted instance gets to give back what it holds, in seconds
    dispose_timeout = 10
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

    @classmethod
    def add_plugin_path(cls, dir_path, max_level=float("inf"), current_level=0):
        if current_level >= max_level:
            return

        p = Path(dir_path)
        if not p.is_dir():
            return

        for file_path in p.iterdir():
            if file_path.is_dir():
                cls.add_plugin_path(str(file_path), max_level, current_level + 1)
            elif file_path.is_file() and file_path.suffix == ".py":
                try:
                    module_name = file_path.stem
                    spec = importlib.util.spec_from_file_location(
                        module_name, file_path
                    )
                    module = importlib.util.module_from_spec(spec)
                    spec.loader.exec_module(module)
                except Exception as e:
                    logger.warning(f"Failed to auto-register from {file_path}: {e}")

    @classmethod
    def register(
        cls,
        code,
        only_public=True,
        with_new=True,
        schema=None,
        meta=None,
        include=None,
        exclude=None,
    ):
        """
        Registers a class, given as class or as a module path.

        :param only_public: functions whose name begins with an underscore
            are not offered
        :param with_new: has no meaning in Python, where a class is called
            like any function; taken for programs written for earlier versions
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
            abs_path = Path(code).resolve()
            if not abs_path.exists():
                abs_path = Path(f"{code}.py").resolve()
            module_name = abs_path.stem
            spec = importlib.util.spec_from_file_location(module_name, abs_path)
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)

            found_class = getattr(module, module_name, None)
            if inspect.isclass(found_class):
                cls._register_class(found_class, *options)
            else:
                for name, obj in inspect.getmembers(module):
                    if inspect.isclass(obj) and obj.__module__ == module_name:
                        cls._register_class(obj, *options)
                        break
        elif inspect.isclass(code):
            cls._register_class(code, *options)
        else:
            raise TypeError("Registration requires a class or a module path string.")

    @classmethod
    def register_instance(
        cls,
        obj,
        class_name,
        instance,
        only_public=True,
        meta=None,
        include=None,
        exclude=None,
    ):
        """
        Registers an object the program made itself as an instance of a
        class of that name. No request makes or deletes instances of it;
        `meta`, `include` and `exclude` are those of register().
        """
        what = f"instance {instance}"
        selection = _function_list.given(include, exclude, what)
        member_functions, _ = cls._extract_functions(obj.__class__, only_public)
        meta = cls._compose_meta({}, meta, member_functions)
        if selection:
            _, member_functions, meta = _function_list.publish(
                selection, [], member_functions, meta, what
            )
        cls._check_instance_name(instance)
        cls._check_class_name(class_name)
        if instance == class_name:
            raise ValueError(
                f'Invalid instance name: "{instance}" is the name of its class'
            )

        if class_name not in cls._function_registry:
            cls._function_registry[class_name] = {
                "Klass": obj.__class__,
                "static_functions": [],
                "member_functions": member_functions,
                "schema": None,
                "meta": meta,
            }
            cls._emitter.emit("register", {"className": class_name})

        cls._instances[instance] = {
            "instance": obj,
            "class_name": class_name,
            "is_isolated": False,
            "owner": None,
            "functions": member_functions,
        }
        cls._emitter.emit(
            "instanceNew",
            {"className": class_name, "instance": instance, "isIsolated": False},
        )

    @classmethod
    def create(cls, class_name, instance=None, args=None, is_isolated=False):
        """
        Creates an instance and returns it. One that exists under the name is
        returned as it is: nothing is constructed (protocol, INST-4).
        """
        instance = instance or nanoid(size=8)
        json_obj = {"c": class_name, "a": [instance, *(args or [])]}
        return cls._handle_create(json_obj, is_isolated)

    @classmethod
    def delete(cls, instance):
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
    def on(cls, event, listener):
        """
        Calls a function when something happens: 'create' ({className,
        instance, isIsolated, args}), 'beforeDelete' and 'delete'
        ({className, instance}), 'disposeFailed' ({instance, error})
        """
        cls._emitter.on(event, listener)

    @classmethod
    def off(cls, event, listener):
        cls._emitter.remove_listener(event, listener)

    @classmethod
    def get_meta_data(cls, class_name):
        entry = cls._function_registry.get(class_name)
        if entry and "meta" in entry:
            return entry["meta"]
        return {}

    @classmethod
    def get_instance(cls, instance_name):
        entry = cls._instances.get(instance_name)
        if entry:
            return entry["instance"]
        raise ValueError(f"Could not find instance: {instance_name}")

    @classmethod
    def get_available_classes(cls):
        return sorted(list(cls._function_registry.keys()))

    @classmethod
    def get_available_instances(cls, class_name):
        return sorted(
            [
                name
                for name, data in cls._instances.items()
                if data["class_name"] == class_name and not data["is_isolated"]
            ]
        )

    @classmethod
    def on_callback(cls, callback):
        cls._callback = callback

    @classmethod
    def call(cls, json_string):
        """
        Takes a request as a JSON string and returns the answer as one. What
        is not there at once - a promise, a callback, an event - goes to the
        function given to on_callback().
        """
        json_obj = json.loads(json_string)
        cls._call(json_obj)
        return cls._encode(json_obj)

    # --- Private Registration & Parsing Implementation ---

    @classmethod
    def _check_class_name(cls, class_name):
        """A class under the name of an instance would take its requests (TOP-4)"""
        if class_name in cls._instances:
            raise ValueError(
                f'Invalid class name: "{class_name}" is the name of an instance'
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
            raise ValueError(f"Invalid instance name: {json.dumps(name, default=str)}")
        if name in cls._function_registry:
            raise ValueError(
                f"Invalid instance name: {json.dumps(name)} is the name of a class"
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
        what = f"class {class_name}"
        cls._check_class_name(class_name)
        selection = _function_list.given(include, exclude, what)
        if schema is not None:
            cls._validator(schema)
        member_functions, static_functions = cls._extract_functions(klass, only_public)
        static_functions += _RESERVED

        meta = cls._compose_meta(
            cls._parse_docstrings(klass), declared, static_functions + member_functions
        )
        if selection:
            # a class offered in part lists what it offers, and nothing else
            # is reached (protocol, section 16.5)
            static_functions, member_functions, meta = _function_list.publish(
                selection, static_functions, member_functions, meta, what
            )

        cls._function_registry[class_name] = {
            "Klass": klass,
            "static_functions": static_functions,
            "member_functions": member_functions,
            "schema": schema,
            "meta": meta,
        }
        cls._emitter.emit("register", {"className": class_name})

    @classmethod
    def _parse_docstrings(cls, klass):
        meta = {}
        empty = inspect.Parameter.empty

        def type_name(annotation, documented):
            if annotation is empty:
                return documented
            return getattr(annotation, "__name__", str(annotation))

        def describe(name, is_member):
            """What the docstring and the signature say, or None without docstring"""
            doc = cls._docstring(klass, name)
            if not doc:
                return None
            parsed = parse(doc)
            try:
                signature = inspect.signature(getattr(klass, name))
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
                params.append(
                    {
                        "name": documented.arg_name,
                        "optional": default is not empty,
                        "description": documented.description,
                        "type": type_name(annotation, documented.type_name),
                        "default": None if default is empty else str(default),
                    }
                )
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
            description = parsed.short_description or parsed.long_description
            entry = {"description": description, "params": params, "ret": ret}
            # a `:nosideeffects:` field, JSDoc's @nosideeffects:
            # calling the function changes nothing another caller,
            # a device or storage could observe (protocol, 16.3)
            if any(m.args and m.args[0] == "nosideeffects" for m in parsed.meta):
                entry["nosideeffects"] = True
            return entry

        constructor = describe("__init__", True)
        if constructor:
            constructor.pop("nosideeffects", None)
            constructor["params"].insert(
                0,
                {
                    "name": "instanceName",
                    "optional": False,
                    "description": "Name of the instance to be created",
                    "type": "string",
                    "default": None,
                },
            )
            meta["__createShared__"] = constructor

        member_functions, static_functions = cls._extract_functions(klass, True)
        for name in member_functions + static_functions:
            entry = describe(name, name in member_functions)
            if entry:
                meta[name] = entry
        return meta

    @classmethod
    def _docstring(cls, klass, name):
        """
        The docstring of a function, its own or that of the base it overrides.
        What Python itself says about the functions every object has is none.
        """
        for base in klass.__mro__:
            if base is object:
                break
            raw = base.__dict__.get(name)
            if raw is None:
                continue
            function = getattr(raw, "__func__", raw)
            if getattr(function, "__doc__", None):
                return inspect.cleandoc(function.__doc__)
        return None

    @classmethod
    def _compose_meta(cls, meta, declared, published):
        """
        The meta data a class publishes: what its docstrings give, with the
        meta data declared at registration merged over it function by
        function, for the published functions only.
        """
        merged = {name: dict(entry) for name, entry in (meta or {}).items()}
        for name, fields in (declared or {}).items():
            merged[name] = {**merged.get(name, {}), **fields}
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
        handlers = {
            "__createIsolated__": partial(cls._handle_create, is_isolated=True),
            "__createShared__": partial(cls._handle_create, is_isolated=False),
            "__delete__": cls._handle_delete,
            "__callAll__": cls._handle_call_all,
            "__callMatching__": cls._handle_call_matching,
            "__unsubscribe__": cls._handle_unsubscribe,
            "__registrations__": cls._handle_registrations,
            "__end__": cls._handle_end,
            "__present__": cls._handle_present,
        }
        handler = handlers.get(json_obj.get("f"), cls._handle_call)
        try:
            # no arguments are none (protocol, MSG-3)
            if not isinstance(json_obj.setdefault("a", []), list):
                raise TypeError("The arguments of a request must be an array")
            handler(json_obj)
        except Exception as e:
            logger.debug(f"A request failed: {e}", exc_info=True)
            json_obj.pop("r", None)
            json_obj["e"] = {"message": str(e) or type(e).__name__}
        return cls._must_track_client

    @classmethod
    def _handle_create(cls, json_obj, is_isolated):
        class_name = json_obj["c"]
        name = json_obj["a"][0] if json_obj["a"] else None
        args = json_obj["a"][1:]
        known = cls._instances.get(name) if isinstance(name, str) else None
        if known:
            # nothing is constructed for a name that exists (INST-4)
            if known["is_isolated"] != is_isolated:
                kind = "an isolated" if known["is_isolated"] else "a shared"
                raise ValueError(f"Instance '{name}' exists as {kind} instance")
            cls._check_owner(name, json_obj.get("s"))
        else:
            cls._check_instance_name(name)
            cls._instances[name] = {
                "instance": cls._create(class_name, *args),
                "class_name": class_name,
                "is_isolated": is_isolated,
                # who made it with a request; one the program made is nobody's
                "owner": json_obj.get("s") if is_isolated else None,
                # an instance is judged by the code that made it (AG-13)
                "functions": cls._function_registry[class_name]["member_functions"],
            }
            event = {"className": class_name, "instance": name, "isIsolated": is_isolated}
            cls._emitter.emit("create", {**event, "args": args})
            cls._emitter.emit("instanceNew", event)
        json_obj["r"] = name
        return cls._instances[name]["instance"]

    @classmethod
    def _handle_delete(cls, json_obj):
        name = json_obj["a"][0] if json_obj["a"] else None
        known = cls._instances.get(name) if isinstance(name, str) else None
        if not known:
            json_obj["r"] = False
            return
        if known["class_name"] != json_obj["c"]:
            raise ValueError(f"Instance '{name}' is not of class '{json_obj['c']}'")
        cls._check_owner(name, json_obj.get("s"))
        disposal = cls._remove(name)
        if disposal is None:
            json_obj["r"] = True
        else:
            # answered once the object gave back what it holds (INST-6)
            cls._settle(json_obj, disposal)

    @classmethod
    def _handle_unsubscribe(cls, json_obj):
        """Withdraws subscriptions of the sender, wherever it holds them (EV-14)"""
        cls._registrations.unsubscribe(json_obj["a"], json_obj.get("s"))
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
        function, args, by = (json_obj["a"] + [None, None, None])[:3]
        json_obj["r"] = cls._registrations.end(json_obj["c"], function, args, by)

    @classmethod
    def _handle_present(cls, json_obj):
        """How a client of vrpc-js 3.19.0 shows that it is there (AG-14)"""
        json_obj["r"] = True

    @classmethod
    def _handle_call(cls, json_obj):
        context_name = json_obj["c"]
        func_name = json_obj["f"]
        args = json_obj["a"]

        # Only what the class info lists is reached, whatever the object
        # behind the context happens to have (protocol, CALL-1, SEC-3)
        if context_name in cls._function_registry:
            entry = cls._function_registry[context_name]
            target = entry["Klass"]
            listed = [f for f in entry["static_functions"] if f not in _RESERVED]
        elif context_name in cls._instances:
            cls._check_owner(context_name, json_obj.get("s"))
            target = cls._instances[context_name]["instance"]
            listed = cls._instances[context_name]["functions"]
        else:
            raise ValueError(f"Could not find context: {context_name}")

        # Taking listeners back is the adapter's own business: the sender's
        # are taken, those of others stay, and no function is called for it
        # (protocol, CALL-8, CALL-9, EV-15, EV-16)
        if func_name in _REMOVE_ALL:
            event_name = args[0] if args and isinstance(args[0], str) else None
            cls._registrations.withdraw_event(context_name, event_name, json_obj.get("s"))
            json_obj["r"] = True
            return
        if Registrations.carries_event_ids(args):
            json_obj["r"] = None
            cls._settle(json_obj, cls._subscribe(json_obj, context_name, target, listed))
            return
        is_handler = any(isinstance(arg, str) and arg.startswith("__f__") for arg in args)
        if func_name in _REMOVERS and func_name in listed and not is_handler:
            json_obj["r"] = True
            return

        func = getattr(target, func_name, None) if func_name in listed else None
        if not callable(func):
            raise AttributeError(f"Could not find function: {func_name}")
        unwrapped = cls._unwrap_arguments(json_obj, func_name)
        result = func(*unwrapped)
        # A function that hands back the callback it was given, as pyee's
        # once() does, or the object itself to chain calls, has nothing to tell
        callbacks = [arg for arg in unwrapped if isinstance(arg, partial)]
        if result is target or any(result is callback for callback in callbacks):
            result = True
        cls._settle(json_obj, result)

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
            make_callback=lambda callback_id: partial(
                cls._generate_callback,
                event_id=callback_id,
                client_id=json_obj.get("s"),
                is_call_all=is_call_all,
                instance_id=context_name,
                version=json_obj.get("v"),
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
        entry = cls._function_registry.get(context_name)
        return bool(entry) and entry["Klass"] is target

    @classmethod
    def _handle_call_matching(cls, json_obj):
        """
        Calls a function on the shared instances of a class a selection
        names: a name pattern, or a list of them (protocol, ALL-4, ALL-5)
        """
        selection = json_obj["a"][0] if json_obj["a"] else None
        if not _pattern.is_selection(selection):
            raise ValueError(
                f"Invalid selection: {json.dumps(selection, default=str)}"
                " (a pattern or a list of them)"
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
        if not entry:
            raise ValueError(f"Could not find context: {class_name}")
        is_remover = (
            is_subscription
            and isinstance(func_name, str)
            and registrations.is_remover(func_name, json_obj.get("v"))
        )
        if not is_remover and func_name not in entry["member_functions"]:
            raise AttributeError(f"Could not find function: {func_name}")

        def failed(instance_id, e):
            return {"id": instance_id, "err": {"message": str(e) or type(e).__name__}}

        def done(instance_id, val):
            # an instance that returned nothing has nothing next to its name
            return {"id": instance_id} if val is None else {"id": instance_id, "val": val}

        calls = []
        for instance_id, data in list(cls._instances.items()):
            if data["class_name"] != class_name or data["is_isolated"]:
                continue
            if not is_selected(instance_id):
                continue
            try:
                if is_subscription:
                    val = cls._subscribe(
                        json_obj, instance_id, data["instance"], data["functions"], True
                    )
                    calls.append({"id": instance_id, "val": val})
                    continue
                if func_name not in data["functions"]:
                    raise AttributeError(f"Could not find function: {func_name}")
                unwrapped = cls._unwrap_arguments(
                    json_obj,
                    func_name=func_name,
                    is_call_all=True,
                    instance_id=instance_id,
                )
                val = getattr(data["instance"], func_name)(*unwrapped)
                calls.append({"id": instance_id, "val": val})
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
                call if "err" in call else done(call["id"], call["val"]) for call in calls
            ]
            return
        cls._settle(json_obj, await_all())

    @classmethod
    def _create(cls, class_name, *args):
        registry_entry = cls._function_registry.get(class_name)
        if not registry_entry:
            raise ValueError(f'"{class_name}" is not a registered class')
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
        if instance_id not in cls._instances:
            return False
        disposal = cls._remove(instance_id)
        if disposal is not None:
            try:
                task = asyncio.get_running_loop().create_task(disposal)
                cls._pending.add(task)
                task.add_done_callback(cls._pending.discard)
            except RuntimeError:
                # nobody runs an event loop: this is the place to wait
                asyncio.run(disposal)
        return True

    @classmethod
    def _remove(cls, instance_id):
        """
        Frees the name of an instance at once and has the object give back
        what it holds. Returns what to await for that, if anything: its
        result is True however it went, the instance is gone either way
        (protocol, INST-6).
        """
        known = cls._instances[instance_id]
        event = {"instance": instance_id, "className": known["class_name"]}
        cls._emitter.emit("beforeDelete", event)
        instance = known["instance"]
        dispose = next(
            (
                getattr(instance, name)
                for name in ("aclose", "close", "__aexit__", "__exit__")
                if callable(getattr(instance, name, None))
            ),
            None,
        )
        del cls._instances[instance_id]
        # Its registrations are forgotten, without ended notices, and their
        # handlers fall silent. What they run its own disposal gives back;
        # an instance that has none gets the releases the book knows.
        cls._registrations.forget_context(instance_id, release=dispose is None)
        cls._emitter.emit("delete", event)
        cls._emitter.emit("instanceGone", {**event, "isIsolated": known["is_isolated"]})

        def failed(error):
            logger.warning(f"Instance '{instance_id}' could not be disposed: {error}")
            cls._emitter.emit("disposeFailed", {"instance": instance_id, "error": error})

        # What Python has to dispose of an object: closing it, or leaving the
        # with statement it is made for
        if dispose is None:
            return None
        try:
            is_exit = dispose.__name__.endswith("exit__")
            result = dispose(None, None, None) if is_exit else dispose()
        except Exception as e:
            failed(e)
            return None
        if not cls._is_promise(result):
            return None

        async def disposed():
            try:
                await asyncio.wait_for(cls._awaitable(result), cls.dispose_timeout)
            except asyncio.TimeoutError:
                failed(TimeoutError(f"not done after {cls.dispose_timeout} s"))
            except Exception as e:
                failed(e)
            return True

        return disposed()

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
        promise_id = (
            f"__p__{json_obj['f']}-{cls._process_id}-{cls._correlation_id}"
        )
        json_obj["r"] = promise_id
        sender = json_obj.get("s")

        async def settle():
            try:
                answer = {"r": await cls._awaitable(result)}
            except (Exception, asyncio.CancelledError) as e:
                answer = {"e": {"message": str(e) or type(e).__name__}}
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
            return json.dumps(json_obj, allow_nan=False)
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
            partial(
                cls._generate_callback,
                event_id=arg,
                client_id=json_obj.get("s"),
                is_call_all=is_call_all,
                instance_id=context,
                version=json_obj.get("v"),
            )
            if isinstance(arg, str) and arg.startswith("__f__")
            else arg
            for arg in args
        ]

    @classmethod
    def _generate_callback(
        cls,
        *inner_args,
        event_id,
        client_id,
        is_call_all=False,
        instance_id=None,
        version=None,
    ):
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
    def _extract_functions(cls, klass, only_public=True):
        """
        The functions of a class a request can call: those of its instances,
        and those of the class itself - static methods and class methods.
        Inherited ones are among them, Python's own (__len__) never.
        """
        member_functions, static_functions = [], []
        for name in dir(klass):
            if name in cls._blacklist or (name.startswith("__") and name.endswith("__")):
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
                if cls._is_of_emitter(klass, name) and name not in _EMITTER_FUNCTIONS:
                    continue
                member_functions.append(name)
        return member_functions, static_functions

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
