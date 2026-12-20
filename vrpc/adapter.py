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

logger = logging.getLogger(__name__)

# What every class offers besides its own static functions (protocol, 5.2)
_RESERVED = ["__createIsolated__", "__createShared__", "__callAll__", "__delete__"]

# The functions of an event emitter, as Node.js names them and as pyee does
_ADDERS = {"on", "addListener", "add_listener"}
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


class _Listener:
    """
    What a function gets in place of a subscription id. It hands on what it
    is called with until it is released, and is silent from then on, whatever
    the code that still holds it does (protocol, EV-9).
    """

    def __init__(self, adapter, event_id, instance_id, is_call_all):
        self._adapter = adapter
        self._event_id = event_id
        self._instance_id = instance_id
        self._is_call_all = is_call_all
        self.is_released = False

    def __call__(self, *args):
        if self.is_released:
            return
        a = [self._instance_id, *args] if self._is_call_all else list(args)
        self._adapter._send({"a": a, "i": self._event_id})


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
    _listeners = {}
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
    def register(cls, code, only_public=True, with_new=True, schema=None, meta=None):
        """
        Registers a class, given as class or as a module path.

        `meta` declares meta data per function for code whose docstrings
        cannot carry it, merged over what the docstrings give, e.g.
        `{"read": {"nosideeffects": True}}`.
        """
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
                cls._register_class(found_class, only_public, with_new, schema, meta)
            else:
                for name, obj in inspect.getmembers(module):
                    if inspect.isclass(obj) and obj.__module__ == module_name:
                        cls._register_class(obj, only_public, with_new, schema, meta)
                        break
        elif inspect.isclass(code):
            cls._register_class(code, only_public, with_new, schema, meta)
        else:
            raise TypeError("Registration requires a class or a module path string.")

    @classmethod
    def register_instance(cls, obj, class_name, instance, only_public=True, meta=None):
        member_functions, _ = cls._extract_functions(obj.__class__, only_public)
        cls._check_instance_name(instance)
        cls._check_class_name(class_name)
        if instance == class_name:
            raise ValueError(
                f'Invalid instance name: "{instance}" is the name of its class'
            )

        if class_name not in cls._function_registry:
            cls._function_registry[class_name] = {
                "Klass": obj.__class__,
                "with_new": True,
                "static_functions": [],
                "member_functions": member_functions,
                "schema": None,
                "meta": cls._compose_meta({}, meta, member_functions),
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
    def _register_class(cls, klass, only_public, with_new, schema, declared=None):
        class_name = klass.__name__
        cls._check_class_name(class_name)
        member_functions, static_functions = cls._extract_functions(klass, only_public)
        static_functions += _RESERVED

        meta = cls._compose_meta(
            cls._parse_docstrings(klass), declared, static_functions + member_functions
        )

        cls._function_registry[class_name] = {
            "Klass": klass,
            "with_new": with_new,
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
    def _handle_call(cls, json_obj):
        context_name = json_obj["c"]
        func_name = json_obj["f"]
        args = json_obj["a"]
        subscriptions = [
            arg for arg in args if isinstance(arg, str) and arg.startswith("__e__")
        ]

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
            cls._remove_all_listeners(event_name, json_obj.get("s"), context_name)
            json_obj["r"] = True
            return
        if func_name in _REMOVERS and subscriptions:
            for event_id in subscriptions:
                cls._withdraw(json_obj.get("s"), context_name, event_id)
            json_obj["r"] = True
            return
        is_handler = any(
            isinstance(arg, str) and arg.startswith(("__f__", "__e__")) for arg in args
        )
        if func_name in _REMOVERS and func_name in listed and not is_handler:
            json_obj["r"] = True
            return

        func = getattr(target, func_name, None) if func_name in listed else None
        if not callable(func):
            raise AttributeError(f"Could not find function: {func_name}")

        unwrapped = cls._unwrap_arguments(json_obj, func_name)
        result = func(*unwrapped)
        # A function that hands back the listener it was given, as pyee's on()
        # does, or the object itself to chain calls, as Node's does, has
        # registered it and nothing else to tell
        listeners = [arg for arg in unwrapped if isinstance(arg, _Listener)]
        if listeners and any(result is it for it in [target, *listeners]):
            result = True
        cls._settle(json_obj, result)

    @classmethod
    def _handle_call_all(cls, json_obj):
        """
        Calls a function on every shared instance of a class. The answer has
        one entry per instance: its name with its result, or with its error
        (protocol, ALL-1 to ALL-3).
        """
        class_name = json_obj["c"]
        func_name = json_obj["a"][0] if json_obj["a"] else None
        args = json_obj["a"][1:]
        subscriptions = [
            arg for arg in args if isinstance(arg, str) and arg.startswith("__e__")
        ]
        entry = cls._function_registry.get(class_name)
        if not entry:
            raise ValueError(f"Could not find context: {class_name}")
        is_remover = func_name in _REMOVERS and bool(subscriptions)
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
            try:
                if is_remover:
                    for event_id in subscriptions:
                        cls._withdraw(json_obj.get("s"), instance_id, event_id)
                    calls.append(done(instance_id, True))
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
                listeners = [arg for arg in unwrapped if isinstance(arg, _Listener)]
                if listeners and any(val is it for it in [data["instance"], *listeners]):
                    val = True
                calls.append(done(instance_id, val))
            except Exception as e:
                calls.append(failed(instance_id, e))

        async def await_all():
            results = []
            for call in calls:
                if cls._is_promise(call.get("val")):
                    try:
                        call = done(call["id"], await cls._awaitable(call["val"]))
                    except (Exception, asyncio.CancelledError) as e:
                        call = failed(call["id"], e)
                results.append(call)
            return results

        try:
            asyncio.get_running_loop()
        except RuntimeError:
            # without an event loop there is nothing to wait for, and no way to
            if any(cls._is_promise(call.get("val")) for call in calls):
                cls._settle(json_obj, await_all())
            json_obj["r"] = calls
            return
        cls._settle(json_obj, await_all())

    @classmethod
    def _create(cls, class_name, *args):
        registry_entry = cls._function_registry.get(class_name)
        if not registry_entry:
            raise ValueError(f'"{class_name}" is not a registered class')
        return registry_entry["Klass"](*args)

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
        # its listeners fall silent with it
        for event_id in list(cls._listeners.get(instance_id, {})):
            cls._release(instance_id, event_id, is_detached=True)
        del cls._instances[instance_id]
        cls._emitter.emit("delete", event)
        cls._emitter.emit("instanceGone", {**event, "isIsolated": known["is_isolated"]})

        def failed(error):
            logger.warning(f"Instance '{instance_id}' could not be disposed: {error}")
            cls._emitter.emit("disposeFailed", {"instance": instance_id, "error": error})

        # What Python has to dispose of an object: closing it, or leaving the
        # with statement it is made for
        instance = known["instance"]
        for name in ("aclose", "close", "__aexit__", "__exit__"):
            dispose = getattr(instance, name, None)
            if callable(dispose):
                break
        else:
            return None
        try:
            result = dispose(None, None, None) if name.endswith("exit__") else dispose()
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
        unwrapped = []
        client_id = json_obj.get("s")
        context = instance_id if is_call_all else json_obj.get("c")
        args = json_obj.get("a", [])[1:] if is_call_all else json_obj.get("a", [])

        for arg in args:
            if isinstance(arg, str) and arg.startswith("__f__"):
                unwrapped.append(
                    partial(
                        cls._generate_callback,
                        event_id=arg,
                        client_id=client_id,
                        is_call_all=is_call_all,
                        instance_id=context,
                        version=json_obj.get("v"),
                    )
                )
            elif isinstance(arg, str) and arg.startswith("__e__"):
                cls._must_track_client = True
                event_name = None
                if func_name in _ADDERS and args and args[0] is not arg:
                    event_name = args[0]
                unwrapped.append(
                    cls._register_listener(
                        client_id, context, arg, event_name, is_call_all, func_name
                    )
                )
            else:
                unwrapped.append(arg)
        return unwrapped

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
    def _register_listener(
        cls, client_id, instance_id, event_id, event_name, is_call_all, function=None
    ):
        entry = cls._listeners.setdefault(instance_id, {}).get(event_id)
        if entry is None:
            entry = {
                "event": event_name,
                "function": function,
                "clients": [],
                "listener": _Listener(cls, event_id, instance_id, is_call_all),
            }
            cls._listeners[instance_id][event_id] = entry
        if client_id not in entry["clients"]:
            entry["clients"].append(client_id)
        return entry["listener"]

    @classmethod
    def _withdraw(cls, client_id, instance_id, event_id):
        """A client no longer wants what a listener hears; the last one out releases it"""
        entry = cls._listeners.get(instance_id, {}).get(event_id)
        if not entry or client_id not in entry["clients"]:
            return
        entry["clients"].remove(client_id)
        if not entry["clients"]:
            cls._release(instance_id, event_id)

    @classmethod
    def _release(cls, instance_id, event_id, is_detached=False):
        """
        Forgets a listener and silences it. Where the object that holds it is
        an event emitter, it is taken from there as well.
        """
        entry = cls._listeners[instance_id].pop(event_id)
        if not cls._listeners[instance_id]:
            del cls._listeners[instance_id]
        entry["listener"].is_released = True
        known = cls._instances.get(instance_id)
        if is_detached or not known or entry["function"] not in _ADDERS:
            return
        for name in ("remove_listener", "off", "removeListener"):
            remover = getattr(known["instance"], name, None)
            if callable(remover):
                try:
                    remover(entry["event"], entry["listener"])
                except Exception as e:
                    logger.debug(f"Could not remove a listener of {instance_id}: {e}")
                return

    @classmethod
    def _remove_all_listeners(cls, event_name, client_id, instance_id):
        """Withdraws what a client subscribed on an instance, of one event or of all"""
        for event_id, entry in list(cls._listeners.get(instance_id, {}).items()):
            if event_name is None or entry["event"] == event_name:
                cls._withdraw(client_id, instance_id, event_id)

    @classmethod
    def _unregister_client(cls, client_id):
        """Called by the Agent when a client drops off"""
        for instance_id, events in list(cls._listeners.items()):
            for event_id in list(events):
                cls._withdraw(client_id, instance_id, event_id)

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
