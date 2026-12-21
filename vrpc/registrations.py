# vrpc/registrations.py

"""
The book an agent keeps of who listens to which event, and Registration:
what an event function returns to say how its call is undone.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import re
import time
from collections.abc import Awaitable, Callable
from typing import Any

PENDING = "pending"  # the first call is still running (a coroutine)
LIVE = "live"
SILENT = "silent"  # nobody listens, and the class offers no way to release
GONE = "gone"  # released, ended, failed or forgotten

# Stand for a handler (a subscription) and for a one-shot callback in the key
# of a registration
_HANDLER = "\u0000vrpc-handler"
_CALLBACK = "\u0000vrpc-callback"

# The seconds events per second are measured over
RATE_WINDOW = 5

# From protocol 4 on a client is told when its subscription ends, and an id
# names one registration per context
NOTICE_VERSION = 4
ID_VERSION = 4

# The functions of an event emitter that take a listener and that take it
# back, as pyee names them and as Node.js does
_ADDERS = ("on", "add_listener", "addListener")
_REMOVERS = ("off", "remove_listener", "removeListener")
_ONCE = ("once", "prependOnceListener")

_NOTHING = object()


class Registration:
    """
    What an event function returns to tell the agent how to undo this one
    call of it, and more (protocol, section 12.13).

    Any object that can be closed is one: through `aclose()` or `close()`, or
    as a with statement ends, an `ExitStack` of contextlib included. This
    class is for event functions that have none at hand:

        def on_reading(self, handler) -> Registration:
            self._emitter.on("reading", handler)
            return Registration(
                lambda: self._emitter.remove_listener("reading", handler),
                greet=lambda greeting: greeting(self._reading),
            )

    :param close: undoes exactly this call, a function or a coroutine function
    :param greet: called once for every new subscription, the first one
        included, with one handler per handler position that reaches that
        subscription alone: what a newcomer needs, the current value say.
        Without it nobody is greeted.
    :param ended: something to await: its result says that the source ended
        the registration (a string is the reason), its exception that it
        failed
    :param value: what a caller gets for an answer instead of True
    """

    def __init__(
        self,
        close: Callable[[], Any],
        greet: Callable[..., Any] | None = None,
        ended: Awaitable[Any] | None = None,
        value: Any = _NOTHING,
    ) -> None:
        self._close = close
        if greet is not None:
            self.greet = greet
        if ended is not None:
            self.ended = ended
        if value is not _NOTHING:
            self.value = value

    def close(self) -> Any:
        """Undoes the call; what it returns is awaited if it is to be awaited"""
        return self._close()


def _disposer(value):
    """How Python disposes of an object: (function, its arguments), or None"""
    for name in ("aclose", "close"):
        dispose = getattr(value, name, None)
        if callable(dispose):
            return dispose, ()
    for name in ("__aexit__", "__exit__"):
        dispose = getattr(value, name, None)
        if callable(dispose):
            return dispose, (None, None, None)
    return None


def is_registration(value):
    """Whether what an event function returned is a registration"""
    if value is None or isinstance(value, (str, bytes, int, float, list, tuple, dict)):
        return False
    return _disposer(value) is not None


def is_promise(value):
    return inspect.isawaitable(value)


def canonical(args):
    """Arguments compared by value: equal JSON once the keys of objects are sorted"""
    return json.dumps(args, sort_keys=True, default=repr)


def is_event_id(arg):
    return isinstance(arg, str) and arg.startswith("__e__")


def is_remover(function, version):
    """
    Whether a call of this function with a subscription id withdraws that
    subscription: off and remove_listener, and the off_<name> twin of an
    on_<name>. From clients before protocol 4 also the twins of the prefixes
    they knew: unmonitor_<name>, unsignal_<name>, remove_<name>. The class
    is never called for it: its one listener belongs to all subscriptions.
    """
    if function in _REMOVERS or re.match(r"off(_|[A-Z])", function):
        return True
    if isinstance(version, (int, float)) and version >= ID_VERSION:
        return False
    return bool(re.match(r"(unmonitor|unsignal|remove)(_|[A-Z])", function))


def twins_of(function):
    """The event functions a remover undoes, None when its name tells none"""
    if function in _REMOVERS:
        return list(_ADDERS)
    if re.match(r"off(_|[A-Z])", function):
        return [f"on{function[3:]}"]
    if re.match(r"un(monitor|signal)(_|[A-Z])", function):
        return [function[2:]]
    return None


def release_twin_of(function):
    """
    The function that undoes the call of an event function that returned no
    registration: off_<name> for on_<name>, off for a class's own on
    """
    twins = {
        "on": "off",
        "add_listener": "remove_listener",
        "addListener": "removeListener",
    }
    if function in twins:
        return twins[function]
    if re.match(r"on(_|[A-Z])", function):
        return f"off{function[2:]}"
    if re.match(r"(monitor|signal)(_|[A-Z])", function):
        return f"un{function}"
    return None


def key_function(function):
    """
    The function a registration is kept under: add_listener is another name
    of on, as addListener is in Node.js, and a client gives both one
    subscription id
    """
    return "on" if function in ("add_listener", "addListener") else function


def owns_topic(sender, subscription_id):
    """
    Whether a subscription id names a topic of its sender: __e__<sender>/
    and exactly one level, not empty and no wildcard (EV-1)
    """
    if not isinstance(sender, str):
        return False
    prefix = f"__e__{sender}/"
    if not subscription_id.startswith(prefix):
        return False
    return bool(re.fullmatch(r"[^/+#]+", subscription_id[len(prefix) :]))


class _Position:
    """One handler of an event function, and who subscribed what it is called with"""

    def __init__(self, fanout):
        self.fanout = fanout
        self.subscriptions = {}


class _Subscription:
    def __init__(self, subscription_id, client_id, is_call_all, registration, position):
        self.id = subscription_id
        self.client_id = client_id
        self.is_call_all = is_call_all
        self.registration = registration
        self.position = position
        self.version = 0
        self.label = None


class _Entry:
    """A registration: one call of an event function, shared by its subscriptions"""

    def __init__(self, context, name, target, function, key, args, event, is_emitter):
        self.context = context
        self.name = name
        self.target = target
        self.function = function
        self.key = key
        self.args = args
        self.event = event
        self.is_emitter = is_emitter
        self.state = PENDING
        self.positions = []
        self.unwrapped = []
        self.result = None
        self.promise = None
        self.registration = None
        self.speaks = lambda: True
        self.events = 0
        self.bucket_start = time.monotonic()
        self.bucket_count = 0
        self.rate = None

    @property
    def subscriptions(self):
        return [
            s for position in self.positions for s in position.subscriptions.values()
        ]

    @property
    def is_silent(self):
        return self.state in (SILENT, GONE) or not self.speaks()


class Registrations:
    """
    The agent's book of event registrations (protocol, section 12).

    A registration is the one call of an event function on one context - an
    instance, or a class for static functions - with one set of arguments. A
    subscription is a client's wish to receive its events: it travels as the
    `__e__<id>` argument in the handler's position, and that id names the
    connection it belongs to.

    The book keeps three promises, whatever clients repeat, flap or restart:
    - the event function is called once per context, function and arguments,
      the handlers left out and the rest compared by value;
    - every event reaches every subscription once: the class holds one
      handler per handler position, which hands each event to all
      subscriptions of the registration;
    - subscriptions are sets: declaring one again changes nothing, and the
      last one out releases the registration, after which its handler is
      silent.
    """

    def __init__(self, publish, emit, is_emitter=lambda target, function: False):
        """
        :param publish: sends an event {a, i} or an ended notice {i, end} to
            the topic of a subscription; version says what its receiver speaks
        :param emit: tells the program what failed: releaseFailed, greetFailed
        :param is_emitter: whether a function of an object is that of an
            event emitter, which takes its listeners back itself
        """
        self._publish = publish
        self._emit = emit
        self._is_emitter = is_emitter
        # context -> {key: registration}
        self._contexts = {}
        # subscription id -> {context + key: subscription}: one per context,
        # but for clients before protocol 4
        self._held = {}
        # connection id -> subscription ids
        self._by_client = {}
        # the tasks that wait for something: a loop does not keep them
        self._tasks = set()

    @staticmethod
    def carries_event_ids(args):
        return isinstance(args, list) and any(is_event_id(arg) for arg in args)

    def call(
        self,
        request,
        context,
        name,
        target,
        function,
        args,
        is_call_all=False,
        speaks=None,
        make_callback=None,
    ):
        """
        Handles a call that carries subscription ids.

        :param request: the request: its sender s, its version v, and the
            labels of its subscriptions l
        :param context: what the book knows the context by
        :param name: the name of the instance, or of the class
        :param target: the instance, or the class
        :param speaks: whether the context still speaks
        :param make_callback: makes the function for a one-shot callback
        :returns: the answer, or what to await for it, and the subscription
            ids the context holds for this call from now on
        """
        client_id = request.get("s")
        version = request.get("v")
        version = version if isinstance(version, (int, float)) else 0
        ids = [arg for arg in args if is_event_id(arg)]
        key_args = [
            _HANDLER
            if is_event_id(arg)
            else _CALLBACK
            if isinstance(arg, str) and arg.startswith("__f__")
            else arg
            for arg in args
        ]
        # events go to the topic an id names: only ever one of the sender's
        # own topics, never one of somebody else (EV-1)
        for subscription_id in ids:
            if not owns_topic(client_id, subscription_id):
                raise ValueError(
                    "A subscription id must name a topic under its sender's"
                    " connection id"
                )
        if is_remover(function, version):
            self._withdraw_by_remover(function, key_args, ids, client_id, context)
            return True, []
        call = getattr(target, function, None)
        if not callable(call):
            raise AttributeError(f"Could not find function: {function}")
        speaks = speaks or (lambda: True)

        def unwrap(handlers):
            handlers = iter(handlers)
            return [
                make_callback(arg)
                if kind == _CALLBACK
                else next(handlers)
                if kind == _HANDLER
                else arg
                for arg, kind in zip(args, key_args)
            ]

        # A one-shot is no subscription: each call gets its own listener,
        # and no registration is kept (EV-21)
        if function in _ONCE:

            def once(subscription_id):
                def handler(*inner):
                    if speaks():
                        self._publish(
                            {
                                "a": [name, *inner] if is_call_all else list(inner),
                                "i": subscription_id,
                            },
                            version,
                        )

                return handler

            handlers = [once(subscription_id) for subscription_id in ids]
            return self._sanitize(call(*unwrap(handlers)), target, handlers), []

        key = f"{key_function(function)}\u0000{canonical(key_args)}"
        # Protocol 4: an id names one registration per context. Another one
        # under the same id is a client's mistake, never a replacement (EV-6).
        if version >= ID_VERSION:
            for subscription_id in ids:
                for held in self._subscriptions_on(subscription_id, context):
                    if held.registration.key != key:
                        raise ValueError(
                            "Subscription id already held here by"
                            f" {held.registration.function} with other arguments:"
                            " every target, function and arguments needs its own id"
                        )
        entries = self._contexts.setdefault(context, {})
        entry = entries.get(key)
        if entry:
            added = self._join(entry, ids, request, is_call_all)
            if entry.state == SILENT:
                entry.state = LIVE
            # a pending registration greets everybody once it settled
            self._greet(entry, added)
            return (entry.promise if entry.state == PENDING else entry.result), ids

        entry = _Entry(
            context,
            name,
            target,
            function,
            key,
            [arg for arg in key_args if arg not in (_HANDLER, _CALLBACK)],
            args[0] if function in _ADDERS and args else None,
            function in _ADDERS and self._is_emitter(target, function),
        )
        entry.speaks = speaks
        entry.positions = [_Position(self._fanout(entry, k)) for k in range(len(ids))]
        entries[key] = entry
        self._join(entry, ids, request, is_call_all)
        # a twin that releases is called with the same arguments
        entry.unwrapped = unwrap(position.fanout for position in entry.positions)
        try:
            returned = call(*entry.unwrapped)
        except BaseException:
            self._unlink(entry)
            raise
        if is_promise(returned):

            async def settle():
                try:
                    value = await returned
                except BaseException:
                    # every subscriber learns it, nothing is kept (EV-7)
                    self._unlink(entry)
                    raise
                self._settle(entry, value)
                return entry.result

            entry.promise = self._spawn(settle())
            return entry.promise, ids
        self._settle(entry, returned)
        return entry.result, ids

    def unsubscribe(self, ids, client_id):
        """
        Withdraws subscriptions by id wherever the sender holds them, or for
        an entry {id, context} on that one instance only: a subscription of
        every instance of a class holds one id on each of them (EV-14)
        """
        count = 0
        for entry in ids if isinstance(ids, list) else [ids]:
            if is_event_id(entry):
                count += self._withdraw(entry, client_id)
            elif (
                isinstance(entry, dict)
                and is_event_id(entry.get("id"))
                and isinstance(entry.get("context"), str)
            ):
                count += self._withdraw(entry["id"], client_id, entry["context"])
        return count

    def withdraw_client(self, client_id):
        """A connection went: all its subscriptions are withdrawn (AG-11)"""
        for subscription_id in list(self._by_client.get(client_id, ())):
            self._withdraw(subscription_id, client_id)
        self._by_client.pop(client_id, None)

    def withdraw_event(self, context, event, client_id):
        """
        A client's remove_all_listeners(event): withdraws what it subscribed
        of that event on the context, of all events without one. The emitter
        itself is never touched (EV-15).
        """
        for entry in list(self._contexts.get(context, {}).values()):
            if entry.function not in _ADDERS:
                continue
            if event is not None and entry.event != event:
                continue
            for subscription in entry.subscriptions:
                if subscription.client_id == client_id:
                    self._remove(subscription)

    def list(self, context):
        """
        The registrations of a context. Subscription ids are secrets of
        their connections and never listed (EV-19).
        """
        now = time.monotonic()
        return [
            {
                "function": entry.function,
                "args": entry.args,
                "state": entry.state,
                "subscriptions": [
                    {"label": subscription.label, "callAll": subscription.is_call_all}
                    for subscription in entry.subscriptions
                ],
                "events": entry.events,
                "rate": self._rate(entry, now),
            }
            for entry in self._contexts.get(context, {}).values()
        ]

    def end(self, context, function, args=(), by=None):
        """
        Ends one registration for all its subscriptions, and returns whether
        there was such a registration (EV-20)

        :param args: the arguments it was made with; a single value that is
            no list stands for a list of it
        """
        wanted = canonical(list(args) if isinstance(args, (list, tuple)) else [args])
        for entry in list(self._contexts.get(context, {}).values()):
            if key_function(entry.function) != key_function(function):
                continue
            if canonical(entry.args) == wanted:
                self._ended(entry, {"reason": "ended", "by": by})
                return True
        return False

    def end_functions(self, context, is_gone, end):
        """Ends the registrations of functions a context no longer offers (EV-18)"""
        for entry in list(self._contexts.get(context, {}).values()):
            if is_gone(entry.function):
                self._ended(entry, end)

    def forget_context(self, context, release=True):
        """
        The context ended: its registrations are forgotten, without a notice,
        and their handlers fall silent. What it holds it gives back itself
        when it is disposed; one that cannot be disposed gets the releases
        the book knows. An event emitter's own listeners are always taken
        back.
        """
        for entry in list(self._contexts.pop(context, {}).values()):
            self._unlink(entry)
            if release or entry.is_emitter:
                self._release(entry)

    def clear(self):
        """Forgets everything, without a word"""
        for context in list(self._contexts):
            for entry in list(self._contexts.pop(context).values()):
                self._unlink(entry)

    # --- private ---

    def _spawn(self, coroutine):
        task = asyncio.ensure_future(coroutine)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    def _sanitize(self, returned, target, handlers):
        """
        An emitter that answers with itself to chain calls, as Node's on()
        does, or with the listener it was given, as pyee's, has registered it
        and nothing else to tell
        """
        if returned is target or any(returned is handler for handler in handlers):
            return True
        return returned

    def _fanout(self, entry, k):
        def fanout(*inner):
            if entry.is_silent:
                return
            self._count(entry)
            for subscription in list(entry.positions[k].subscriptions.values()):
                self._publish(
                    {
                        "a": [entry.name, *inner]
                        if subscription.is_call_all
                        else list(inner),
                        "i": subscription.id,
                    },
                    subscription.version,
                )

        return fanout

    def _count(self, entry):
        entry.events += 1
        now = time.monotonic()
        if now - entry.bucket_start >= RATE_WINDOW:
            entry.rate = entry.bucket_count / (now - entry.bucket_start)
            entry.bucket_start = now
            entry.bucket_count = 0
        entry.bucket_count += 1

    @staticmethod
    def _rate(entry, now):
        elapsed = now - entry.bucket_start
        if elapsed >= RATE_WINDOW or entry.rate is None:
            return entry.bucket_count / max(elapsed, 1)
        return entry.rate

    def _join(self, entry, ids, request, is_call_all):
        """Adds the subscriptions a declaration carries, and returns the new ones"""
        added = []
        labels = request.get("l") if isinstance(request.get("l"), dict) else {}
        version = request.get("v")
        for k, subscription_id in enumerate(ids[: len(entry.positions)]):
            # one callback in two handler positions is one subscription
            if ids.index(subscription_id) != k:
                continue
            position = entry.positions[k]
            subscription = position.subscriptions.get(subscription_id)
            if not subscription:
                subscription = _Subscription(
                    subscription_id,
                    request.get("s"),
                    bool(is_call_all),
                    entry,
                    position,
                )
                position.subscriptions[subscription_id] = subscription
                held = self._held.setdefault(subscription_id, {})
                held[(entry.context, entry.key)] = subscription
                self._by_client.setdefault(request.get("s"), set()).add(subscription_id)
                added.append(subscription)
            # the latest declaration speaks for the subscription (EV-5)
            subscription.version = version if isinstance(version, (int, float)) else 0
            if subscription_id in labels:
                subscription.label = labels[subscription_id]
        return added

    def _greet(self, entry, subscriptions):
        """
        Greets new subscriptions of a live registration that can greet: its
        greet() gets one handler per handler position, which reaches the new
        subscription alone. A greeting that fails is told to the program; the
        subscription stays (EV-10).
        """
        greet = getattr(entry.registration, "greet", None)
        if entry.state != LIVE or not callable(greet):
            return

        def failed(error):
            self._emit(
                "greetFailed",
                {
                    "context": entry.name,
                    "function": entry.function,
                    "args": entry.args,
                    "error": error,
                },
            )

        for subscription in subscriptions:
            handlers = [
                self._direct(entry, subscription)
                if position is subscription.position
                else (lambda *inner: None)
                for position in entry.positions
            ]
            try:
                greeting = greet(*handlers)
                if is_promise(greeting):
                    self._watch(greeting, failed)
            except Exception as e:
                failed(e)

    def _direct(self, entry, subscription):
        """A handler that reaches one subscription alone, while it is held"""

        def direct(*inner):
            if entry.is_silent:
                return
            if (
                subscription.position.subscriptions.get(subscription.id)
                is not subscription
            ):
                return
            self._publish(
                {
                    "a": [entry.name, *inner]
                    if subscription.is_call_all
                    else list(inner),
                    "i": subscription.id,
                },
                subscription.version,
            )

        return direct

    def _watch(self, awaitable, failed, done=None):
        """Awaits something next to everything else, and tells how it went"""

        async def watch():
            try:
                result = await awaitable
            except (Exception, asyncio.CancelledError) as e:
                failed(e)
            else:
                if done:
                    done(result)

        try:
            self._spawn(watch())
        except RuntimeError as e:
            # nobody runs an event loop
            if inspect.iscoroutine(awaitable):
                awaitable.close()
            failed(e)

    def _subscriptions_on(self, subscription_id, context):
        """What an id holds on a context: one registration's subscription, more only for clients before protocol 4"""
        return [
            subscription
            for subscription in self._held.get(subscription_id, {}).values()
            if subscription.registration.context == context
        ]

    def _withdraw(self, subscription_id, client_id, name=None):
        count = 0
        for subscription in list(self._held.get(subscription_id, {}).values()):
            if name is not None and subscription.registration.name != name:
                continue
            if subscription.client_id != client_id:
                continue
            self._remove(subscription)
            count += 1
        return count

    def _withdraw_by_remover(self, function, key_args, ids, client_id, context):
        """
        A remover with subscription ids withdraws what it names: the
        subscription held on the registration of its twin event function with
        the remover's own arguments - off_value("x", id) undoes
        on_value("x", id), not on_value("y", id) - else every one the id
        holds on that twin on the context, or on any function when the
        remover names none (EV-16)
        """
        twins = twins_of(function)
        named = {
            f"{key_function(twin)}\u0000{canonical(key_args)}" for twin in twins or []
        }
        for subscription_id in ids:
            held = [
                subscription
                for subscription in self._subscriptions_on(subscription_id, context)
                if subscription.client_id == client_id
                and (twins is None or subscription.registration.function in twins)
            ]
            exact = [s for s in held if s.registration.key in named]
            for subscription in exact or held:
                self._remove(subscription)

    def _remove(self, subscription):
        """Takes a subscription out; the last one out releases its registration"""
        self._forget(subscription)
        entry = subscription.registration
        if not entry.subscriptions:
            self._last_out(entry)

    def _forget(self, subscription):
        """Drops a subscription from every index; its registration decides apart"""
        subscription.position.subscriptions.pop(subscription.id, None)
        held = self._held.get(subscription.id, {})
        hold = (subscription.registration.context, subscription.registration.key)
        if held.get(hold) is subscription:
            del held[hold]
            if not held:
                self._held.pop(subscription.id, None)
                ids = self._by_client.get(subscription.client_id)
                if ids:
                    ids.discard(subscription.id)
                    if not ids:
                        del self._by_client[subscription.client_id]

    def _last_out(self, entry):
        # a pending first call decides once it settled
        if entry.state != LIVE:
            return
        if self._can_release(entry):
            self._unlink(entry)
            self._release(entry)
        else:
            # no way to release: kept, silent, and reused by the next
            # subscriber (EV-12)
            entry.state = SILENT

    def _settle(self, entry, value):
        # An emitter that answers with itself or with the listener returns no
        # registration, even when it can be disposed as an instance
        handlers = [position.fanout for position in entry.positions]
        is_own = value is entry.target or any(value is h for h in handlers)
        registration = not entry.is_emitter and not is_own and is_registration(value)
        if entry.state != PENDING:
            # forgotten meanwhile, the instance ended: nobody owns it any more
            if registration:
                entry.registration = value
                self._release(entry)
            return
        if registration:
            entry.registration = value
            # the object itself never travels: what it answers rides along as
            # its value (EV-7)
            entry.result = getattr(value, "value", True)
            ended = getattr(value, "ended", None)
            if is_promise(ended):
                self._watch(
                    ended,
                    lambda error: self._ended(
                        entry,
                        {
                            "reason": str(error) or type(error).__name__,
                            "by": "source",
                            "failed": True,
                        },
                    ),
                    lambda result: self._ended(
                        entry,
                        {
                            "reason": result
                            if isinstance(result, str) and result
                            else "ended",
                            "by": "source",
                        },
                    ),
                )
        else:
            entry.result = self._sanitize(value, entry.target, handlers)
        entry.state = LIVE
        subscriptions = entry.subscriptions
        if subscriptions:
            self._greet(entry, subscriptions)
        else:
            self._last_out(entry)

    def _unlink(self, entry):
        """Takes a registration out of the book; its handlers fall silent"""
        entry.state = GONE
        entries = self._contexts.get(entry.context)
        if entries and entries.get(entry.key) is entry:
            del entries[entry.key]
            if not entries:
                del self._contexts[entry.context]
        for subscription in entry.subscriptions:
            self._forget(subscription)

    def _ended(self, entry, end):
        """
        A registration ended for another reason than its last subscription
        leaving: every subscription of protocol 4 is told (EV-17)
        """
        if entry.state == GONE:
            return
        subscriptions = entry.subscriptions
        self._unlink(entry)
        self._release(entry)
        for subscription in subscriptions:
            if subscription.version >= NOTICE_VERSION:
                self._publish(
                    {"i": subscription.id, "end": {**end, "context": entry.name}},
                    subscription.version,
                )

    def _can_release(self, entry):
        """Whether the agent knows how to undo the call of a registration"""
        twin = release_twin_of(entry.function)
        return (
            entry.registration is not None
            or entry.is_emitter
            or (twin is not None and callable(getattr(entry.target, twin, None)))
            or callable(getattr(entry.target, "remove_listener", None))
        )

    def _release(self, entry):
        """
        Undoes the call: through the registration it returned, an event
        emitter's own remove_listener, else the class's twin of the event
        function with the same arguments, or its remove_listener
        """

        def failed(error):
            self._emit(
                "releaseFailed",
                {
                    "context": entry.name,
                    "function": entry.function,
                    "args": entry.args,
                    "error": error,
                },
            )

        try:
            registration, target = entry.registration, entry.target
            twin = getattr(target, release_twin_of(entry.function) or "", None)
            if registration is not None:
                entry.registration = None
                dispose, args = _disposer(registration)
                released = dispose(*args)
                if is_promise(released):
                    self._watch(released, failed)
            elif not entry.is_emitter and callable(twin):
                released = twin(*entry.unwrapped)
                if is_promise(released):
                    self._watch(released, failed)
            elif callable(getattr(target, "remove_listener", None)):
                for position in entry.positions:
                    target.remove_listener(entry.event, position.fanout)
        except Exception as e:
            failed(e)
