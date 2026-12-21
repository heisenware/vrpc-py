# vrpc/client.py

"""VrpcClient calls what agents serve, and the proxies it hands out stand for instances"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import platform
import re
import sys
import uuid
import weakref
from collections import defaultdict, namedtuple
from collections.abc import Awaitable, Callable, Sequence
from contextlib import suppress
from typing import Any, cast

import aiomqtt
from nanoid import generate as nanoid
from pyee.asyncio import AsyncIOEventEmitter as EventEmitter

from . import _json, _pattern
from ._function_list import PROTOCOL as _CLASS_PROTOCOL
from ._mqtt import (
    KEEPALIVE,
    Backoff,
    Subscriptions,
    connection_options,
    create_hash,
    stop,
)
from .errors import RemoteError
from .nosideeffects import nosideeffects as _is_free_of_side_effects
from .registrations import canonical
from .types import (
    CallAllEntry,
    RegistrationInfo,
    Subscriber,
    Subscription,
    SystemInformation,
    VrpcProxy,
)

logger = logging.getLogger(__name__)

VRPC_PROTOCOL_VERSION = 4

_CLIENT_INFO = "__clientInfo__"
_PROBE = "__probe__"

# The functions of an event emitter, as pyee names them and as Node.js does
_ADDERS = ("on", "add_listener", "addListener")
_EMITTER_REMOVERS = ("off", "remove_listener", "removeListener")
_REMOVE_ALL = ("remove_all_listeners", "removeAllListeners")
# The functions that take back what a function among their arguments
# subscribed
_REMOVER = re.compile(r"^(off|remove|unmonitor|unsignal)")
# How a proxy's vrpc_on reaches the wrapping of its arguments
_VRPC_ON = "vrpc_on"

# What a class info says a function returns that takes handlers (CL-8)
_DECLARED_REGISTRATION = re.compile(
    r"^(?:(?:Promise|Awaitable|Coroutine)\.?\s*[<\[].*?)?Registration\s*[>\]]?$"
)

# What update_credentials leaves as it is
_KEEP: Any = object()

# A call that waits for an answer: its future, the agent that answers, how
# errors name it, and the arguments it declared subscriptions with
_Waiting = namedtuple("_Waiting", "future agent call context function args")


def _listed(names, maximum=8):
    """Names for an error message: the first few, and how many there are"""
    names = list(names)
    if not names:
        return "none"
    shown = ", ".join(names[:maximum])
    return f"{shown}, ... ({len(names)})" if len(names) > maximum else shown


def _because(reason):
    # a timeout says how long the client waited; what follows the colon
    # says for what, as far as the agents' announcements tell
    return f": {reason}" if reason else ""


def _kind(value):
    return "nothing" if value is None else type(value).__name__


def _ref(callback):
    """What tells two functions apart, also one that cannot be hashed"""
    try:
        hash(callback)
        return callback
    except TypeError:
        return id(callback)


def _base36(number):
    digits = ""
    while True:
        number, digit = divmod(number, 36)
        digits = "0123456789abcdefghijklmnopqrstuvwxyz"[digit] + digits
        if not number:
            return digits


def _is_event_id(value):
    return isinstance(value, str) and value.startswith("__e__")


class _Proxy:
    """
    Stands for an instance elsewhere. It has the member functions its class
    listed when the proxy was made, each to be awaited, and

      vrpc_client_id: who uses the client the proxy is of
      vrpc_connection_id: the connection of that client
      vrpc_instance_id: the name of the instance
      vrpc_proxy_id: tells this proxy from every other
    """

    def __init__(
        self,
        client: VrpcClient,
        agent: str,
        class_name: str,
        instance: str,
        proxy_id: str,
        functions: Sequence[str],
    ) -> None:
        self.vrpc_client_id: str = client.get_client_id()
        self.vrpc_connection_id: str = client.get_connection_id()
        self.vrpc_instance_id: str = instance
        self.vrpc_proxy_id: str = proxy_id
        self._client = client
        self._agent = agent
        self._class_name = class_name
        self._instance = instance
        self._functions = frozenset(functions)
        # a class that has functions of these names keeps them
        for name in ("vrpc_on", "vrpc_off"):
            if name in self._functions:
                setattr(self, name, self._function(name))

    def __getattr__(self, name: str) -> Callable[..., Awaitable[Any]]:
        if name.startswith("_"):
            # what Python itself looks for is no function of the instance
            raise AttributeError(name)
        if name not in self._functions:
            raise AttributeError(
                f'Class "{self._class_name}" of agent "{self._agent}" lists no'
                f' member function "{name}"'
            )
        return self._function(name)

    def _function(self, name):
        client = self._client
        if name in _REMOVE_ALL:

            async def remove_all(event=None):
                return await client._remove_all_listeners(self, name, event)

            return remove_all

        async def remote(*args):
            return await client._call_proxy(self, name, list(args))

        remote.__name__ = name
        return remote

    async def vrpc_on(self, function_name: str, *args: Any) -> Any:
        """
        Subscribes to a function that calls its handlers again and again,
        whatever its name: every function among the arguments is a handler
        """
        return await self._client._vrpc_on(self, function_name, list(args))

    async def vrpc_off(self, function_name: str) -> bool:
        """
        Withdraws what this client subscribed of a function on this
        instance, and returns whether there was something
        """
        return await self._client._vrpc_off(self, function_name)


class _Subscription:
    """
    What a call of an event function declared with one of its handlers: one
    per target, function, arguments and handler, named by its id
    """

    def __init__(
        self,
        subscription_id,
        identity,
        agent,
        class_name,
        instance,
        event,
        function_name,
        is_call_all,
        selection,
        callback,
    ):
        self.id = subscription_id
        self.topic = subscription_id[5:]
        self.identity = identity
        self.agent = agent
        self.class_name = class_name
        # the instance, None for the class itself
        self.instance = instance
        self.event = event
        self.function_name = function_name
        self.is_call_all = is_call_all
        # the instances a subscription of all instances selects, None: all
        self.selection = selection
        self.callback = callback
        # the request that declares it, once one has left: {"topic", "c",
        # "f", "a", "l"}
        self.declaration = None
        # the calls on their way that declare it (_declaring)
        self.asked = 0
        # an agent answered a declaration of it without an error
        self.answered = False
        self.confirmed = False
        # its agent went offline: declared again once that is back
        self.lost = False
        # the instances a subscription of all instances was withdrawn at
        self.withdrawn = set()


class VrpcClient(EventEmitter):
    """
    Client for creating proxies and remotely calling functions.

    Events:
      connect: the broker took the client; its subscriptions follow, and
        connect() returns once they stand
      offline: the broker could not be reached, or the connection is lost;
        once for an outage
      close: a connection to the broker closed, or could not be made
      reconnect: the client tries its broker again
      error (exception): what kept the client from its broker, each time; a
        SubscribeError for subscriptions the broker refused or reduced
      agent (info): an agent announced itself, or went offline: {domain,
        agent, status, hostname, version}
      agentGone (where): an agent was unregistered, {domain, agent}: it has
        left what the client lists, with its classes ('classGone') and
        their instances ('instanceGone')
      class (info): an agent announced what a class offers: {domain, agent,
        className, instances, memberFunctions, staticFunctions, meta}
      classGone (where): a class is no longer offered, {domain, agent,
        className}: its agent took the class info back, or was unregistered.
        'instanceGone' names its instances before
      instanceNew (names, where): shared instances that are new
      instanceGone (names, where): shared instances that are gone
      ended (id, reason, by, info): what a subscription listened to ended,
        by its source or by somebody's decision
      lost (id, reason, info): a subscription is lost: its agent went
        offline ('agentOffline'), its instance away ('instanceGone'), its
        class is no longer offered ('classGone')
      healed (id, info): a subscription lost with its agent is back
      undelivered (id, error, info): an event or a callback could not be
        sent, its function is not called for it
      end: the client was ended, after the 'close' of its connection if it
        had one: its last event
    """

    def __init__(
        self,
        domain: str,
        agent: str = "*",
        broker: str = "mqtts://broker.hivemq.com:8883",
        username: str | None = None,
        password: str | None = None,
        token: str | None = None,
        timeout: float = 12,
        identity: str | None = None,
        best_effort: bool = True,
        requires_schema: bool = False,
        mqtt_client_id: str | None = None,
        observes: bool = False,
        keepalive: int = KEEPALIVE,
        verify_broker: bool = False,
        ca_file: str | None = None,
    ) -> None:
        """
        :param domain: what agents and clients share: they see each other
            within a domain and nobody outside it
        :param agent: the agent that is meant where none is named
        :param broker: <scheme>://<host>[:<port>], with mqtt, mqtts, ws or wss
        :param username: with a password, what the client logs in with
        :param token: a token the client logs in with, as its password
        :param mqtt_client_id: the id at the broker, made up if not given
        :param timeout: how long to wait for a connection and for an answer,
            in seconds
        :param identity: names who uses the client: all its connections tell
            agents the same client id
        :param best_effort: sends at QoS 0, else at QoS 1
        :param requires_schema: gets the meta data of classes as well
        :param observes: the client only observes: it sends no request for a
            function the class info does not declare free of side effects.
            Implies requires_schema.
        :param keepalive: the MQTT keepalive interval, in seconds
        :param verify_broker: with TLS the connection is encrypted, but only
            with this the client checks who it talks to: the broker needs a
            valid certificate for the host name in its URL, from an authority
            the system trusts
        :param ca_file: trusts the certificates in this file (PEM) instead.
            Implies verify_broker.
        """
        super().__init__()
        if not domain:
            raise ValueError("The domain must be specified")
        if any(c in domain for c in "+/#*"):
            raise ValueError(
                'The domain must NOT contain any of those characters: "+", "/", "#", "*"'
            )
        if any(c in agent for c in "+/#"):
            raise ValueError(
                'The agent must NOT contain any of those characters: "+", "/", "#"'
            )
        if identity and any(c in identity for c in "+/#$"):
            raise ValueError(
                'The identity must NOT contain any of those characters: "+", "/", "#", "$"'
            )
        # it becomes the second level of every topic the client receives on
        if mqtt_client_id is not None:
            if not isinstance(mqtt_client_id, str) or not mqtt_client_id:
                raise ValueError("The mqtt_client_id must be a non-empty string")
            if any(c in mqtt_client_id for c in "+/#"):
                raise ValueError(
                    'The mqtt_client_id must NOT contain any of those characters: "+", "/", "#"'
                )

        self.domain = domain
        self.default_agent = agent
        self.broker = broker
        self.username = username
        self.password = password
        self.token = token
        self.timeout = timeout
        self.identity = identity
        self.qos = 0 if best_effort else 1
        self.observes = observes is True
        # a client that only observes needs the declarations of the meta data
        self.requires_schema = requires_schema or self.observes
        self.keepalive = keepalive
        # what the URL names of a login counts, as for mqtt.js
        self._connection, self._url_login = connection_options(
            broker, verify_broker, ca_file
        )

        self._instance = nanoid(size=8)
        self.mqtt_client_id = mqtt_client_id or self._create_mqtt_client_id()
        # Who uses the client, and this one connection of theirs: its own
        # MQTT client id, so that a broker can confine it to its own topics,
        # and a secret, so that nobody can speak for it (CL-1)
        self.vrpc_client_id = f"{domain}/{platform.node()}/{identity or self._instance}"
        self._connection_id = f"{domain}/{self.mqtt_client_id}/{nanoid(size=16)}"

        self._agents: defaultdict[str, Any] = defaultdict(lambda: {"classes": {}})
        # request id -> who waits for the first answer
        self._pending_calls: dict[Any, _Waiting] = {}
        # promise id -> who waits for the second answer
        self._promises: dict[Any, _Waiting] = {}
        # callback id -> (function, what was called)
        self._pending_callbacks: dict[Any, tuple[Any, dict[str, Any]]] = {}
        # topic -> subscription, and what gives each call its topic:
        # callback -> {identity of the subscription -> topic}
        self._subscriptions: dict[str, _Subscription] = {}
        self._subscription_topics: dict[Any, dict[str, str]] = {}
        self._subscription_count = 0
        # emitter -> {event -> the one callback standing for that contract}
        self._emitter_listeners: weakref.WeakKeyDictionary[Any, Any] = (
            weakref.WeakKeyDictionary()
        )
        self._labels: dict[Any, Any] = {}
        # the agents to declare the subscriptions again to (CL-6), and
        # agent -> the withdrawals it could not be told yet (CL-11)
        self._redeclare: set[str] = set()
        self._withdrawals: dict[str, Any] = {}
        # <agent>/<class>/<instance> -> the proxies create() was told to keep
        self._proxies: dict[str, Any] = {}
        # <agent>/<class>/<instance> -> the isolated instances this
        # connection created: no class info lists them
        self._own_isolated: dict[str, tuple[str, str, str]] = {}
        self._invoke_id = 0
        self._proxy_id = 0
        self._client: Any = None
        # The task that keeps the connection, and those that send something
        self._runner: Any = None
        self._tasks: set[Any] = set()
        # connected: the broker took the client. The inbox stands once it
        # took the subscriptions as well: answers can arrive.
        self._is_connected = False
        self._inbox_ready = False
        self._inbox_stands: Any = None
        self._inbox_waiters: set[Any] = set()
        self._is_leaving = False
        self._is_silent = False
        self._failure: BaseException | None = None
        self._probe_timer: Any = None
        # set to try the broker at once instead of waiting out a back-off
        self._hurry: Any = None
        self._backoff = Backoff()
        self._subscribed = Subscriptions(self.qos, self._report)

    def _report(self, error):
        self.emit("error", error)

    @staticmethod
    def _log_error(error):
        logger.debug(f"Client error: {error}")

    # --- Connection ---

    def get_client_id(self) -> str:
        """
        The id of who uses the client: the same for every client constructed
        with the same domain, host and identity. Agents get it with the
        presence of a connection and can tell which connections belong
        together.
        """
        return self.vrpc_client_id

    def get_connection_id(self) -> str:
        """
        The id of this connection, <domain>/<mqttClientId>/<secret>: answers,
        callbacks and events arrive on topics under it. Whoever knows it can
        speak for the connection, so it is not for logs.
        """
        return self._connection_id

    async def connect(self, keep_trying: bool = False) -> None:
        """
        Connects to the broker and returns once requests can be sent: the
        broker took the client and its subscriptions. What the broker
        retains of the agents has arrived by then with a broker that sends
        it along with the subscription, as Mosquitto does; who needs a
        particular agent or class waits for its 'agent' or 'class' event. A
        connection that is lost later comes back by itself.

        A broker that is not there, or refuses the client, is tried again
        and again; what it says is emitted as 'error'. When no connection
        stands within [timeout], a TimeoutError is raised, whose cause is
        what kept the client from connecting last.

        :param keep_trying: the client keeps trying after that, until end(),
            and emits 'connect' once it is connected; a further
            connect(keep_trying=True) waits for it. Without, the client gives
            up at the timeout and must be connected again.
        """
        if self._inbox_ready:
            return
        if self._is_connected:
            # connected, its subscriptions on their way: waited for, never
            # ended from here
            keep_trying = True
        if not self._runner or self._runner.done():
            self._is_leaving = False
            self._is_silent = False
            self._failure = None
            self._inbox_stands = asyncio.Event()
            self._hurry = asyncio.Event()
            self._backoff.restore()
            if self._log_error not in self.listeners("error"):
                # An error nobody listens to would be raised. One listener,
                # however often the client connects (end() takes it away
                # with the others)
                self.on("error", self._log_error)
            self._runner = asyncio.ensure_future(self._run())
        runner = self._runner
        standing = asyncio.ensure_future(self._inbox_stands.wait())
        try:
            await asyncio.wait(
                {standing, runner},
                timeout=self.timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
        finally:
            standing.cancel()
        if self._inbox_ready:
            return
        if runner.done():
            raise ConnectionError("The client was ended")
        if not keep_trying:
            # a client that gave up tries no more
            await self._stop()
        raise TimeoutError(
            f"Connection trial timed out (> {self.timeout} s)"
        ) from self._failure

    def update_credentials(
        self,
        username: str | None = _KEEP,
        password: str | None = _KEEP,
        token: str | None = _KEEP,
    ) -> None:
        """
        Replaces what the client logs in with, a renewed token, say; only
        what is given changes, and None takes it away. A connection that
        stands carries on undisturbed and the next one logs in with it; a
        client that is being refused right now tries again at once instead
        of waiting.
        """
        if username is not _KEEP:
            self.username = username
        if password is not _KEEP:
            self.password = password
        if token is not _KEEP:
            self.token = token
        self._backoff.restore()
        if self._hurry:
            self._hurry.set()

    async def reconnect_with_token(self, token: str, agent: str | None = None) -> None:
        """
        Leaves the broker and comes back with another token. The agents do
        not learn of it: what the connection holds with them stays.

        :param agent: the agent that is meant from now on where none is named
        """
        self.token = token
        if agent is not None:
            self.default_agent = agent
        await self._stop(is_silent=True)
        self._lose_answers("this client lost its connection")
        await self.connect()

    async def end(self) -> None:
        """
        Says goodbye to the agents it used and disconnects, for good: the
        client does not log in again by itself. What it subscribed is over.
        'close' tells that its connection closed, if it had one, and 'end'
        is its last event: nobody listens to its events after that.
        """
        if not self._runner:
            return
        # whoever ends says so, and nothing after it
        self._lose_answers("the client ended")
        await self._stop()
        self._runner = None
        self._pending_callbacks.clear()
        # the agents withdraw what this connection held: nothing to declare
        # again, nothing left to withdraw
        self._subscriptions = {}
        self._redeclare.clear()
        self._withdrawals.clear()
        self.emit("end")
        self.remove_all_listeners()

    async def _stop(self, is_silent=False):
        if self._probe_timer:
            self._probe_timer.cancel()
            self._probe_timer = None
        self._is_silent = is_silent
        runner = self._runner
        if runner and not runner.done():
            await stop(runner, lambda: self._is_leaving)
            if not runner.cancelled():
                # what ended it is nobody's to raise any more
                runner.exception()
        self._is_connected = False
        self._inbox_ready = False

    async def _run(self):
        """Keeps a connection to the broker, until cancelled"""
        is_offline = False
        while True:
            try:
                async with self._connect() as client:
                    self._client = client
                    try:
                        await self._handle_connect(client)
                        is_offline = False
                        self._backoff.restore()
                        async for message in client.messages:
                            await self._handle_message(message)
                    except asyncio.CancelledError:
                        # A broker sends a will only for a connection that
                        # broke: a client that ends says so itself (CL-4)
                        self._is_leaving = True
                        await self._say_goodbye()
                        raise
            except aiomqtt.MqttError as error:
                # for connect() to tell what kept the client from connecting
                self._failure = error
                logger.warning(f"No connection to {self.broker}: {error}")
                self.emit("error", error)
                delay = self._backoff.failed(error)
                self._close()
                if not is_offline:
                    # once for an outage, however often the broker is tried
                    is_offline = True
                    self._forget_agents()
                    self.emit("offline")
                self.emit("close")
            except asyncio.CancelledError:
                # only a connection that stood has closed
                stood = self._is_connected
                self._close()
                if stood:
                    self.emit("close")
                raise
            # new credentials are tried at once (update_credentials)
            self._hurry.clear()
            with suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._hurry.wait(), delay)
            self.emit("reconnect")

    def _close(self):
        """A connection is no more: the next one subscribes its inbox anew"""
        self._client = None
        self._is_connected = False
        self._inbox_ready = False
        self._inbox_stands.clear()
        # an answer can no longer arrive on it
        self._lose_answers("this client lost its connection")

    def _forget_agents(self):
        """
        What the agents announced is as old as the connection it arrived on:
        the next one brings everything the broker retains anew. The agents
        delete the isolated instances of a connection whose will is out.
        """
        self._agents.clear()
        self._proxies.clear()
        self._own_isolated.clear()

    def _connect(self):
        # what the broker sees: a token rides as the password
        username = self.username
        password = self.password
        if self.token:
            username = username or (
                f"{self.domain}:client@{platform.node()}-{sys.platform}-py"
            )
            password = self.token
        if self._url_login:
            username, password = self._url_login
        return aiomqtt.Client(
            **self._connection,
            username=username,
            password=password,
            identifier=self.mqtt_client_id,
            keepalive=self.keepalive,
            # only what agents announce is retained (TR-4)
            will=aiomqtt.Will(
                topic=f"{self._connection_id}/{_CLIENT_INFO}",
                payload=json.dumps(
                    {"status": "offline", "clientId": self.vrpc_client_id}
                ),
                retain=False,
            ),
        )

    def _presence(self, status):
        return json.dumps(
            {
                "status": status,
                "clientId": self.vrpc_client_id,
                "v": VRPC_PROTOCOL_VERSION,
            }
        )

    async def _handle_connect(self, client):
        """
        Subscribes after every connect (TR-2). No request is sent before the
        broker took the subscriptions: its answer would be lost. Answers and
        callbacks arrive on the connection's own topic, events and notices
        one level below - never more, whoever the client is named after
        (CL-2).
        """
        self._inbox_ready = False
        # Everything is declared again as agents of protocol 4 show up: one
        # that saw this connection go has withdrawn it, one that did not
        # keeps it, and declaring again changes nothing there (CL-6)
        for subscription in self._subscriptions.values():
            self._redeclare.add(subscription.agent)
        self._is_connected = True
        logger.info("Client connected successfully.")
        self.emit("connect")
        agent_filter = self.default_agent if self.default_agent != "*" else "+"
        info_topic = "__classInfo__" if self.requires_schema else "__classInfoConcise__"
        # what the broker refuses is told as an error, and tried again (TR-7)
        await self._subscribed.subscribe(
            client, [f"{self.domain}/{agent_filter}/__agentInfo__"]
        )
        await self._subscribed.subscribe(
            client, [f"{self.domain}/{agent_filter}/+/{info_topic}"]
        )
        await self._subscribed.subscribe(
            client, [self._connection_id, f"{self._connection_id}/+"]
        )
        # What the broker retains of the agents came along with those
        # subscriptions: it is taken before anybody is told that requests
        # can be sent
        while self._arrived(client):
            await self._handle_message(await client.messages.__anext__())
        self._inbox_ready = True
        self._inbox_stands.set()
        for waiter in list(self._inbox_waiters):
            waiter()
        for agent in list(self._redeclare):
            self._redeclare_to(agent)
        for agent in list(self._withdrawals):
            self._flush_withdrawals(agent)

    @staticmethod
    def _arrived(client):
        """How many messages wait to be taken"""
        try:
            return len(client.messages)
        except TypeError:
            return client._queue.qsize()

    async def _say_goodbye(self):
        if not self._is_silent:
            with suppress(Exception):
                await asyncio.wait_for(
                    self._client.publish(
                        f"{self._connection_id}/{_CLIENT_INFO}",
                        self._presence("offline"),
                        qos=self.qos,
                    ),
                    2,
                )
        await self._subscribed.release(self._client)

    def _spawn(self, coroutine):
        """Runs something next to the messages: a loop does not keep its tasks"""
        task = asyncio.ensure_future(coroutine)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    def _lose_answers(self, reason, agent=None, only_second=False):
        """
        The answers that can no longer arrive: their calls fail at once, and
        a late answer finds nobody waiting

        :param agent: only those this agent owes
        :param only_second: only the results of promises, the second answers
        """
        books = (
            (self._promises,) if only_second else (self._pending_calls, self._promises)
        )
        for book in books:
            for key, waiting in list(book.items()):
                if agent is not None and waiting.agent != agent:
                    continue
                del book[key]
                if not waiting.future.done():
                    waiting.future.set_exception(
                        ConnectionError(f"{waiting.call} lost its answer: {reason}")
                    )

    def _check_connected(self):
        if not self._is_connected:
            raise ConnectionError("Client is not connected")

    @staticmethod
    def _expect_args(shape, args):
        if args is not None and not isinstance(args, (list, tuple)):
            raise TypeError(
                f'"args" lists the arguments in a list, {shape}: got {_kind(args)}'
            )
        return list(args or [])

    @staticmethod
    def _expect_name(shape, instance):
        if not isinstance(instance, str) or not instance:
            raise TypeError(
                f"The instance's name comes first and is a string, {shape}:"
                f" got {_kind(instance)}"
            )

    # --- Instances and calls ---

    async def create(
        self,
        class_name: str,
        instance: str | None = None,
        args: Sequence[Any] | None = None,
        agent: str | None = None,
        is_isolated: bool = False,
        cache_proxy: bool = False,
    ) -> VrpcProxy:
        """
        Creates an instance and returns a proxy to it. One that exists is
        not created again: the proxy is one to what is there. A class that
        is not there yet is waited for, as long as [timeout].

        :param instance: its name, one is made up if not given
        :param args: the arguments of its constructor
        :param is_isolated: the instance is the client's alone, and gone
            when the client is
        :param cache_proxy: get_instance() gives the same proxy again
        """
        shape = "create(class_name, instance, args, agent, is_isolated, cache_proxy)"
        args = self._expect_args(shape, args)
        self._check_connected()
        instance = instance or nanoid(size=8)
        agent = agent or self.default_agent
        if agent == "*":
            raise ValueError("Agent must be specified")
        function_name = "__createIsolated__" if is_isolated else "__createShared__"
        payload = self._payload(class_name, function_name, [instance, *args])
        topic = f"{self.domain}/{agent}/{class_name}/__static__/{function_name}"
        # an agent that is still starting is waited for
        await self._wait_until_class_is_online(agent, class_name)
        call = (
            f'Proxy creation for class "{class_name}" on agent "{agent}"'
            f' and domain "{self.domain}"'
        )
        instance = await self._ask(agent, topic, payload, call)
        proxy = self._create_proxy(agent, class_name, instance)
        key = f"{agent}/{class_name}/{instance}"
        if is_isolated:
            # no class info lists an isolated instance: its creator
            # remembers it
            self._own_isolated[key] = (agent, class_name, instance)
        if cache_proxy:
            self._proxies[key] = proxy
        return proxy

    def _create_proxy(self, agent, class_name, instance):
        functions = self._plain(
            self._class_info(agent, class_name).get("memberFunctions")
        )
        proxy_id = f"{self._instance}-{self._proxy_id}"
        self._proxy_id += 1
        return _Proxy(self, agent, class_name, instance, proxy_id, functions)

    async def get_instance(
        self,
        instance: str,
        agent: str | None = None,
        class_name: str | None = None,
        no_wait: bool = False,
    ) -> VrpcProxy:
        """
        Returns a proxy to an instance that exists: a shared one, or an
        isolated one this client created. Waits for it to be announced, as
        long as [timeout].

        :param no_wait: fails at once when the client has not heard of it
        """
        self._expect_name(
            "get_instance(instance, agent, class_name, no_wait)", instance
        )
        self._check_connected()
        # Instance names are unique per agent only: a kept proxy is served
        # when it is the one match for the given agent and class
        kept = [
            proxy
            for proxy in self._proxies.values()
            if proxy._instance == instance
            and (not agent or proxy._agent == agent)
            and (not class_name or proxy._class_name == class_name)
        ]
        if len(kept) == 1:
            return kept[0]
        agent, class_name = await self._find_instance(
            instance, agent, class_name, no_wait
        )
        return self._create_proxy(agent, class_name, instance)

    async def delete(
        self,
        instance: str,
        agent: str | None = None,
        class_name: str | None = None,
        no_wait: bool = False,
    ) -> bool:
        """
        Deletes an instance the client has heard of, and returns whether
        there was one for the agent to delete
        """
        self._expect_name("delete(instance, agent, class_name, no_wait)", instance)
        self._check_connected()
        agent, class_name = await self._find_instance(
            instance, agent, class_name, no_wait
        )
        payload = self._payload(class_name, "__delete__", [instance])
        topic = f"{self.domain}/{agent}/{class_name}/__static__/__delete__"
        await self._wait_until_inbox(class_name, "__delete__", agent)
        key = f"{agent}/{class_name}/{instance}"
        self._proxies.pop(key, None)
        deleted = await self._ask(agent, topic, payload)
        if deleted is True:
            self._own_isolated.pop(key, None)
            # The answer and the class info that no longer lists the
            # instance travel on different topics, and a broker need not
            # keep their order: what this client deleted is gone for it at
            # once
            self._forget_instance(agent, class_name, instance)
        return deleted

    def _forget_instance(self, agent, class_name, instance):
        info = self._class_info(agent, class_name)
        instances = info.get("instances")
        if not isinstance(instances, list) or instance not in instances:
            return
        info["instances"] = [name for name in instances if name != instance]
        where = {"domain": self.domain, "agent": agent, "className": class_name}
        self.emit("instanceGone", [instance], where)
        self._clear_subscriptions(
            lost_instance=instance, agent=agent, class_name=class_name
        )

    def _forget_class(self, agent, class_name):
        """
        A class info was taken back: its agent no longer offers the class
        (CL-13). The class leaves what this client lists with all it had:
        its instances are gone, as a class info that no longer lists them
        says it, and so is what this client subscribed on the class itself.
        """
        if agent not in self._agents:
            return
        info = self._agents[agent]["classes"].pop(class_name, None)
        if info is None:
            return
        where = {"domain": self.domain, "agent": agent, "className": class_name}
        instances = info.get("instances")
        instances = list(instances) if isinstance(instances, list) else []
        if instances:
            self.emit("instanceGone", instances, where)
        # the isolated instances this connection made of it went along
        gone = list(instances)
        for key, own in list(self._own_isolated.items()):
            if own[0] == agent and own[1] == class_name:
                del self._own_isolated[key]
                gone.append(own[2])
        for instance in gone:
            self._proxies.pop(f"{agent}/{class_name}/{instance}", None)
            self._clear_subscriptions(
                lost_instance=instance, agent=agent, class_name=class_name
            )
        self._clear_subscriptions(lost_class=class_name, agent=agent)
        self.emit("classGone", where)

    def _forget_agent(self, agent):
        """
        An agent info was taken back: the agent was unregistered (CL-13). It
        leaves what this client lists with its classes, and nothing waits
        for it to come back.
        """
        info = self._agents.get(agent)
        if info is None:
            return
        for class_name in list(info["classes"]):
            self._forget_class(agent, class_name)
        del self._agents[agent]
        self._redeclare.discard(agent)
        self._withdrawals.pop(agent, None)
        self.emit("agentGone", {"domain": self.domain, "agent": agent})

    async def call_static(
        self,
        class_name: str,
        function_name: str,
        args: Sequence[Any] | None = None,
        agent: str | None = None,
    ) -> Any:
        """
        Calls a function of a class itself. A function among the arguments
        is called back once, or again and again where the function is an
        event function.
        """
        args = self._expect_args(
            "call_static(class_name, function_name, args, agent)", args
        )
        self._check_connected()
        agent = agent or self.default_agent
        if self.observes:
            await self._wait_until_class_is_online(agent, class_name)
            self._assert_observes_call(agent, class_name, function_name)
        wrapped = await self._wrap_arguments(
            agent, class_name, None, None, function_name, args
        )
        if wrapped is None:
            # what the call asked for was done here
            return None
        payload = self._payload(class_name, function_name, wrapped)
        topic = f"{self.domain}/{agent}/{class_name}/__static__/{function_name}"

        async def send():
            await self._wait_until_class_is_online(agent, class_name)
            self._declare(payload, topic)
            return await self._ask(agent, topic, payload)

        return await self._declaring(wrapped, send)

    async def call_all(
        self,
        class_name: str,
        function_name: str,
        args: Sequence[Any] | None = None,
        agent: str | list[str] | None = None,
        instances: str | list[str] | None = None,
    ) -> list[CallAllEntry] | None:
        """
        Calls a function on all shared instances of a class at once, and
        returns one entry per instance: {id, val} or {id, err}. A function
        among the arguments is called with the name of the instance first.
        A call that only took handlers back returns None.

        :param agent: an agent, or several: a name pattern (`edge-*`, `*`
            by default) asks every online agent that offers the class, a
            list each agent listed. Every entry names its agent then.
        :param instances: the instances to call: a name pattern (`line-*`),
            or a list of names and patterns. All if not given.
        """
        shape = "call_all(class_name, function_name, args, agent, instances)"
        args = self._expect_args(shape, args)
        self._check_connected()
        agent = agent or self.default_agent
        if instances is not None and not _pattern.is_selection(instances):
            raise ValueError(
                f"Invalid instances: {_json.quoted(instances)}"
                " (a name pattern, or a list of names and patterns)"
            )
        # a selection of everything is no selection
        selection = instances
        if instances is not None and _pattern.selects_all(instances):
            selection = None
        if isinstance(agent, list) or "*" in agent:
            return await self._call_all_agents(
                class_name, function_name, args, agent, selection
            )
        special = "__callAll__"
        if selection is not None:
            await self._wait_until_class_is_online(agent, class_name)
            statics = self._plain(
                self._class_info(agent, class_name).get("staticFunctions")
            )
            if "__callMatching__" not in statics:
                return await self._call_selected(
                    agent, class_name, function_name, args, selection
                )
            special = "__callMatching__"
        topic = f"{self.domain}/{agent}/{class_name}/__static__/{special}"
        if self.observes:
            self._assert_observes(agent, class_name, special)
        wrapped = await self._wrap_arguments(
            agent,
            class_name,
            None,
            None,
            function_name,
            args,
            is_call_all=True,
            selection=selection,
        )
        if wrapped is None:
            return None
        # the instances of the class are called: the function travels with
        # the arguments (ALL-1, ALL-4)
        if selection is None:
            wrapped = [function_name, *wrapped]
        else:
            wrapped = [selection, function_name, *wrapped]
        payload = self._payload(class_name, function_name, wrapped)

        async def send():
            await self._wait_until_class_is_online(agent, class_name)
            self._declare(payload, topic)
            return await self._ask(agent, topic, payload)

        return await self._declaring(wrapped, send)

    async def _call_all_agents(
        self, class_name, function_name, args, agents, selection
    ):
        """
        call_all on several agents: those a list names, or every online
        agent that offers the class and whose name a pattern matches - all
        at once, every entry naming its agent
        """
        if isinstance(agents, list):
            names = agents
        else:
            names = [
                name
                for name in self.get_available_agents()
                if class_name in self._agents[name]["classes"]
                and _pattern.matches(agents, name)
            ]
        answers = await asyncio.gather(
            *(
                self.call_all(class_name, function_name, args, name, selection)
                for name in names
            ),
            return_exceptions=True,
        )
        results = []
        for name, answer in zip(names, answers):
            if isinstance(answer, BaseException):
                # an agent that fails as a whole fails for each instance the
                # client knows of it, the answers of the others stand
                error = {"message": str(answer)}
                known = [
                    it
                    for it in self._instances_of(class_name, name)
                    if selection is None or _pattern.selects(selection, it)
                ]
                answer = [{"id": it, "err": error} for it in known] or [{"err": error}]
            results.extend({"agent": name, **entry} for entry in answer or [])
        return results

    async def _call_selected(self, agent, class_name, function_name, args, selection):
        """
        A selection towards an agent that does not select instances: one
        call per selected instance, answered as call_all answers, never all
        of them (ALL-6). A subscription is refused: its events, one per
        instance, would not name their instance.
        """
        if any(callable(arg) or self._is_emitter(arg) for arg in args):
            raise RuntimeError(
                f"Agent {agent} does not select instances for callbacks and events"
                " (its class info lists no __callMatching__): update it, or call"
                " without instances"
            )

        async def call(name):
            try:
                proxy = await self.get_instance(name, agent, class_name)
                return {"id": name, "val": await getattr(proxy, function_name)(*args)}
            except Exception as error:
                return {"id": name, "err": {"message": str(error)}}

        selected = [
            name
            for name in self._instances_of(class_name, agent)
            if _pattern.selects(selection, name)
        ]
        return list(await asyncio.gather(*(call(name) for name in selected)))

    async def get_registrations(
        self,
        class_name: str | None = None,
        instance: str | None = None,
        agent: str | None = None,
    ) -> list[RegistrationInfo]:
        """
        Lists what is registered on an instance, or on a class itself without
        one: function, arguments, who subscribed (their labels), how many
        events. Needs an agent of protocol 4.
        """
        return await self._call_protocol(
            class_name, instance, agent, "__registrations__", []
        )

    async def end_registration(
        self,
        class_name: str | None = None,
        function_name: str | None = None,
        args: Sequence[Any] | None = None,
        instance: str | None = None,
        agent: str | None = None,
        by: str | None = None,
    ) -> bool:
        """
        Ends a registration for all who subscribed to it: each of them is
        told that it ended and by whom. Returns whether there was such a
        registration. Needs an agent of protocol 4.
        """
        shape = "end_registration(class_name, function_name, args, instance, agent, by)"
        args = self._expect_args(shape, args)
        return await self._call_protocol(
            class_name, instance, agent, "__end__", [function_name, args, by]
        )

    async def _call_protocol(self, class_name, instance, agent, function_name, args):
        """Calls a function of the protocol that only agents of protocol 4 have"""
        self._check_connected()
        agent = agent or self.default_agent
        if instance and (agent == "*" or not class_name):
            agent, class_name = await self._find_instance(
                instance, None if agent == "*" else agent, class_name
            )
        if agent == "*":
            raise ValueError("Agent must be specified")
        await self._wait_until_class_is_online(agent, class_name)
        if self._version(agent) < 4:
            raise RuntimeError(f'Agent "{agent}" does not speak protocol 4')
        payload = self._payload(instance or class_name, function_name, args)
        topic = f"{self.domain}/{agent}/{class_name}/{instance or '__static__'}/{function_name}"
        return await self._ask(agent, topic, payload)

    async def unregister_agent(self, agent: str) -> bool:
        """
        Clears what the broker retains of an agent that is offline, and
        returns whether there was something to clear. Every connected client
        forgets the agent with its classes and instances then ('agentGone'),
        this one at once.
        """
        if self.observes:
            raise PermissionError(
                f'Unregistering agent "{agent}" removes what the broker retains:'
                " this client only observes"
            )
        info = self._agents.get(agent)
        if not info or info.get("status") != "offline":
            return False
        topics = [f"{self.domain}/{agent}/__agentInfo__"]
        for class_name in info["classes"]:
            topics.append(f"{self.domain}/{agent}/{class_name}/__classInfo__")
            topics.append(f"{self.domain}/{agent}/{class_name}/__classInfoConcise__")
        for topic in topics:
            await self._client.publish(topic, payload="", qos=self.qos, retain=True)
        # gone for this client at once, as for every other one the cleared
        # infos reach
        self._forget_agent(agent)
        return True

    # --- What agents announce ---

    def get_system_information(self) -> SystemInformation:
        """All the client has heard: agent -> {status, hostname, version, v, classes}"""
        return dict(self._agents)

    def get_available_agents(self, must_be_online: bool = True) -> list[str]:
        """The agents the client has heard of: those that are online, or all"""
        return [
            agent
            for agent, data in self._agents.items()
            if not must_be_online or data.get("status") == "online"
        ]

    def get_available_classes(
        self, agent: str | None = None, must_be_online: bool = True
    ) -> list[str]:
        """The classes an agent offers; none while it is offline, unless asked so"""
        return list(self._classes(agent, must_be_online))

    def get_available_instances(
        self, class_name: str, agent: str | None = None, must_be_online: bool = True
    ) -> list[str]:
        """The shared instances of a class, as its agent announced them"""
        return self._instances_of(class_name, agent, must_be_online)

    def get_available_member_functions(
        self, class_name: str, agent: str | None = None, must_be_online: bool = True
    ) -> list[str]:
        """The functions the instances of a class have, by name"""
        info = self._classes(agent, must_be_online).get(class_name, {})
        return self._plain(info.get("memberFunctions"), is_unique=False)

    def get_available_static_functions(
        self, class_name: str, agent: str | None = None, must_be_online: bool = True
    ) -> list[str]:
        """The functions a class itself has, by name, those of the protocol included"""
        info = self._classes(agent, must_be_online).get(class_name, {})
        return self._plain(info.get("staticFunctions"), is_unique=False)

    def _classes(self, agent, must_be_online):
        agent = agent or self.default_agent
        if agent == "*":
            raise ValueError("Agent must be specified")
        info = self._agents.get(agent)
        if not info or (must_be_online and info.get("status") != "online"):
            return {}
        return info["classes"]

    def _instances_of(self, class_name, agent, must_be_online=True):
        info = self._classes(agent, must_be_online).get(class_name, {})
        return list(info.get("instances") or [])

    @staticmethod
    def _plain(functions, is_unique=True):
        """
        Function names without the signatures an agent may list them with
        (16.2): each once, or once per overload it lists
        """
        names = []
        for function in functions or []:
            position = function.find("-")
            name = function[:position] if position > 0 else function
            if not is_unique or name not in names:
                names.append(name)
        return names

    def _class_info(self, agent, class_name):
        return self._agents.get(agent, {"classes": {}})["classes"].get(class_name, {})

    def _version(self, agent):
        version = self._agents.get(agent, {}).get("v")
        is_number = isinstance(version, (int, float)) and not isinstance(version, bool)
        return version if is_number else 0

    def _has_class_online(self, agent, class_name):
        info = self._agents.get(agent)
        return (
            bool(info)
            and info.get("status") == "online"
            and class_name in info["classes"]
        )

    async def _wait_until_class_is_online(self, agent, class_name):
        """
        The class is online and the inbox of this connection stands: a
        request sent now can be answered. The agent info and the class info
        travel on topics of their own and come in either order, the inbox
        may stand before or after them: each of them can complete the
        picture.
        """
        if self._inbox_ready and self._has_class_online(agent, class_name):
            return
        arrived = asyncio.Event()

        def check(*_):
            if self._inbox_ready and self._has_class_online(agent, class_name):
                arrived.set()

        self.on("class", check)
        self.on("agent", check)
        self._inbox_waiters.add(check)
        try:
            await asyncio.wait_for(arrived.wait(), self.timeout)
        except asyncio.TimeoutError:
            raise TimeoutError(
                f'Connection to class "{class_name}" on agent "{agent}" and domain'
                f' "{self.domain}" timed out (> {self.timeout} s)'
                + _because(self._why_no_class(agent, class_name))
            ) from None
        finally:
            self.remove_listener("class", check)
            self.remove_listener("agent", check)
            self._inbox_waiters.discard(check)

    async def _wait_until_inbox(self, context, function_name, agent):
        """
        Waits until the inbox of this connection stands, the topic its
        answers arrive on: a request published before finds nobody
        subscribed for its answer. Fails as such a call would, after
        [timeout], and at once when there is no connection at all.
        """
        if not self._runner or self._runner.done():
            raise ConnectionError("Client is not connected")
        if self._inbox_ready:
            return
        try:
            await asyncio.wait_for(self._inbox_stands.wait(), self.timeout)
        except asyncio.TimeoutError:
            raise TimeoutError(
                f'Function call "{context}::{function_name}()" on agent "{agent}"'
                f" timed out (> {self.timeout} s)"
            ) from None

    def _find_own_isolated(self, instance, agent, class_name):
        hits = [
            own
            for own in self._own_isolated.values()
            if own[2] == instance
            and (not agent or agent == "*" or own[0] == agent)
            and (not class_name or own[1] == class_name)
        ]
        return hits[0][:2] if len(hits) == 1 else None

    def _find_announced(self, instance, agent, class_name):
        """Who lists an instance and is not offline: (agent, class), or None"""
        names = list(self._agents)
        if not agent and self.default_agent != "*" and self.default_agent in names:
            # the instances of the client's own agent are found first
            names.remove(self.default_agent)
            names.insert(0, self.default_agent)
        for name in names:
            if agent and name != agent:
                continue
            info = self._agents[name]
            if info.get("status") == "offline":
                continue
            for klass, data in info["classes"].items():
                if class_name and klass != class_name:
                    continue
                if instance in (data.get("instances") or []):
                    return name, klass
        return None

    async def _find_instance(
        self, instance, agent=None, class_name=None, no_wait=False
    ):
        found = self._find_own_isolated(
            instance, agent, class_name
        ) or self._find_announced(instance, agent, class_name)
        if found:
            return found
        if no_wait:
            raise LookupError(f"Could not find instance: {instance}")
        # A class info can bring the instance about, and so can an agent
        # info: an agent that comes back lists what it listed before
        arrived = asyncio.Event()

        def check(*_):
            if self._find_announced(instance, agent, class_name):
                arrived.set()

        self.on("class", check)
        self.on("agent", check)
        try:
            await asyncio.wait_for(arrived.wait(), self.timeout)
        except asyncio.TimeoutError:
            raise LookupError(
                f"Could not find instance: {instance} (> {self.timeout} s)"
                + _because(self._why_no_instance(instance, agent, class_name))
            ) from None
        finally:
            self.remove_listener("class", check)
            self.remove_listener("agent", check)
        found = self._find_announced(instance, agent, class_name)
        if not found:
            raise LookupError(f"Could not find instance: {instance}")
        return found

    # --- Why something did not happen, as far as the agents' announcements tell ---

    def _why_no_agent(self, agent):
        """Why an agent cannot answer, or nothing"""
        if agent == "*":
            return (
                'no agent was named - pass "agent" with the call, or a default'
                " agent to the client"
            )
        info = self._agents.get(agent)
        if not info or not info.get("status"):
            online = [
                name
                for name, it in self._agents.items()
                if it.get("status") == "online"
            ]
            return (
                f'no agent "{agent}" is known in domain "{self.domain}"'
                f" (online: {_listed(online)})"
            )
        return "" if info["status"] == "online" else f'agent "{agent}" is offline'

    def _why_no_class(self, agent, class_name):
        """Why a class did not come online"""
        no_agent = self._why_no_agent(agent)
        if no_agent:
            return no_agent
        classes = self._agents[agent]["classes"]
        if class_name in classes:
            return ""
        return (
            f'agent "{agent}" is online and offers no class "{class_name}"'
            f" (it offers: {_listed(classes)})"
        )

    def _why_unanswered(self, agent, topic):
        """
        Why a request got no answer: an agent subscribes the static functions
        its class info lists and the instances that exist, so a request for
        anything else reaches nobody. Judged is the topic the request went
        to, <domain>/<agent>/<class>/<instance or __static__>/<function>, not
        what it carries: a call_all goes to the __callAll__ of the class and
        only names a member function.
        """
        no_agent = self._why_no_agent(agent)
        if no_agent:
            return no_agent
        tokens = topic.split("/") if isinstance(topic, str) else []
        if len(tokens) != 5:
            # nothing to judge by: no reason is better than a wrong one
            return ""
        class_name, context, function = tokens[2:]
        info = self._agents[agent]["classes"].get(class_name)
        if context == "__static__":
            if info is None:
                return self._why_no_class(agent, class_name)
            statics = self._plain(info.get("staticFunctions"))
            if function in statics:
                return ""
            # The protocol's own functions of a class are served as its
            # class info lists them: a class offered in part may list none
            # (16.5). Those of no class are served for every class.
            if function.startswith("__"):
                if function not in _CLASS_PROTOCOL:
                    return ""
                return (
                    f'class "{class_name}" of agent "{agent}" does not offer'
                    f" {function}: its class info does not list it"
                )
            if function in self._plain(info.get("memberFunctions")):
                return (
                    f'"{function}" is a member function of class "{class_name}"'
                    " - call it on an instance"
                )
            offered = [name for name in statics if not name.startswith("__")]
            return (
                f'class "{class_name}" of agent "{agent}" lists no static function'
                f' "{function}" (it lists: {_listed(offered)})'
            )
        is_listed = info is not None and context in (info.get("instances") or [])
        is_own = f"{agent}/{class_name}/{context}" in self._own_isolated
        if is_listed or is_own:
            return ""
        return (
            f'agent "{agent}" lists no instance "{context}" - it was deleted,'
            " or never existed"
        )

    def _why_no_instance(self, instance, agent=None, class_name=None):
        """Why an instance was not found: an agent that lists it and is offline"""
        for name, info in self._agents.items():
            if agent and agent != "*" and agent != name:
                continue
            if info.get("status") == "online":
                continue
            for klass, data in info["classes"].items():
                if class_name and class_name != klass:
                    continue
                if instance in (data.get("instances") or []):
                    return f'agent "{name}" lists it and is offline'
        return ""

    # --- Requests ---

    def _next_id(self):
        number = self._invoke_id
        self._invoke_id += 1
        return number

    def _payload(self, context, function_name, args):
        """A request as protocol 4 has it (section 6.1)"""
        return {
            "c": context,
            "f": function_name,
            "a": args,
            "i": f"{self._instance}-{self._next_id()}",
            "s": self._connection_id,
            "v": VRPC_PROTOCOL_VERSION,
            # the client answers probes (CL-12)
            "p": self.vrpc_client_id,
        }

    async def _publish(self, topic, payload):
        """Sends a request. One that cannot be sent is told, not raised."""
        if self.observes:
            self._assert_observes_topic(topic)
        try:
            await self._client.publish(topic, _json.dumps(payload), qos=self.qos)
        except (aiomqtt.MqttError, AttributeError) as error:
            logger.warning(f"Could not publish MQTT message because: {error}")

    async def _ask(self, agent, topic, payload, call=None):
        """Sends a request and returns its result, or raises what became of it"""
        context, function_name, call_id = payload["c"], payload["f"], payload["i"]
        if call is None:
            call = f'Function call "{context}::{function_name}()" on agent "{agent}"'
        first = asyncio.get_running_loop().create_future()
        self._pending_calls[call_id] = _Waiting(
            first, agent, call, context, function_name, payload["a"]
        )
        try:
            await self._publish(topic, payload)
            answer = await asyncio.wait_for(first, self.timeout)
        except asyncio.TimeoutError:
            raise TimeoutError(
                f"{call} timed out (> {self.timeout} s)"
                + _because(self._why_unanswered(agent, topic))
            ) from None
        finally:
            self._pending_calls.pop(call_id, None)
        # A promise has no time limit: it fails when its second answer can
        # no longer arrive (CALL-7)
        result = await answer if asyncio.isfuture(answer) else answer
        # an agent that answers a declaring call without an error took it,
        # and one of protocol 4 holds every subscription the call carried
        self._confirm_subscriptions(payload["a"], held=self._version(agent) >= 4)
        return result

    async def _call_proxy(self, proxy, function_name, args):
        agent, class_name, instance = proxy._agent, proxy._class_name, proxy._instance
        self._assert_observes_call(agent, class_name, function_name)
        wrapped = await self._wrap_arguments(
            agent, class_name, instance, proxy.vrpc_proxy_id, function_name, args
        )
        if wrapped is None:
            # what the call asked for was done here
            return True

        async def send():
            await self._wait_until_inbox(instance, function_name, agent)
            payload = self._payload(instance, function_name, wrapped)
            topic = f"{self.domain}/{agent}/{class_name}/{instance}/{function_name}"
            self._declare(payload, topic)
            return await self._ask(agent, topic, payload)

        return await self._declaring(wrapped, send)

    async def _vrpc_on(self, proxy, function_name, args):
        agent, class_name, instance = proxy._agent, proxy._class_name, proxy._instance
        if function_name not in proxy._functions:
            raise ValueError("Bad magic")
        self._assert_observes_call(agent, class_name, function_name)
        # (the function that is meant comes first)
        wrapped = await self._wrap_arguments(
            agent,
            class_name,
            instance,
            proxy.vrpc_proxy_id,
            _VRPC_ON,
            [function_name, *args],
        )
        if wrapped is None:
            return None

        async def send():
            await self._wait_until_inbox(instance, function_name, agent)
            payload = self._payload(instance, function_name, wrapped[1:])
            topic = f"{self.domain}/{agent}/{class_name}/{instance}/{function_name}"
            self._declare(payload, topic)
            return await self._ask(agent, topic, payload)

        return await self._declaring(wrapped, send)

    async def _vrpc_off(self, proxy, function_name):
        ids = [
            subscription.id
            for subscription in self._subscriptions.values()
            if subscription.agent == proxy._agent
            and subscription.class_name == proxy._class_name
            and subscription.instance == proxy._instance
            and subscription.function_name == function_name
        ]
        if not ids:
            return False
        return await self.unsubscribe(ids)

    async def _remove_all_listeners(self, proxy, function_name, event):
        agent, class_name, instance = proxy._agent, proxy._class_name, proxy._instance
        if not event:
            raise ValueError("VRPC does not support removing all listeners")
        if self.observes:
            self._assert_observes(agent, class_name, function_name)
        # What this client subscribed of that event on this instance ends.
        # An agent of protocol 4 withdraws exactly that and never touches
        # the other listeners of the emitter.
        for subscription in list(self._subscriptions.values()):
            if (
                subscription.agent == agent
                and subscription.class_name == class_name
                and subscription.instance == instance
                and subscription.event == event
            ):
                self._drop_subscription(subscription)
        await self._wait_until_inbox(instance, function_name, agent)
        payload = self._payload(instance, function_name, [event])
        topic = f"{self.domain}/{agent}/{class_name}/{instance}/{function_name}"
        return await self._ask(agent, topic, payload)

    # --- A client that only observes ---

    def _assert_observes(self, agent, class_name, function_name):
        if not _is_free_of_side_effects(
            self._class_info(agent, class_name), function_name
        ):
            raise PermissionError(
                f'{class_name}.{function_name} on agent "{agent}" is not declared'
                " free of side effects: this client only observes"
            )

    def _assert_observes_call(self, agent, class_name, function_name):
        """
        Judges a call before its arguments make anything here: a
        subscription, a callback waiting for its answer. A remover may
        withdraw here alone and is judged when it is sent.
        """
        if not self.observes or _REMOVER.match(function_name):
            return
        self._assert_observes(agent, class_name, function_name)

    def _assert_observes_topic(self, topic):
        """Every request a client that only observes sends is judged by its topic"""
        tokens = topic.split("/")
        if len(tokens) != 5 or tokens[0] != self.domain:
            return
        self._assert_observes(tokens[1], tokens[2], tokens[4])

    # --- Subscriptions ---

    def _is_event_function(self, agent, class_name, function_name):
        """
        Whether a function takes handlers it calls again and again: one the
        class declares to return a registration, every on_<name> or
        on<Name>, and what begins with notify, monitor or signal (CL-8)
        """
        meta = self._class_info(agent, class_name).get("meta") or {}
        entry = meta.get(function_name)
        returned = entry.get("ret") if isinstance(entry, dict) else None
        declared = returned.get("type") if isinstance(returned, dict) else None
        if isinstance(declared, str) and _DECLARED_REGISTRATION.match(declared.strip()):
            return True
        if re.match(r"on(_|[A-Z])", function_name):
            return True
        return bool(re.match(r"(notify|monitor|signal)", function_name))

    @staticmethod
    def _is_emitter(value):
        """Whether a value is an {emitter, event} contract: events are emitted there"""
        return (
            isinstance(value, dict)
            and "emitter" in value
            and "event" in value
            and callable(getattr(value["emitter"], "emit", None))
        )

    def _emitter_callback(self, contract, read_only=False):
        """The one callback standing for an {emitter, event} contract"""
        emitter, event = contract["emitter"], contract["event"]
        events = self._emitter_listeners.get(emitter)
        if events and event in events:
            return events[event]
        if read_only:
            return None

        def callback(*args):
            emitter.emit(event, *args)

        self._emitter_listeners.setdefault(emitter, {})[event] = callback
        return callback

    async def _wrap_arguments(
        self,
        agent,
        class_name,
        instance,
        proxy_id,
        function_name,
        args,
        is_call_all=False,
        selection=None,
    ):
        """
        Puts an id in place of every function among the arguments of a
        call: that of a subscription where the function is a handler, that
        of a callback where it is called once. A remover with a function
        that subscribed withdraws what it subscribed.

        Returns the arguments as they travel, or None when the call was
        dealt with here.
        """
        wrapped = []
        is_event_function = self._is_event_function(agent, class_name, function_name)
        is_continuous_remover = bool(_REMOVER.match(function_name))
        is_named = bool(args) and isinstance(args[0], str)
        is_emitter_remover = function_name in _EMITTER_REMOVERS and is_named
        is_vrpc_on = function_name == _VRPC_ON
        for position, arg in enumerate(args):
            is_contract = self._is_emitter(arg)
            if not callable(arg) and not is_contract:
                wrapped.append(arg)
                continue
            removes = not is_event_function and (
                (is_emitter_remover and position == 1) or is_continuous_remover
            )
            callback = arg
            if is_contract:
                callback = self._emitter_callback(arg, read_only=removes)
            is_handler = (
                is_contract
                or is_vrpc_on
                or (function_name in _ADDERS and position == 1 and is_named)
                or is_event_function
            )
            if not removes and is_handler:
                wrapped.append(
                    self._on_remote_event(
                        agent,
                        class_name,
                        instance,
                        event=args[0] if is_named else function_name,
                        callback=callback,
                        # vrpc_on names the event function first
                        function_name=args[0] if is_vrpc_on else function_name,
                        args=args[1:] if is_vrpc_on else args,
                        position=position - 1 if is_vrpc_on else position,
                        is_call_all=is_call_all,
                        selection=selection,
                    )
                )
                continue
            if removes:
                subscriptions = []
                if callback:
                    subscriptions = self._off_remote_event(
                        agent,
                        class_name,
                        instance,
                        is_call_all,
                        selection,
                        function_name,
                        args,
                        position,
                        callback,
                    )
                if subscriptions:
                    if self._version(agent) >= 4:
                        # protocol 4 withdraws by id and never calls the
                        # remover of the class: dealt with here
                        await self._withdraw_at(
                            agent,
                            [(subscription, None) for subscription in subscriptions],
                        )
                        return None
                    # an agent before protocol 4 knows only the call of the
                    # remover, which carries the id
                    wrapped.append(subscriptions[0].id)
                    continue
                if function_name in _EMITTER_REMOVERS:
                    # Nothing of ours to remove: the subscription is gone
                    # already, or there never was one. An agent's emitter
                    # would fail on a listener that is none.
                    return None
                # no subscription of this callback: a contract stays empty,
                # a function is a plain callback after all (remove_item(id,
                # done))
                if is_contract:
                    wrapped.append(None)
                    continue
            # a callback that is called once (CALL-5)
            remote_id = proxy_id or f"{agent}-{class_name}"
            name = "vrpcOn" if is_vrpc_on else function_name
            callback_id = f"__f__{remote_id}-{name}-{position}-{self._next_id()}"
            self._pending_callbacks[callback_id] = (
                callback,
                {
                    "agent": agent,
                    "className": class_name,
                    "instance": instance,
                    "functionName": function_name,
                },
            )
            wrapped.append(callback_id)
        # the call is on its way with the subscriptions it declares, from
        # here (in one go with their making above) until _declaring has seen
        # it out
        for subscription in self._subscriptions_among(wrapped):
            subscription.asked += 1
        return wrapped

    @staticmethod
    def _subscription_key(function_name, args, position):
        """A call of an event function, but the handler it is about"""
        function = (
            "on" if function_name in ("addListener", "add_listener") else function_name
        )
        marked = []
        for at, arg in enumerate(args):
            if at == position:
                marked.append("\u0000vrpc-self")
            elif callable(arg) or VrpcClient._is_emitter(arg):
                marked.append("\u0000vrpc-callback")
            else:
                marked.append(arg)
        return f"{function}\u0000{canonical(marked)}"

    @staticmethod
    def _twin_of(function_name):
        """
        The event function a remover undoes: off and remove_listener -> on,
        off_value -> on_value, unmonitor_x -> monitor_x
        """
        if function_name in _EMITTER_REMOVERS:
            return "on"
        return re.sub(
            r"^(off|un)(?=[A-Za-z_])",
            lambda found: "on" if found.group(1) == "off" else "",
            function_name,
        )

    @staticmethod
    def _identity(agent, class_name, instance, is_call_all, selection, key):
        """What a subscription is, but its callback"""
        target = [agent, class_name, instance or None, bool(is_call_all), key]
        return json.dumps(target if selection is None else [*target, selection])

    def _subscription_topic(self, callback, identity, read_only=False):
        """The topic of what a callback subscribed, the same for the same call"""
        topics = self._subscription_topics.get(_ref(callback))
        if topics is None:
            if read_only:
                return None
            topics = self._subscription_topics.setdefault(_ref(callback), {})
        topic = topics.get(identity)
        if not topic and not read_only:
            # one level below the connection id, where the client listens
            topic = f"{self._connection_id}/s{_base36(self._subscription_count)}"
            self._subscription_count += 1
            topics[identity] = topic
        return topic

    def _on_remote_event(
        self,
        agent,
        class_name,
        instance,
        event,
        callback,
        function_name,
        args,
        position,
        is_call_all=False,
        selection=None,
    ):
        """Takes note of a subscription and returns its id (EV-2)"""
        identity = self._identity(
            agent,
            class_name,
            instance,
            is_call_all,
            selection,
            self._subscription_key(function_name, args, position),
        )
        topic = self._subscription_topic(callback, identity)
        subscription_id = f"__e__{topic}"
        if topic not in self._subscriptions:
            self._subscriptions[topic] = _Subscription(
                subscription_id,
                identity,
                agent,
                class_name,
                instance,
                event,
                function_name,
                is_call_all,
                selection,
                callback,
            )
        return subscription_id

    def _off_remote_event(
        self,
        agent,
        class_name,
        instance,
        is_call_all,
        selection,
        function_name,
        args,
        position,
        callback,
    ):
        """
        Ends here what a callback subscribed on the event function a
        remover undoes: with the remover's own arguments, else all of it on
        that function, else all of it on the target. Returns what ended.
        """
        twin = self._twin_of(function_name)
        exact = self._subscription_topic(
            callback,
            self._identity(
                agent,
                class_name,
                instance,
                is_call_all,
                selection,
                self._subscription_key(twin, args, position),
            ),
            read_only=True,
        )
        found = [self._subscriptions[exact]] if exact in self._subscriptions else []
        if not found:
            of_callback = [
                subscription
                for subscription in self._subscriptions.values()
                if _ref(subscription.callback) == _ref(callback)
                and subscription.agent == agent
                and subscription.class_name == class_name
                and subscription.instance == instance
                and subscription.is_call_all == bool(is_call_all)
                and subscription.selection == selection
            ]
            of_twin = [
                subscription
                for subscription in of_callback
                if self._subscription_key(subscription.function_name, [], -1).split(
                    "\u0000"
                )[0]
                == twin
            ]
            found = of_twin or of_callback
        for subscription in found:
            self._drop_subscription(subscription)
        return found

    def _drop_subscription(self, subscription, forget=True):
        """
        Ends a subscription here: no event reaches its callback any more

        :param forget: the same call gets another id from now on
        """
        if self._subscriptions.get(subscription.topic) is subscription:
            del self._subscriptions[subscription.topic]
        if forget:
            topics = self._subscription_topics.get(_ref(subscription.callback))
            if topics and topics.get(subscription.identity) == subscription.topic:
                del topics[subscription.identity]
                if not topics:
                    del self._subscription_topics[_ref(subscription.callback)]

    def _declare(self, payload, topic):
        """
        Takes note of the request that declares subscriptions, to send it
        again when they have to be declared again, and adds their labels.
        Called as the request leaves: a subscription with a declaration may
        be held by its agent.
        """
        labels = {}
        declared = []
        for arg in payload["a"]:
            if not _is_event_id(arg):
                continue
            subscription = self._subscriptions.get(arg[5:])
            if not subscription:
                continue
            subscription.declaration = {
                "topic": topic,
                "c": payload["c"],
                "f": payload["f"],
                "a": payload["a"],
            }
            declared.append(subscription)
            # a declaration names what is wanted now: earlier withdrawals at
            # single instances are over
            subscription.withdrawn.clear()
            if _ref(subscription.callback) in self._labels:
                labels[arg] = self._labels[_ref(subscription.callback)]
        if labels:
            payload["l"] = labels
            for subscription in declared:
                subscription.declaration["l"] = labels

    def _subscriptions_among(self, args):
        """The subscriptions among the arguments of a call, each once"""
        found = []
        for arg in args if isinstance(args, list) else []:
            subscription = (
                self._subscriptions.get(arg[5:]) if _is_event_id(arg) else None
            )
            if subscription and subscription not in found:
                found.append(subscription)
        return found

    def _confirm_subscriptions(self, args, held):
        """
        A declaring call was answered without an error: its subscriptions
        were taken, and an agent of protocol 4 holds them
        """
        for subscription in self._subscriptions_among(args):
            subscription.answered = True
            if held:
                subscription.confirmed = True

    async def _declaring(self, wrapped, send):
        """
        Runs what is left of a call whose arguments (from _wrap_arguments)
        may declare subscriptions: [send] waits until the request can be
        answered, sends it and answers as the agent does.

        A subscription the call brought does not stay behind when the agent
        cannot hold it: an agent that answers a declaring call with an error
        keeps nothing of it (EV-7), and a request that never left reached
        nobody. Kept is what an earlier answer told the agent took, and what
        another call that is still on its way declares as well. A request
        that left and got no answer is another matter: the agent may hold
        what it declared, so that stays, unconfirmed, and is declared again
        (CL-6).
        """
        subscriptions = self._subscriptions_among(wrapped)
        refused = False
        try:
            return await send()
        except RemoteError:
            # the agent's own words, not a missing answer
            refused = True
            raise
        finally:
            for subscription in subscriptions:
                subscription.asked -= 1
                if subscription.answered or subscription.asked > 0:
                    continue
                if self._subscriptions.get(subscription.topic) is not subscription:
                    continue
                if refused or not subscription.declaration:
                    self._drop_subscription(subscription)

    def _subscription_info(self, subscription):
        """What a subscription is, for who listens to what happens to it"""
        info = {
            "agent": subscription.agent,
            "className": subscription.class_name,
            "instance": subscription.instance,
            "functionName": subscription.function_name,
            "event": subscription.event,
            "callAll": subscription.is_call_all,
        }
        if subscription.selection is not None:
            info["instances"] = subscription.selection
        return info

    def get_subscriptions(
        self, callback: Subscriber | None = None
    ) -> list[Subscription]:
        """
        Lists what the client subscribed: {id, agent, className, instance,
        functionName, event, callAll, confirmed, lost} per subscription, and
        `instances` where a subscription of all instances selects some.
        confirmed once an agent of protocol 4 answered that it holds it, lost
        while its agent is offline: it is declared again once that is back.

        :param callback: only what this function subscribed, or this
            {"emitter", "event"} contract
        """
        if callback is not None and self._is_emitter(callback):
            callback = self._emitter_callback(callback, read_only=True)
            if callback is None:
                return []
        return [
            cast(
                Subscription,
                {
                    "id": subscription.id,
                    **self._subscription_info(subscription),
                    "confirmed": subscription.confirmed,
                    "lost": subscription.lost,
                },
            )
            for subscription in self._subscriptions.values()
            if callback is None or _ref(subscription.callback) == _ref(callback)
        ]

    def set_subscriber_label(self, callback: Subscriber, label: Any) -> None:
        """
        Gives what a function subscribes a label, which agents list with
        their registrations: who listens, say. It is sent with every
        declaration (CL-7).

        :param callback: a function, or an {"emitter", "event"} contract
        """
        if self._is_emitter(callback):
            callback = self._emitter_callback(callback)
        self._labels[_ref(callback)] = label

    async def unsubscribe(
        self, target: str | list[str] | Subscriber, instance: str | None = None
    ) -> bool:
        """
        Withdraws subscriptions: their events end at once, and every agent
        that holds them is told by id, however they were declared. Returns
        whether there was anything to withdraw.

        :param target: a subscription id (with or without its `__e__`), a
            list of them, a function (all it subscribed), or an {"emitter",
            "event"} contract (all of it)
        :param instance: withdraws what is held on this instance only: a
            subscription declared there ends, one of all instances of a
            class stops there alone and goes on at the others
        """
        held = list(self._subscriptions.values())
        if isinstance(target, (str, list)):
            ids = target if isinstance(target, list) else [target]
            found = [
                self._subscriptions.get(i[5:] if _is_event_id(i) else i)
                for i in ids
                if isinstance(i, str)
            ]
            subscriptions = [subscription for subscription in found if subscription]
        elif callable(target):
            subscriptions = [s for s in held if _ref(s.callback) == _ref(target)]
        elif self._is_emitter(target):
            callback = self._emitter_callback(target, read_only=True)
            subscriptions = [s for s in held if callback and s.callback is callback]
        else:
            raise TypeError(
                "unsubscribe expects a subscription id, a callback or an"
                " {emitter, event} contract"
            )
        # At one instance: a subscription of all instances stops there, one
        # declared on that instance ends, any other is not held there
        at_instance = []
        if instance is not None:
            at_instance = [s for s in subscriptions if s.is_call_all]
            subscriptions = [
                s for s in subscriptions if not s.is_call_all and s.instance == instance
            ]
        if not subscriptions and not at_instance:
            return False
        # no event reaches the consumer from here on
        by_agent: defaultdict[str, list[Any]] = defaultdict(list)
        for subscription in subscriptions:
            self._drop_subscription(subscription)
            by_agent[subscription.agent].append((subscription, None))
        for subscription in at_instance:
            subscription.withdrawn.add(instance)
            by_agent[subscription.agent].append((subscription, instance))
        await asyncio.gather(
            *(self._withdraw_at(agent, entries) for agent, entries in by_agent.items()),
            return_exceptions=True,
        )
        return True

    async def _withdraw_at(self, agent, entries):
        """
        Tells an agent what was withdrawn: (subscription, instance) each.
        What it cannot be told now, while it or the client is offline, it
        is told once both are back (CL-11).
        """
        info = self._agents.get(agent)
        if not self._is_connected or not info or info.get("status") != "online":
            self._withdrawals.setdefault(agent, []).extend(entries)
            return
        if self._version(agent) >= 4:
            await self._send_unsubscribe(agent, entries)
            return
        # an agent before protocol 4 cannot withdraw at one instance: that
        # stays here (VER-2)
        await asyncio.gather(
            *(
                self._send_legacy_removal(subscription)
                for subscription, context in entries
                if context is None
            ),
            return_exceptions=True,
        )

    def _flush_withdrawals(self, agent):
        """Sends the withdrawals an agent missed, once it and this client are online"""
        info = self._agents.get(agent)
        if agent not in self._withdrawals or not self._is_connected:
            return
        if not info or info.get("status") != "online":
            return
        self._spawn(self._withdraw_at(agent, self._withdrawals.pop(agent)))

    async def _send_unsubscribe(self, agent, entries):
        """Withdraws by id at an agent of protocol 4, wherever it holds them (EV-14)"""
        class_name = entries[0][0].class_name
        ids = [
            subscription.id
            if context is None
            else {"id": subscription.id, "context": context}
            for subscription, context in entries
        ]
        payload = self._payload(class_name, "__unsubscribe__", ids)
        topic = f"{self.domain}/{agent}/{class_name}/__static__/__unsubscribe__"
        try:
            await self._ask(agent, topic, payload)
        except Exception as error:
            logger.debug(f"Withdrawing subscriptions failed: {error}")

    async def _send_legacy_removal(self, subscription):
        """An agent before protocol 4: removeListener, or the off twin of the class"""
        if subscription.is_call_all or not subscription.instance:
            return
        if subscription.function_name in _ADDERS:
            function_name = "removeListener"
            args = [subscription.event, subscription.id]
        else:
            function_name = re.sub(r"^on(?=[A-Z_])", "off", subscription.function_name)
            listed = self._plain(
                self._class_info(subscription.agent, subscription.class_name).get(
                    "memberFunctions"
                )
            )
            if (
                function_name == subscription.function_name
                or function_name not in listed
            ):
                return
            if not subscription.declaration:
                return
            args = subscription.declaration["a"]
        payload = self._payload(subscription.instance, function_name, args)
        topic = (
            f"{self.domain}/{subscription.agent}/{subscription.class_name}"
            f"/{subscription.instance}/{function_name}"
        )
        try:
            await self._ask(subscription.agent, topic, payload)
        except Exception as error:
            logger.debug(f"Removing a subscription failed: {error}")

    def _redeclare_to(self, agent):
        """
        Declares every subscription held towards an agent of protocol 4
        again: one that still holds them changes nothing (CL-6, CL-10)
        """
        if not self._inbox_ready or agent not in self._redeclare:
            return
        info = self._agents.get(agent)
        if not info or info.get("status") != "online":
            return
        self._redeclare.discard(agent)
        if self._version(agent) < 4:
            # an older agent would register every handler a second time
            return
        declarations = {}
        for subscription in self._subscriptions.values():
            if subscription.agent != agent or not subscription.declaration:
                continue
            declaration = subscription.declaration
            key = f"{declaration['topic']}\u0000{canonical(declaration['a'])}"
            declarations.setdefault(key, (declaration, []))[1].append(subscription)
        # all at once: one that never settles holds up no other
        for declaration, subscriptions in declarations.values():
            self._spawn(self._declare_again(agent, declaration, subscriptions))

    async def _declare_again(self, agent, declaration, subscriptions):
        payload = self._payload(declaration["c"], declaration["f"], declaration["a"])
        if declaration.get("l"):
            payload["l"] = declaration["l"]
        try:
            await self._ask(agent, declaration["topic"], payload)
        except Exception as error:
            for subscription in subscriptions:
                if self._subscriptions.get(subscription.topic) is not subscription:
                    continue
                self._drop_subscription(subscription, forget=False)
                info = self._subscription_info(subscription)
                self.emit("lost", subscription.id, str(error), info)
            return
        entries = []
        for subscription in subscriptions:
            if self._subscriptions.get(subscription.topic) is not subscription:
                continue
            if subscription.lost:
                # a lost subscription is back
                subscription.lost = False
                self.emit(
                    "healed", subscription.id, self._subscription_info(subscription)
                )
            # what was withdrawn at single instances stays withdrawn there
            entries.extend(
                (subscription, context) for context in subscription.withdrawn
            )
        if entries:
            await self._send_unsubscribe(agent, entries)

    def _lose_agent(self, agent, version):
        """An agent went offline: what it held is lost, and may heal (CL-9)"""
        is_number = isinstance(version, (int, float)) and not isinstance(version, bool)
        if not is_number or version < 4:
            # an agent before protocol 4 would register a handler twice
            # that is declared again (CL-10)
            self._redeclare.discard(agent)
            self._clear_subscriptions(lost_agent=agent)
            return
        self._redeclare.add(agent)
        for subscription in list(self._subscriptions.values()):
            if subscription.agent != agent or subscription.lost:
                continue
            subscription.lost = True
            subscription.confirmed = False
            info = self._subscription_info(subscription)
            self.emit("lost", subscription.id, "agentOffline", info)

    def _clear_subscriptions(
        self,
        lost_agent=None,
        lost_class=None,
        lost_instance=None,
        agent=None,
        class_name=None,
    ):
        """Ends the subscriptions of what is gone for good, and tells so"""
        reason = "instanceGone"
        if lost_agent is not None:
            reason = "agentOffline"
        elif lost_class is not None:
            reason = "classGone"
        for subscription in list(self._subscriptions.values()):
            if lost_agent is not None:
                is_obsolete = subscription.agent == lost_agent
            elif lost_class is not None:
                # whatever is left on a class that is no longer offered: what
                # was subscribed on the class itself, or on all its instances
                is_obsolete = (
                    subscription.agent == agent
                    and subscription.class_name == lost_class
                )
            else:
                # Instance names are unique per agent only: one of the same
                # name on another agent keeps its subscriptions
                is_obsolete = (
                    subscription.instance == lost_instance
                    and subscription.agent == agent
                    and subscription.class_name == class_name
                )
            if is_obsolete:
                self._drop_subscription(subscription, forget=False)
                info = self._subscription_info(subscription)
                self.emit("lost", subscription.id, reason, info)

    # --- Messages ---

    async def _handle_message(self, message: aiomqtt.Message):
        """Routes an incoming message to the appropriate handler."""
        topic = message.topic.value
        try:
            if not message.payload:
                self._handle_cleared(topic)
                return
            try:
                payload = json.loads(message.payload)
            except (ValueError, TypeError):
                logger.error(f'Could not parse MQTT message on topic "{topic}"')
                return
            # a payload that is no JSON object is nobody's message (TR-5)
            if isinstance(payload, dict):
                self._handle_payload(topic, payload, bool(message.retain))
        except Exception as e:
            logger.error(
                f"Failed to handle message on topic {topic}: {e}", exc_info=True
            )

    def _handle_cleared(self, topic):
        """
        A zero-length message takes back what its topic retained (TR-4): an
        agent info, or a class info (CL-13). On any other topic it says
        nothing.
        """
        tokens = topic.split("/")
        if tokens[0] != self.domain:
            return
        if len(tokens) == 3 and tokens[2] == "__agentInfo__":
            self._forget_agent(tokens[1])
        elif len(tokens) == 4 and tokens[3] in (
            "__classInfo__",
            "__classInfoConcise__",
        ):
            self._forget_class(tokens[1], tokens[2])

    def _handle_payload(self, topic, payload, is_retained):
        if topic == self._connection_id:
            self._handle_answer(payload)
        elif topic.startswith(f"{self._connection_id}/"):
            level = topic[len(self._connection_id) + 1 :]
            if level == _PROBE:
                self._handle_probe(payload)
            elif level != _CLIENT_INFO:
                self._handle_event(topic, payload)
        else:
            tokens = topic.split("/")
            if len(tokens) == 3 and tokens[2] == "__agentInfo__":
                self._handle_agent_info(tokens[1], payload, is_retained)
            elif len(tokens) == 4 and tokens[3] in (
                "__classInfo__",
                "__classInfoConcise__",
            ):
                self._handle_class_info(tokens[1], tokens[2], payload)

    def _handle_answer(self, payload):
        """An answer, the second answer of a promise, or a one-shot callback"""
        call_id = payload.get("i")
        # an id may be any JSON value, not each of them can be looked up
        if not isinstance(call_id, (str, int, float)):
            return
        waiting = self._pending_calls.pop(call_id, None) or self._promises.pop(
            call_id, None
        )
        if waiting:
            future = waiting.future
            if future.done():
                return
            error = payload.get("e")
            if error is not None:
                future.set_exception(
                    RemoteError(error, waiting.agent, waiting.context, waiting.function)
                )
                return
            result = payload.get("r")
            if isinstance(result, str) and result.startswith("__p__"):
                # pending until the message with that id (CALL-7)
                second = asyncio.get_running_loop().create_future()
                self._promises[result] = waiting._replace(future=second)
                future.set_result(second)
            else:
                future.set_result(result)
        elif call_id in self._pending_callbacks:
            callback, info = self._pending_callbacks.pop(call_id)
            if payload.get("e") is not None:
                # what the callback was called with could not be sent (CALL-10)
                self.emit("undelivered", call_id, payload["e"], info)
            else:
                self._call_back(callback, payload.get("a"))

    def _handle_event(self, topic, payload):
        """An event of a subscription, or a notice about it"""
        subscription = self._subscriptions.get(topic)
        if not subscription:
            return
        info = self._subscription_info(subscription)
        end = payload.get("end")
        if end:
            # Somebody decided that it ended: it stays ended until it is
            # declared anew (EV-17). A subscription of all instances lives
            # on at the others.
            end = end if isinstance(end, dict) else {}
            if not subscription.is_call_all:
                self._drop_subscription(subscription)
            info = {
                **info,
                "context": end.get("context"),
                "failed": bool(end.get("failed")),
            }
            self.emit("ended", subscription.id, end.get("reason"), end.get("by"), info)
            return
        if payload.get("e") is not None:
            # an event that could not be sent: the subscription stays (EV-22)
            self.emit("undelivered", subscription.id, payload["e"], info)
            return
        args = payload.get("a")
        if subscription.withdrawn and isinstance(args, list) and args:
            # an event of all instances names its instance first
            if args[0] in subscription.withdrawn:
                return
        self._call_back(subscription.callback, args)

    def _handle_probe(self, payload):
        """
        An agent that was away asks whether the connection is still there.
        Probes that arrive together are answered once (CL-12).
        """
        agent = payload.get("agent")
        if not isinstance(agent, str) or not agent or any(c in agent for c in "/+#"):
            return
        if self._probe_timer is None:
            self._probe_timer = asyncio.get_running_loop().call_later(
                0.1, self._show_presence
            )

    def _show_presence(self):
        self._probe_timer = None
        if self._is_connected:
            self._spawn(self._publish_presence())

    async def _publish_presence(self):
        with suppress(aiomqtt.MqttError, AttributeError):
            await self._client.publish(
                f"{self._connection_id}/{_CLIENT_INFO}",
                self._presence("online"),
                qos=self.qos,
            )

    def _handle_agent_info(self, agent, payload, is_retained):
        status, version = payload.get("status"), payload.get("v")
        self._agents[agent].update(
            status=status,
            hostname=payload.get("hostname"),
            version=payload.get("version"),
            # the agent's protocol version, none before 3
            v=version,
        )
        if status == "offline":
            # its will, or its goodbye: the promises it still owed are
            # lost, and what it held (CL-9)
            self._lose_answers("the agent went offline", agent, only_second=True)
            self._lose_agent(agent, version)
        else:
            if not is_retained:
                # An agent announces itself from a new connection only (what
                # is retained is old news a subscription brings): the
                # promises its former connection was to answer are gone
                self._lose_answers("the agent connected anew", agent, only_second=True)
            self._redeclare_to(agent)
            self._flush_withdrawals(agent)
        self.emit(
            "agent",
            {
                "domain": self.domain,
                "agent": agent,
                "status": status,
                "hostname": payload.get("hostname"),
                "version": payload.get("version"),
            },
        )

    def _handle_class_info(self, agent, class_name, payload):
        old_info = self._agents[agent]["classes"].get(class_name)
        new_instances = payload.get("instances") or []
        old_instances = (old_info.get("instances") or []) if old_info else []
        removed = [name for name in old_instances if name not in new_instances]
        added = [name for name in new_instances if name not in old_instances]
        self._agents[agent]["classes"][class_name] = payload
        where = {
            "domain": self.domain,
            "agent": agent,
            "className": payload.get("className"),
        }
        if removed:
            self.emit("instanceGone", removed, where)
            for name in removed:
                self._clear_subscriptions(
                    lost_instance=name, agent=agent, class_name=payload.get("className")
                )
        if added:
            self.emit("instanceNew", added, where)
        self.emit(
            "class",
            {
                **where,
                "instances": payload.get("instances"),
                "memberFunctions": payload.get("memberFunctions"),
                "staticFunctions": payload.get("staticFunctions"),
                "meta": payload.get("meta") or {},
            },
        )

    def _call_back(self, callback, args):
        """
        Calls a function of the client's user, whose errors are not the
        client's. One that is to be awaited runs next to the messages.
        """
        try:
            result = callback(*(args if isinstance(args, list) else []))
            if asyncio.iscoroutine(result):
                self._spawn(self._run_callback(result))
        except Exception as e:
            logger.error(f"A callback raised: {e}", exc_info=True)

    @staticmethod
    async def _run_callback(coroutine):
        try:
            await coroutine
        except Exception as e:
            logger.error(f"A callback raised: {e}", exc_info=True)

    def _create_mqtt_client_id(self) -> str:
        """vc3, what is unique to this client, and a hash of where it runs"""
        client_info = "".join(
            [
                platform.machine(),
                os.path.expanduser("~"),
                platform.node(),
                f"{uuid.getnode():012x}",
                sys.platform,
                platform.release(),
                platform.system(),
            ]
        )
        # 3 + 8 + 12 = 23, the longest client id every broker takes
        return f"vc3{self._instance}{create_hash(client_info, 12)}"
