# vrpc/client.py

import asyncio
import hashlib
import json
import logging
import os
import platform
import re
from collections import defaultdict
from contextlib import suppress

import aiomqtt
from nanoid import generate as nanoid
from pyee.asyncio import AsyncIOEventEmitter as EventEmitter

from . import _pattern
from ._mqtt import (
    KEEPALIVE,
    RECONNECT_PERIOD,
    Subscriptions,
    connection_options,
    is_refusal,
    next_delay,
    stop,
)
from .nosideeffects import nosideeffects as _is_free_of_side_effects
from .registrations import canonical, release_twin_of, twins_of

logger = logging.getLogger(__name__)

VRPC_PROTOCOL_VERSION = 4

_CLIENT_INFO = "__clientInfo__"
_PROBE = "__probe__"
_HANDLER = "\u0000vrpc-handler"

# The functions of an event emitter, as pyee names them and as Node.js does
_ADDERS = ("on", "add_listener", "addListener")
_REMOVERS = ("off", "remove_listener", "removeListener")
_REMOVE_ALL = ("remove_all_listeners", "removeAllListeners")

# What a class info says a function returns that takes handlers (CL-8)
_DECLARED_REGISTRATION = re.compile(
    r"^(?:(?:Promise|Awaitable|Coroutine)\s*[<\[].*?)?Registration\s*[>\]]?$"
)


class _VrpcProxy:
    """A proxy object that forwards method calls to a remote instance."""

    def __init__(self, client, agent, class_name, instance):
        self._client = client
        self._agent = agent
        self._class_name = class_name
        self._instance = instance
        self.vrpc_instance_id = instance

    def __getattr__(self, name):
        if name.startswith("__") and name.endswith("__"):
            # what Python itself looks for is not a function of the instance
            raise AttributeError(name)

        async def remote_method(*args):
            return await self._client._call(
                self._agent, self._class_name, self._instance, name, list(args)
            )

        return remote_method

    async def vrpc_on(self, function_name, *args):
        """
        Subscribes to a function that calls its handlers again and again,
        whatever its name: every function among the arguments is a handler
        """
        return await self._client._call(
            self._agent,
            self._class_name,
            self._instance,
            function_name,
            list(args),
            is_event_function=True,
        )

    def vrpc_off(self, callback):
        """
        Withdraws what a function subscribed on this instance. Its events end
        at once; await what is returned to know that the agent was told.
        """
        return asyncio.ensure_future(
            self._client._unsubscribe_from(callback, self._agent, self._instance)
        )


class _Declaration:
    """
    One call of an event function with handlers, as the client wants it kept:
    it is declared again after a loss. Each handler is one subscription.
    """

    def __init__(self, key, agent, class_name, instance, function, args):
        self.key = key
        self.agent = agent
        self.class_name = class_name
        # the instance, None for the class itself
        self.instance = instance
        self.function = function
        self.args = args
        self.subscriptions = []
        self.is_call_all = False
        self.selection = None
        self.is_confirmed = False
        # why it is lost, while it is
        self.lost = None
        # the instances a subscription of all instances was withdrawn or
        # ended at
        self.stopped = set()

    @property
    def event(self):
        is_named = self.function in _ADDERS and self.args
        return self.args[0] if is_named and isinstance(self.args[0], str) else None

    @property
    def plain_args(self):
        return [arg for arg in self.args if not callable(arg)]


class _Subscription:
    def __init__(self, subscription_id, declaration, callback):
        self.id = subscription_id
        self.declaration = declaration
        self.callback = callback


def _identity(callback):
    """What tells two functions apart: a bound method is a new object each time it is looked up"""
    try:
        hash(callback)
        return callback
    except TypeError:
        return id(callback)


class VrpcClient(EventEmitter):
    """
    Client for creating proxies and remotely calling functions.

    Events:
      connect: the client is connected, and the broker took its subscriptions
      offline: the broker could not be reached, or the connection is lost
      reconnect: the client tries its broker again
      error (exception): the broker refused the client, or subscriptions of it
      agent (info): an agent announced itself, or went offline
      class (info): an agent announced what a class offers
      instanceNew (names, where): shared instances that are new
      instanceGone (names, where): shared instances that are gone
      ended (id, reason, by, info): what a subscription listened to ended,
        by its source or by somebody's decision
      lost (id, reason, info): a subscription is lost: its agent went
        offline ('agentOffline'), its instance away ('instanceGone')
      healed (id, info): a subscription lost with its agent is back
      undelivered (id, error, info): an event or a callback could not be
        sent, its function is not called for it
      end: the client was ended
    """

    def __init__(
        self,
        domain: str,
        agent: str = "*",
        broker: str = "mqtts://broker.hivemq.com:8883",
        username: str = None,
        password: str = None,
        token: str = None,
        timeout: int = 12,
        identity: str = None,
        best_effort: bool = True,
        requires_schema: bool = False,
        mqtt_client_id: str = None,
        nosideeffects: bool = False,
    ):
        """
        :param timeout: how long to wait for an answer, in seconds
        :param identity: names who uses the client: all its connections tell
            agents the same client id
        :param requires_schema: gets the meta data of classes as well
        :param nosideeffects: the client only observes: it sends no request
            for a function the class info does not declare free of side
            effects. Implies requires_schema.
        """
        super().__init__()
        if not domain or any(c in domain for c in "+/#*"):
            raise ValueError(
                "Domain must be specified and cannot contain +, /, #, or *"
            )
        if any(c in agent for c in "+/#"):
            raise ValueError("Agent cannot contain +, /, or #")

        self.domain = domain
        self.default_agent = agent
        self.broker = broker
        self.username = username
        self.password = password
        self.token = token
        self.timeout = timeout
        self.identity = identity
        self.qos = 0 if best_effort else 1
        self.nosideeffects = nosideeffects
        self.requires_schema = requires_schema or nosideeffects
        self._connection = connection_options(broker)

        self._instance = nanoid(size=8)
        self.mqtt_client_id = mqtt_client_id or self._create_mqtt_client_id()
        if not self.mqtt_client_id or any(c in self.mqtt_client_id for c in "/+#"):
            raise ValueError("The MQTT client id must be one topic level")
        # Who uses the client, and this one connection of theirs: its own
        # MQTT client id, so that a broker can confine it to its own topics,
        # and a secret, so that nobody can speak for it (CL-1)
        self.vrpc_client_id = f"{domain}/{platform.node()}/{identity or self._instance}"
        self._connection_id = f"{domain}/{self.mqtt_client_id}/{nanoid(size=21)}"

        self._agents = defaultdict(lambda: {"classes": {}})
        # request id -> (future of the first answer, agent)
        self._pending_calls = {}
        # promise id -> (future of the second answer, agent)
        self._promises = {}
        # callback id -> (function, what was called)
        self._pending_callbacks = {}
        # what is subscribed: key -> declaration, subscription id -> subscription
        self._declarations = {}
        self._subscriptions = {}
        self._subscription_count = 0
        self._labels = {}
        # agent -> withdrawals it could not be told yet (CL-11)
        self._withdrawals = defaultdict(list)
        self._proxies = {}
        self._invoke_id = 0
        self._client = None
        # The task that keeps the connection, and those that send something
        self._runner = None
        self._tasks = set()
        self._connected = None
        self._is_connected = False
        self._is_leaving = False
        self._keep_trying = False
        self._failure = None
        self._probe_timer = None
        self._subscribed = Subscriptions(self.qos, self._report)

        self.on("error", lambda err: logger.debug(f"Client error: {err}"))

    def _report(self, error):
        logger.error(str(error))
        self.emit("error", error)

    # --- Connection ---

    def get_client_id(self):
        """
        The id of who uses the client: the same for every client constructed
        with the same domain, host and identity. Agents get it with the
        presence of a connection and can tell which connections belong
        together.
        """
        return self.vrpc_client_id

    def get_connection_id(self):
        """
        The id of this connection, <domain>/<mqttClientId>/<secret>: answers,
        callbacks and events arrive on topics under it. Whoever knows it can
        speak for the connection, so it is not for logs.
        """
        return self._connection_id

    async def connect(self, keep_trying: bool = False):
        """
        Connects to the broker and returns once requests can be sent. A
        connection that is lost later comes back by itself.

        :param keep_trying: tries a broker that is not there again and again
            instead of raising what kept the client from connecting
        """
        if not self._runner or self._runner.done():
            self._keep_trying = keep_trying
            self._is_leaving = False
            self._failure = None
            self._connected = asyncio.Event()
            self._runner = asyncio.ensure_future(self._run())
        connected = asyncio.ensure_future(self._connected.wait())
        try:
            await asyncio.wait(
                {connected, self._runner}, return_when=asyncio.FIRST_COMPLETED
            )
        finally:
            connected.cancel()
        if not self._connected.is_set():
            raise self._failure or RuntimeError("The client was ended")

    def update_credentials(self, username=None, password=None, token=None):
        """What the next attempt to connect logs in with, e.g. a renewed token"""
        self.username = username if username is not None else self.username
        self.password = password if password is not None else self.password
        self.token = token if token is not None else self.token

    async def reconnect_with_token(self, token):
        """Leaves the broker and comes back with another token"""
        self.token = token
        await self._stop()
        await self.connect()

    async def end(self):
        """Says goodbye to the agents it used and disconnects."""
        await self._stop()
        self._fail_pending(RuntimeError("The client was ended"))
        self.emit("end")

    async def _stop(self):
        if self._probe_timer:
            self._probe_timer.cancel()
            self._probe_timer = None
        runner = self._runner
        if runner and not runner.done():
            await stop(runner, lambda: self._is_leaving)
            if not runner.cancelled():
                # what ended it is nobody's to raise any more
                runner.exception()
        self._is_connected = False

    async def _run(self):
        """Keeps a connection to the broker, until cancelled"""
        delay = RECONNECT_PERIOD
        is_first = True
        while True:
            try:
                async with self._connect() as client:
                    self._client = client
                    try:
                        await self._handle_connect()
                        is_first = False
                        delay = RECONNECT_PERIOD
                        async for message in client.messages:
                            await self._handle_message(message)
                    except asyncio.CancelledError:
                        # A broker sends a will only for a connection that
                        # broke: a client that ends says so itself (CL-4)
                        self._is_leaving = True
                        await self._say_goodbye()
                        raise
            except aiomqtt.MqttError as error:
                if is_refusal(error):
                    self.emit("error", error)
                if is_first and not self._keep_trying:
                    # for connect() to raise
                    self._failure = error
                    return
                logger.warning(f"No connection to {self.broker}: {error}")
                delay = next_delay(delay, error)
                # a second answer can no longer arrive on this connection
                self._fail_pending(RuntimeError("The connection was lost"))
                self.emit("offline")
            finally:
                self._client = None
                self._is_connected = False
            await asyncio.sleep(delay)
            self.emit("reconnect")

    def _connect(self):
        username = self.username
        password = self.password
        if self.token:
            username = username or f"{self.domain}:client@{platform.node()}-py"
            password = self.token
        return aiomqtt.Client(
            **self._connection,
            username=username,
            password=password,
            identifier=self.mqtt_client_id,
            keepalive=KEEPALIVE,
            # only what agents announce is retained (TR-4)
            will=aiomqtt.Will(
                topic=f"{self._connection_id}/{_CLIENT_INFO}",
                payload=self._presence("offline"),
                qos=self.qos,
                retain=False,
            ),
        )

    def _presence(self, status):
        return json.dumps(
            {"status": status, "clientId": self.vrpc_client_id, "v": VRPC_PROTOCOL_VERSION}
        )

    async def _handle_connect(self):
        """
        Subscribes after every connect (TR-2). No request is sent before the
        broker took the subscriptions: its answer would be lost. Answers and
        callbacks arrive on the connection's own topic, events and notices
        one level below - never more, whoever the client is named after
        (CL-2).
        """
        agent_filter = self.default_agent if self.default_agent != "*" else "+"
        info_topic = "__classInfo__" if self.requires_schema else "__classInfoConcise__"
        topics = [
            f"{self.domain}/{agent_filter}/__agentInfo__",
            f"{self.domain}/{agent_filter}/+/{info_topic}",
            self._connection_id,
            f"{self._connection_id}/+",
        ]
        # an agent that saw the connection go has withdrawn what it held:
        # everything is declared again as agents show up (CL-6)
        for declaration in self._declarations.values():
            declaration.is_confirmed = False
        # what the broker refuses is told as an error, and tried again (TR-7)
        await self._subscribed.subscribe(self._client, topics)
        logger.info("Client connected successfully.")
        self._is_connected = True
        self._connected.set()
        self.emit("connect")

    async def _say_goodbye(self):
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

    def _fail_pending(self, error, agent=None):
        """Fails the calls that wait for an answer which can no longer arrive"""
        for pending in (self._pending_calls, self._promises):
            for key, (future, of) in list(pending.items()):
                if agent is not None and of != agent:
                    continue
                del pending[key]
                if not future.done():
                    future.set_exception(error)

    # --- Instances and calls ---

    async def create(
        self,
        class_name: str,
        instance: str = None,
        args: list = None,
        agent: str = None,
        is_isolated: bool = False,
        cache_proxy: bool = False,
    ):
        """
        Creates an instance and returns a proxy to it. One that exists is
        not created again: the proxy is one to what is there.

        :param is_isolated: the instance is the client's alone, and gone
            when the client is
        :param cache_proxy: get_instance() gives the same proxy again
        """
        instance = instance or nanoid(size=8)
        agent = agent or self.default_agent
        if agent == "*":
            raise ValueError("An explicit agent must be specified for creation.")

        function_name = "__createIsolated__" if is_isolated else "__createShared__"
        self._check_offered(agent, class_name, function_name)
        await self._call(agent, class_name, None, function_name, [instance, *(args or [])])

        proxy = _VrpcProxy(self, agent, class_name, instance)
        if cache_proxy:
            self._proxies[instance] = proxy
        return proxy

    async def get_instance(
        self,
        instance: str,
        agent: str = None,
        class_name: str = None,
        no_wait: bool = False,
    ):
        """
        Returns a proxy to a shared instance that exists.

        :param no_wait: fails at once when the client has not heard of it
        """
        if instance in self._proxies:
            return self._proxies[instance]
        agent, class_name = await self._find_instance_info(
            instance, agent, class_name, no_wait
        )
        return _VrpcProxy(self, agent, class_name, instance)

    async def delete(
        self,
        instance: str,
        agent: str = None,
        class_name: str = None,
        no_wait: bool = False,
    ):
        """Deletes an instance, and returns whether there was one."""
        if agent is None or class_name is None:
            agent, class_name = await self._find_instance_info(
                instance, agent, class_name, no_wait
            )
        self._check_offered(agent, class_name, "__delete__")
        self._proxies.pop(instance, None)
        deleted = await self._call(agent, class_name, None, "__delete__", [instance])
        if deleted:
            # what was subscribed there is lost with it (CL-9)
            self._lose(
                [d for d in self._declarations.values() if d.agent == agent and d.instance == instance],
                "instanceGone",
            )
        return deleted

    async def call_static(
        self, class_name: str, function_name: str, args: list = None, agent: str = None
    ):
        agent = agent or self.default_agent
        if agent == "*":
            raise ValueError("An explicit agent must be specified for static calls.")
        return await self._call(agent, class_name, None, function_name, args or [])

    async def call_all(
        self,
        class_name: str,
        function_name: str,
        args: list = None,
        agent=None,
        instances=None,
    ):
        """
        Calls a function on all shared instances of a class at once, and
        returns one entry per instance: {id, val} or {id, err}. A function
        among the arguments is called with the name of the instance first.

        :param agent: an agent, or several: a name pattern (`edge-*`, `*`
            by default) asks every online agent that offers the class, a
            list each agent listed. Every entry names its agent then.
        :param instances: the instances to call: a name pattern (`line-*`),
            or a list of names and patterns. All if not given.
        """
        args = args or []
        agent = agent or self.default_agent
        if instances is not None and not _pattern.is_selection(instances):
            raise ValueError(
                f"Invalid selection: {instances!r} (a pattern or a list of them)"
            )
        is_several = isinstance(agent, list) or "*" in agent
        if not is_several:
            return await self._call_all_of(agent, class_name, function_name, args, instances)

        agents = [
            name
            for name in self.get_available_agents()
            if (name in agent if isinstance(agent, list) else _pattern.matches(agent, name))
            and class_name in self._agents[name]["classes"]
        ]
        answers = await asyncio.gather(
            *(
                self._call_all_of(name, class_name, function_name, args, instances)
                for name in agents
            ),
            return_exceptions=True,
        )
        results = []
        for name, answer in zip(agents, answers):
            if isinstance(answer, BaseException):
                # an agent that fails as a whole fails for each instance the
                # client knows of it, the answers of the others stand
                error = {"message": str(answer) or type(answer).__name__}
                known = self.get_available_instances(class_name, name)
                if instances is not None:
                    known = [it for it in known if _pattern.selects(instances, it)]
                answer = [{"id": it, "err": error} for it in known] or [{"err": error}]
            results.extend({**entry, "agent": name} for entry in answer)
        return results

    async def _call_all_of(self, agent, class_name, function_name, args, instances):
        """Calls all instances of a class on one agent, or those a selection names"""
        statics = self._class_info(agent, class_name).get("staticFunctions", [])
        is_subscription = any(callable(arg) for arg in args) and self._is_event_function(
            agent, class_name, function_name
        )
        if instances is None:
            wrapper = ["__callAll__"]
        elif "__callMatching__" in statics:
            wrapper = ["__callMatching__", instances]
        elif is_subscription:
            # as single calls its events would not name their instance (ALL-3)
            raise ValueError(
                f"Agent '{agent}' cannot subscribe selected instances at once"
            )
        else:
            # an agent that does not select: each selected instance on its
            # own, never all of them (ALL-6)
            names = [
                name
                for name in self.get_available_instances(class_name, agent)
                if _pattern.selects(instances, name)
            ]
            answers = await asyncio.gather(
                *(self._call(agent, class_name, name, function_name, list(args)) for name in names),
                return_exceptions=True,
            )
            return [
                {"id": name, "err": {"message": str(answer) or type(answer).__name__}}
                if isinstance(answer, BaseException)
                else {"id": name, "val": answer}
                if answer is not None
                else {"id": name}
                for name, answer in zip(names, answers)
            ]
        entries = await self._call(
            agent, class_name, None, function_name, list(args), wrapper=wrapper
        )
        return [self._entry(entry) for entry in entries or []]

    @staticmethod
    def _entry(entry):
        """An entry as protocol 4 has it: the instance with its result, or with its error"""
        if not isinstance(entry, dict):
            return entry
        error = entry.get("err")
        if error is not None:
            error = error if isinstance(error, dict) else {"message": str(error)}
            return {"id": entry.get("id"), "err": error}
        return {key: value for key, value in entry.items() if key != "err" and value is not None}

    async def get_registrations(self, class_name: str, instance: str = None, agent: str = None):
        """
        Lists what is registered on an instance, or on a class itself without
        one: function, arguments, who subscribed (their labels), how many
        events. Needs an agent of protocol 4.
        """
        agent = agent or self.default_agent
        return await self._call(agent, class_name, instance, "__registrations__", [])

    async def end_registration(
        self,
        class_name: str,
        function_name: str,
        args: list = None,
        instance: str = None,
        agent: str = None,
        by: str = None,
    ):
        """
        Ends a registration for all who subscribed to it: each of them is
        told that it ended and by whom. Returns whether there was such a
        registration. Needs an agent of protocol 4.
        """
        agent = agent or self.default_agent
        return await self._call(
            agent, class_name, instance, "__end__", [function_name, args or [], by]
        )

    async def unregister_agent(self, agent: str):
        """
        Clears what the broker retains of an agent that is offline, and
        returns whether there was something to clear
        """
        info = self._agents.get(agent)
        if not info or info.get("status") != "offline":
            return False
        if self.nosideeffects:
            raise PermissionError("A client that only observes unregisters no agent")
        topics = [f"{self.domain}/{agent}/__agentInfo__"]
        for class_name in info["classes"]:
            topics.append(f"{self.domain}/{agent}/{class_name}/__classInfo__")
            topics.append(f"{self.domain}/{agent}/{class_name}/__classInfoConcise__")
        for topic in topics:
            await self._client.publish(topic, payload="", qos=self.qos, retain=True)
        self._agents.pop(agent, None)
        return True

    # --- What agents announce ---

    def get_system_information(self) -> dict:
        return dict(self._agents)

    def get_available_agents(self, must_be_online: bool = True) -> list:
        return [
            agent
            for agent, data in self._agents.items()
            if not must_be_online or data.get("status") == "online"
        ]

    def get_available_classes(self, agent: str = None, must_be_online: bool = True) -> list:
        return list(self._classes(agent, must_be_online))

    def get_available_instances(
        self, class_name: str, agent: str = None, must_be_online: bool = True
    ) -> list:
        info = self._classes(agent, must_be_online).get(class_name, {})
        return list(info.get("instances", []))

    def get_available_member_functions(
        self, class_name: str, agent: str = None, must_be_online: bool = True
    ) -> list:
        info = self._classes(agent, must_be_online).get(class_name, {})
        return self._plain(info.get("memberFunctions", []))

    def get_available_static_functions(
        self, class_name: str, agent: str = None, must_be_online: bool = True
    ) -> list:
        info = self._classes(agent, must_be_online).get(class_name, {})
        return self._plain(info.get("staticFunctions", []))

    def _classes(self, agent, must_be_online):
        agent = agent or self.default_agent
        if agent == "*":
            raise ValueError("An explicit agent must be specified.")
        info = self._agents.get(agent)
        if not info or (must_be_online and info.get("status") != "online"):
            return {}
        return info["classes"]

    @staticmethod
    def _plain(functions):
        """Function names without the signatures an agent may list them with (16.2)"""
        names = []
        for function in functions:
            name = function.split("-")[0]
            if name not in names:
                names.append(name)
        return names

    def _class_info(self, agent, class_name):
        return self._agents.get(agent, {"classes": {}})["classes"].get(class_name, {})

    def _version(self, agent):
        version = self._agents.get(agent, {}).get("v")
        return version if isinstance(version, (int, float)) else 0

    def _check_offered(self, agent, class_name, function_name):
        """A class offered in part lists what it offers, and nothing else is (16.5)"""
        info = self._class_info(agent, class_name)
        if self._version(agent) < 4 or not info:
            return
        if function_name not in info.get("staticFunctions", []):
            raise ValueError(
                f"Class '{class_name}' of agent '{agent}' does not offer {function_name}"
            )

    async def _find_instance_info(self, instance, agent=None, class_name=None, no_wait=False):
        for _ in range(1 if no_wait else max(1, int(self.timeout * 10))):
            agents_to_search = [agent] if agent else self.get_available_agents()
            for agent_name in agents_to_search:
                classes = self._agents.get(agent_name, {}).get("classes", {})
                for klass, data in classes.items():
                    if class_name and klass != class_name:
                        continue
                    if instance in data.get("instances", []):
                        return agent_name, klass
            if not no_wait:
                await asyncio.sleep(0.1)
        raise ValueError(f"Instance '{instance}' could not be found.")

    # --- Requests ---

    async def _call(
        self,
        agent,
        class_name,
        instance,
        function_name,
        args,
        is_event_function=False,
        wrapper=None,
    ):
        """
        Calls a function of an instance, or of a class without one. Functions
        among the arguments are handlers of a subscription where the function
        is an event function, taken back where it is a remover, and called
        back once else.

        :param wrapper: ["__callAll__"] or ["__callMatching__", selection]:
            the function is called on the instances of the class
        """
        callbacks = [arg for arg in args if callable(arg)]
        if callbacks and self._is_remover(function_name):
            await self._remove(agent, class_name, instance, function_name, args, bool(wrapper))
            if not wrapper:
                return True
            return [
                {"id": name, "val": True}
                for name in self.get_available_instances(class_name, agent)
            ]
        if function_name in _REMOVE_ALL and not wrapper:
            self._forget_listeners(agent, instance, args[0] if args else None)
        if callbacks and (
            is_event_function or self._is_event_function(agent, class_name, function_name)
        ):
            return await self._subscribe(
                agent, class_name, instance, function_name, args, wrapper
            )
        wrapped = []
        for position, arg in enumerate(args):
            if callable(arg):
                # called back once (CALL-5)
                self._invoke_id += 1
                callback_id = (
                    f"__f__{agent}-{class_name}-{function_name}-{position}-{self._invoke_id}"
                )
                self._pending_callbacks[callback_id] = (
                    arg,
                    {
                        "agent": agent,
                        "className": class_name,
                        "instance": instance,
                        "functionName": function_name,
                    },
                )
                wrapped.append(callback_id)
            else:
                wrapped.append(arg)
        return await self._request(
            agent, class_name, instance, function_name, wrapped, wrapper=wrapper
        )

    async def _request(
        self, agent, class_name, instance, function_name, args, labels=None, wrapper=None
    ):
        """Sends a request and returns its result, or raises its error"""
        if not self._is_connected:
            raise RuntimeError("Client is not connected")
        called = function_name
        if wrapper:
            # the instances of the class are called: the function travels
            # with the arguments (ALL-1, ALL-4)
            called, args = wrapper[0], [*wrapper[1:], function_name, *args]
        if self.nosideeffects and not _is_free_of_side_effects(
            self._class_info(agent, class_name), called
        ):
            raise PermissionError(
                f"A client that only observes does not call {class_name}.{called}:"
                " it is not declared free of side effects"
            )
        self._invoke_id += 1
        call_id = f"{self._instance}-{self._invoke_id}"
        payload = {
            "c": instance or class_name,
            "f": called,
            "a": args,
            "i": call_id,
            "s": self._connection_id,
            "v": VRPC_PROTOCOL_VERSION,
            # the client answers probes (CL-12)
            "p": self.vrpc_client_id,
        }
        if labels:
            payload["l"] = labels
        topic = f"{self.domain}/{agent}/{class_name}/{instance or '__static__'}/{called}"
        first = asyncio.get_running_loop().create_future()
        self._pending_calls[call_id] = (first, agent)
        await self._client.publish(topic, json.dumps(payload), qos=self.qos)
        try:
            answer = await asyncio.wait_for(first, self.timeout)
        except asyncio.TimeoutError:
            self._pending_calls.pop(call_id, None)
            raise TimeoutError(
                f"Call to topic {topic} timed out (> {self.timeout}s)"
            ) from None
        # A promise has no time limit: it fails when its second answer can
        # no longer arrive (CALL-7)
        return await answer if asyncio.isfuture(answer) else answer

    # --- Subscriptions ---

    def _is_event_function(self, agent, class_name, function_name):
        """
        Whether a function takes handlers it calls again and again: one the
        class declares to return a registration, an event emitter's on, and
        every on_<name> (CL-8)
        """
        meta = self._class_info(agent, class_name).get("meta") or {}
        entry = meta.get(function_name)
        returned = entry.get("ret") if isinstance(entry, dict) else None
        declared = returned.get("type") if isinstance(returned, dict) else None
        if isinstance(declared, str) and _DECLARED_REGISTRATION.match(declared.strip()):
            return True
        if function_name in _ADDERS or re.match(r"on(_|[A-Z])", function_name):
            return True
        return bool(re.match(r"(notify|monitor|signal)", function_name))

    @staticmethod
    def _is_remover(function_name):
        return function_name in _REMOVERS or bool(re.match(r"off(_|[A-Z])", function_name))

    async def _subscribe(self, agent, class_name, instance, function_name, args, wrapper):
        """
        Declares the subscriptions of a call: one per function among its
        arguments. The same call with the same functions is the same
        subscriptions, however often it is made (EV-2).
        """
        key = (
            agent,
            class_name,
            instance,
            function_name,
            canonical([_HANDLER if callable(arg) else arg for arg in args]),
            tuple(_identity(arg) for arg in args if callable(arg)),
            canonical(wrapper),
        )
        declaration = self._declarations.get(key)
        is_new = declaration is None
        if is_new:
            declaration = _Declaration(key, agent, class_name, instance, function_name, args)
            declaration.is_call_all = bool(wrapper)
            declaration.selection = wrapper[1] if wrapper and len(wrapper) > 1 else None
            for arg in args:
                if callable(arg):
                    self._subscription_count += 1
                    subscription_id = f"__e__{self._connection_id}/s{self._subscription_count}"
                    subscription = _Subscription(subscription_id, declaration, arg)
                    declaration.subscriptions.append(subscription)
                    self._subscriptions[subscription_id] = subscription
            self._declarations[key] = declaration
        try:
            result = await self._declare(declaration)
        except BaseException:
            if is_new:
                self._drop(declaration)
            raise
        declaration.stopped.clear()
        return result

    async def _declare(self, declaration):
        ids = iter(subscription.id for subscription in declaration.subscriptions)
        wire = [next(ids) if callable(arg) else arg for arg in declaration.args]
        labels = {
            subscription.id: self._labels[_identity(subscription.callback)]
            for subscription in declaration.subscriptions
            if _identity(subscription.callback) in self._labels
        }
        wrapper = None
        if declaration.is_call_all:
            wrapper = ["__callAll__"]
            if declaration.selection is not None:
                wrapper = ["__callMatching__", declaration.selection]
        result = await self._request(
            declaration.agent,
            declaration.class_name,
            declaration.instance,
            declaration.function,
            wire,
            labels,
            wrapper,
        )
        # an agent of protocol 4 that answers holds every subscription
        declaration.is_confirmed = self._version(declaration.agent) >= 4
        declaration.lost = None
        return result

    def _drop(self, declaration):
        """Forgets a declaration and its subscriptions: their events end at once"""
        self._declarations.pop(declaration.key, None)
        for subscription in declaration.subscriptions:
            self._subscriptions.pop(subscription.id, None)

    def _info(self, declaration):
        """What a subscription is, for who listens to what happens to it"""
        return {
            "agent": declaration.agent,
            "className": declaration.class_name,
            "instance": declaration.instance,
            "functionName": declaration.function,
            "event": declaration.event,
            "callAll": declaration.is_call_all,
        }

    def get_subscriptions(self, callback=None) -> list:
        """
        Lists what the client subscribed: {id, agent, className, instance,
        functionName, event, callAll, confirmed, lost} per subscription.
        confirmed once an agent of protocol 4 answered that it holds it, lost
        while its agent is offline or its instance gone.

        :param callback: only what this function subscribed
        """
        return [
            {
                "id": subscription.id,
                **self._info(subscription.declaration),
                "confirmed": subscription.declaration.is_confirmed,
                "lost": subscription.declaration.lost is not None,
            }
            for subscription in self._subscriptions.values()
            if callback is None or _identity(subscription.callback) == _identity(callback)
        ]

    def set_subscriber_label(self, callback, label):
        """
        Gives what a function subscribes a label, which agents list with
        their registrations: who listens, say. It is sent with every
        declaration (CL-7).
        """
        self._labels[_identity(callback)] = label

    async def unsubscribe(self, target, instance: str = None):
        """
        Withdraws subscriptions: their events end at once, and every agent
        that holds them is told. Returns whether there was anything to
        withdraw.

        :param target: a subscription id, a list of them, or a function: all
            it subscribed
        :param instance: withdraws at this instance only. A subscription of
            all instances of a class goes on at the others.
        """
        if callable(target):
            return await self._unsubscribe_from(target, None, instance)
        ids = target if isinstance(target, list) else [target]
        subscriptions = [self._subscriptions[i] for i in ids if i in self._subscriptions]
        return await self._withdraw(subscriptions, instance)

    async def _unsubscribe_from(self, callback, agent=None, instance=None):
        subscriptions = [
            subscription
            for subscription in self._subscriptions.values()
            if _identity(subscription.callback) == _identity(callback)
            and (agent is None or subscription.declaration.agent == agent)
            and (
                instance is None
                or subscription.declaration.is_call_all
                or subscription.declaration.instance == instance
            )
        ]
        return await self._withdraw(subscriptions, instance)

    async def _remove(self, agent, class_name, instance, function_name, args, is_call_all=False):
        """
        A remover with functions among its arguments withdraws what they
        subscribed on the event function it undoes: with the remover's own
        arguments, else all of it (EV-16)
        """
        twins = twins_of(function_name) or []
        wanted = canonical([_HANDLER if callable(arg) else arg for arg in args])
        found = []
        for callback in (arg for arg in args if callable(arg)):
            held = [
                subscription
                for subscription in self._subscriptions.values()
                if _identity(subscription.callback) == _identity(callback)
                and subscription.declaration.agent == agent
                and subscription.declaration.class_name == class_name
                and subscription.declaration.instance == instance
                and subscription.declaration.is_call_all == is_call_all
                and subscription.declaration.function in twins
            ]
            exact = [
                subscription
                for subscription in held
                if canonical(
                    [_HANDLER if callable(arg) else arg for arg in subscription.declaration.args]
                )
                == wanted
            ]
            found.extend(exact or held)
        await self._withdraw(found)
        return True

    def _forget_listeners(self, agent, instance, event):
        """remove_all_listeners(event) ends what the client subscribed of it on an instance"""
        for declaration in list(self._declarations.values()):
            if declaration.agent != agent or declaration.instance != instance:
                continue
            if declaration.function not in _ADDERS:
                continue
            if event is None or declaration.event == event:
                self._drop(declaration)

    async def _withdraw(self, subscriptions, instance=None):
        """Ends subscriptions here at once, and tells their agents (EV-14)"""
        told = defaultdict(list)
        for subscription in subscriptions:
            declaration = subscription.declaration
            if instance is not None and declaration.is_call_all:
                # a subscription of all instances stops at this one alone
                declaration.stopped.add(instance)
                entry = {"id": subscription.id, "context": instance}
            else:
                self._subscriptions.pop(subscription.id, None)
                declaration.subscriptions.remove(subscription)
                if not declaration.subscriptions:
                    self._declarations.pop(declaration.key, None)
                entry = subscription.id
            told[declaration.agent].append((declaration, subscription, entry))
        for agent, entries in told.items():
            self._withdrawals[agent].extend(entries)
            await self._tell_withdrawals(agent)
        return bool(subscriptions)

    async def _tell_withdrawals(self, agent):
        """
        Tells an agent what was withdrawn. What it cannot be told now, while
        it or the client is offline, it is told once both are back (CL-11).
        """
        entries = self._withdrawals.get(agent)
        if not entries or not self._is_connected:
            return
        if self._agents.get(agent, {}).get("status") != "online":
            return
        del self._withdrawals[agent]
        try:
            if self._version(agent) >= 4:
                by_class = defaultdict(list)
                for declaration, _, entry in entries:
                    by_class[declaration.class_name].append(entry)
                for class_name, ids in by_class.items():
                    await self._request(agent, class_name, None, "__unsubscribe__", ids)
                return
            # An agent before protocol 4 knows no ids to withdraw by: a
            # remover undoes what it can (VER-2)
            for declaration, subscription, entry in entries:
                if isinstance(entry, dict):
                    continue
                twin = release_twin_of(declaration.function)
                listed = self._class_info(agent, declaration.class_name).get(
                    "memberFunctions" if declaration.instance else "staticFunctions", []
                )
                listed = self._plain(listed)
                if declaration.function in _ADDERS:
                    # removeListener(<event>, <id>), which every such agent
                    # takes for a remover, unless the class names another
                    if twin not in listed or "removeListener" in listed:
                        twin = "removeListener"
                elif twin not in listed:
                    continue
                wire = [
                    subscription.id if arg is subscription.callback else arg
                    for arg in declaration.args
                    if not callable(arg) or arg is subscription.callback
                ]
                await self._request(
                    agent, declaration.class_name, declaration.instance, twin, wire
                )
        except Exception as e:
            logger.warning(f"Could not withdraw subscriptions at agent {agent}: {e}")

    def _lose(self, declarations, reason):
        """Subscriptions are lost: nobody decided that, and it may heal (CL-9)"""
        for declaration in declarations:
            if declaration.lost:
                continue
            declaration.lost = reason
            declaration.is_confirmed = False
            keeps = reason == "agentOffline" and self._version(declaration.agent) >= 4
            if not keeps and reason == "agentOffline":
                # an agent before protocol 4 would register a handler twice
                # that is declared again (CL-10)
                self._drop(declaration)
            for subscription in declaration.subscriptions:
                self.emit("lost", subscription.id, reason, self._info(declaration))

    async def _heal(self, agent):
        """
        Declares again what an agent of protocol 4 may no longer hold: one
        that still holds it changes nothing (CL-6, CL-10)
        """
        for declaration in list(self._declarations.values()):
            if declaration.agent != agent or declaration.is_confirmed:
                continue
            # an agent before protocol 4 would register a handler a second
            # time, and an instance has to exist again first (CL-10)
            if self._version(agent) < 4 or declaration.lost == "instanceGone":
                continue
            was_lost = declaration.lost is not None
            try:
                await self._declare(declaration)
            except Exception as e:
                self._drop(declaration)
                for subscription in declaration.subscriptions:
                    self.emit("lost", subscription.id, str(e), self._info(declaration))
                continue
            # what was withdrawn at single instances meanwhile stays so
            for instance in declaration.stopped:
                for subscription in declaration.subscriptions:
                    self._withdrawals[agent].append(
                        (declaration, subscription, {"id": subscription.id, "context": instance})
                    )
            if was_lost:
                for subscription in declaration.subscriptions:
                    self.emit("healed", subscription.id, self._info(declaration))
        await self._tell_withdrawals(agent)

    # --- Messages ---

    async def _handle_message(self, message: aiomqtt.Message):
        """Handles and routes all incoming MQTT messages."""
        topic = message.topic.value
        logger.debug(f"Client received message on topic: {topic}")
        try:
            if not message.payload:
                # an agent cleared what the broker retained of it (AG-5)
                self._handle_cleared(topic)
                return
            try:
                payload = json.loads(message.payload)
            except ValueError:
                logger.warning(f"Could not decode message on topic: {topic}")
                return
            # a payload that is no JSON object is nobody's message (TR-5)
            if isinstance(payload, dict):
                self._handle_payload(topic, payload, bool(message.retain))
        except Exception as e:
            logger.error(
                f"Failed to handle message on topic {topic}: {e}", exc_info=True
            )

    def _handle_payload(self, topic, payload, is_retained):
        if topic == self._connection_id:
            self._handle_answer(payload)
        elif topic.startswith(f"{self._connection_id}/"):
            level = topic[len(self._connection_id) + 1 :]
            if level == _PROBE:
                self._handle_probe(payload)
            elif level != _CLIENT_INFO:
                self._handle_event(f"__e__{topic}", payload)
        else:
            tokens = topic.split("/")
            if len(tokens) == 3 and tokens[2] == "__agentInfo__":
                self._handle_agent_info(tokens[1], payload, is_retained)
            elif len(tokens) == 4 and tokens[3] in ("__classInfo__", "__classInfoConcise__"):
                self._handle_class_info(tokens[1], tokens[2], payload)

    def _handle_answer(self, payload):
        """An answer, the second answer of a promise, or a one-shot callback"""
        call_id = payload.get("i")
        # an id may be any JSON value, not each of them can be looked up
        if not isinstance(call_id, (str, int, float)):
            return
        pending = self._pending_calls.pop(call_id, None) or self._promises.pop(call_id, None)
        if pending:
            future, agent = pending
            if future.done():
                return
            error = payload.get("e")
            if error is not None:
                # agents of other languages and older ones send a plain
                # string for an error (MSG-7)
                text = error.get("message") if isinstance(error, dict) else error
                future.set_exception(RuntimeError(text or "Unknown remote error"))
                return
            result = payload.get("r")
            if isinstance(result, str) and result.startswith("__p__"):
                # pending until the message with that id (CALL-7)
                second = asyncio.get_running_loop().create_future()
                self._promises[result] = (second, agent)
                future.set_result(second)
            else:
                future.set_result(result)
        elif call_id in self._pending_callbacks:
            callback, info = self._pending_callbacks.pop(call_id)
            if "a" in payload:
                self._call_back(callback, payload["a"])
            elif payload.get("e") is not None:
                # what the callback was called with could not be sent (CALL-10)
                self.emit("undelivered", call_id, payload["e"], info)

    def _handle_event(self, subscription_id, payload):
        """An event of a subscription, or a notice about it"""
        subscription = self._subscriptions.get(subscription_id)
        if not subscription:
            return
        declaration = subscription.declaration
        info = self._info(declaration)
        if "a" in payload:
            args = payload["a"] if isinstance(payload["a"], list) else []
            if declaration.is_call_all and args and args[0] in declaration.stopped:
                return
            self._call_back(subscription.callback, args)
        elif isinstance(payload.get("end"), dict):
            # Somebody decided that it ended: it stays ended until it is
            # declared anew (EV-17). A subscription of all instances goes on
            # at the others.
            end = payload["end"]
            context = end.get("context")
            if declaration.is_call_all:
                declaration.stopped.add(context)
            else:
                self._subscriptions.pop(subscription.id, None)
                declaration.subscriptions.remove(subscription)
                if not declaration.subscriptions:
                    self._declarations.pop(declaration.key, None)
            info = {**info, "context": context, "failed": bool(end.get("failed"))}
            self.emit("ended", subscription.id, end.get("reason"), end.get("by"), info)
        elif payload.get("e") is not None:
            # an event that could not be sent: the subscription stays (EV-22)
            self.emit("undelivered", subscription.id, payload["e"], info)

    def _handle_probe(self, payload):
        """
        An agent that was away asks whether the connection is still there.
        Probes that arrive together are answered once (CL-12).
        """
        agent = payload.get("agent")
        if not isinstance(agent, str) or not agent or any(c in agent for c in "/+#"):
            return
        if self._probe_timer is None:
            self._probe_timer = asyncio.get_running_loop().call_later(0.1, self._show_presence)

    def _show_presence(self):
        self._probe_timer = None
        if self._is_connected:
            self._spawn(self._publish_presence())

    async def _publish_presence(self):
        with suppress(aiomqtt.MqttError):
            await self._client.publish(
                f"{self._connection_id}/{_CLIENT_INFO}",
                self._presence("online"),
                qos=self.qos,
            )

    def _handle_agent_info(self, agent, payload, is_retained):
        was_online = self._agents.get(agent, {}).get("status") == "online"
        self._agents[agent].update(payload)
        status = payload.get("status")
        if status == "offline":
            # its will, or its goodbye: what it held and what it still owed
            # is lost (CL-9)
            self._fail_pending(RuntimeError(f"Agent '{agent}' went offline"), agent)
            self._lose(
                [d for d in self._declarations.values() if d.agent == agent],
                "agentOffline",
            )
        elif status == "online":
            if not is_retained and was_online:
                # a new connection, which knows nothing of a promise
                self._fail_pending(RuntimeError(f"Agent '{agent}' started anew"), agent)
            self._spawn(self._heal(agent))
        self.emit("agent", {"domain": self.domain, "agent": agent, **payload})

    def _handle_class_info(self, agent, class_name, payload):
        old_info = self._agents[agent]["classes"].get(class_name, {})
        self._agents[agent]["classes"][class_name] = payload
        new_instances = set(payload.get("instances", []))
        old_instances = set(old_info.get("instances", []))
        added = list(new_instances - old_instances)
        removed = list(old_instances - new_instances)
        where = {"domain": self.domain, "agent": agent, "className": class_name}
        if added:
            self.emit("instanceNew", added, where)
        if removed:
            self._lose(
                [
                    d
                    for d in self._declarations.values()
                    if d.agent == agent and d.class_name == class_name and d.instance in removed
                ],
                "instanceGone",
            )
            self.emit("instanceGone", removed, where)
        self.emit("class", {"domain": self.domain, "agent": agent, **payload})

    def _handle_cleared(self, topic):
        """Forgets what an agent cleared: itself, or a class it no longer offers"""
        tokens = topic.split("/")
        if len(tokens) == 3 and tokens[2] == "__agentInfo__":
            self._agents.pop(tokens[1], None)
        elif len(tokens) == 4 and tokens[3].startswith("__classInfo"):
            domain, agent, class_name, _ = tokens
            if agent not in self._agents:
                return
            old_info = self._agents[agent]["classes"].pop(class_name, {})
            if old_info.get("instances"):
                where = {"domain": domain, "agent": agent, "className": class_name}
                self.emit("instanceGone", list(old_info["instances"]), where)

    def _call_back(self, callback, args):
        """Calls a function of the client's user, whose errors are not the client's"""
        try:
            callback(*(args if isinstance(args, list) else []))
        except Exception as e:
            logger.error(f"A callback raised: {e}", exc_info=True)

    def _create_mqtt_client_id(self) -> str:
        client_info = f"{platform.machine()}{os.path.expanduser('~')}{platform.node()}"
        md5 = hashlib.md5(client_info.encode()).hexdigest()[:12]
        return f"vc3{self._instance}{md5}"
