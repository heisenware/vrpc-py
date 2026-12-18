# vrpc/client.py

import asyncio
import hashlib
import json
import logging
import os
import platform
from collections import defaultdict
from contextlib import suppress

import aiomqtt
from nanoid import generate as nanoid
from pyee.asyncio import AsyncIOEventEmitter as EventEmitter

from ._mqtt import (
    KEEPALIVE,
    RECONNECT_PERIOD,
    connection_options,
    is_refusal,
    next_delay,
)

logger = logging.getLogger(__name__)

VRPC_PROTOCOL_VERSION = 3

_CLIENT_INFO = "/__clientInfo__"


class _VrpcProxy:
    """A proxy object that forwards method calls to a remote instance."""

    def __init__(self, client, agent, class_name, instance):
        self._client = client
        self._agent = agent
        self._class_name = class_name
        self._instance = instance
        self.vrpc_instance_id = instance

    def __getattr__(self, name):
        async def remote_method(*args):
            return await self._client._call_remote_method(
                self._agent, self._class_name, self._instance, name, list(args)
            )

        return remote_method

    async def vrpc_on(self, function_name, *args):
        """Explicitly binds a continuous event listener to a remote function."""
        # Wrap arguments specifically identifying as an event attachment
        wrapped_args = await self._client._wrap_arguments(
            self._agent,
            self._class_name,
            self._instance,
            "vrpcOn",
            [function_name, *args],
        )
        topic = f"{self._client.domain}/{self._agent}/{self._class_name}/{self._instance}/{function_name}"
        # The payload executes `function_name`, but we drop the first wrapped arg (the function name itself)
        return await self._client._execute_remote_call(
            topic, {"c": self._instance, "f": function_name, "a": wrapped_args[1:]}
        )

    def vrpc_off(self, callback):
        """Locally detaches a continuous event listener."""
        self._client._off_remote_event(callback)


class VrpcClient(EventEmitter):
    """
    Client for creating proxies and remotely calling functions.

    Events:
      connect: the client is connected, and the broker took its subscriptions
      offline: the broker could not be reached, or the connection is lost
      reconnect: the client tries its broker again
      error (exception): the broker refused the client
      agent (info): an agent announced itself, or went offline
      class (info): an agent announced what a class offers
      instanceNew (names, where): shared instances that are new
      instanceGone (names, where): shared instances that are gone
      end: the client was ended
    """

    def __init__(
        self,
        domain: str,
        agent: str = "*",
        broker: str = "mqtts://vrpc.io:8883",
        username: str = None,
        password: str = None,
        token: str = None,
        timeout: int = 12,
        identity: str = None,
        best_effort: bool = True,
        requires_schema: bool = False,
    ):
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
        self.requires_schema = requires_schema
        self._connection = connection_options(broker)

        self._instance = nanoid(size=8)
        self.vrpc_client_id = self._create_vrpc_client_id()
        self.mqtt_client_id = self._create_mqtt_client_id()

        self._agents = defaultdict(lambda: {"classes": {}})
        self._pending_calls = {}
        self._pending_callbacks = {}
        self._event_listeners = {}
        self._proxies = {}
        self._invoke_id = 0
        self._client = None
        # The task that keeps the connection
        self._runner = None
        self._connected = None
        self._is_connected = False
        self._keep_trying = False
        self._failure = None

        self.on("error", lambda err: logger.debug(f"Client error: {err}"))

    async def connect(self, keep_trying: bool = False):
        """
        Connects to the broker and returns once requests can be sent. A
        connection that is lost later comes back by itself.

        :param keep_trying: tries a broker that is not there again and again
            instead of raising what kept the client from connecting
        """
        if not self._runner or self._runner.done():
            self._keep_trying = keep_trying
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

    async def end(self):
        """Says goodbye to the agents it used and disconnects."""
        runner = self._runner
        if runner and not runner.done():
            runner.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await runner
        self._is_connected = False
        for future in self._pending_calls.values():
            if not future.done():
                future.set_exception(RuntimeError("The client was ended"))
        self._pending_calls.clear()
        self.emit("end")

    async def delete(self, instance: str, agent: str = None, class_name: str = None):
        """Deletes a remote instance."""
        if agent is None or class_name is None:
            agent, class_name = await self._find_instance_info(
                instance, agent, class_name
            )

        json_obj = {"c": class_name, "f": "__delete__", "a": [instance]}
        topic = f"{self.domain}/{agent}/{class_name}/__static__/__delete__"

        # Cleanup local proxy cache if it exists
        if instance in self._proxies:
            del self._proxies[instance]

        return await self._execute_remote_call(topic, json_obj)

    async def call_all(
        self, class_name: str, function_name: str, args: list = None, agent: str = None
    ):
        """Calls a method on all shared instances of a class and aggregates the results."""
        args = args or []
        agent = agent or self.default_agent

        # If agent is '*', broadcast across all online agents
        if agent == "*":
            results = []
            for ag in self.get_available_agents():
                wrapped = await self._wrap_arguments(
                    ag, class_name, "__static__", function_name, args
                )
                json_obj = {
                    "c": class_name,
                    "f": "__callAll__",
                    "a": [function_name, *wrapped],
                }
                topic = f"{self.domain}/{ag}/{class_name}/__static__/__callAll__"
                res = await self._execute_remote_call(topic, json_obj)
                if isinstance(res, list):
                    results.extend(res)
            return results

        # Call on a specific agent
        wrapped = await self._wrap_arguments(
            agent, class_name, "__static__", function_name, args
        )
        json_obj = {"c": class_name, "f": "__callAll__", "a": [function_name, *wrapped]}
        topic = f"{self.domain}/{agent}/{class_name}/__static__/__callAll__"
        return await self._execute_remote_call(topic, json_obj)

    # --- Connection ---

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
                topic=f"{self.vrpc_client_id}{_CLIENT_INFO}",
                payload=json.dumps({"status": "offline"}),
                qos=self.qos,
                retain=False,
            ),
        )

    async def _handle_connect(self):
        """
        Subscribes after every connect (TR-2). No request is sent before the
        broker took the subscriptions: its answer would be lost (CL-2).
        """
        agent_filter = self.default_agent if self.default_agent != "*" else "+"
        info_topic = "__classInfo__" if self.requires_schema else "__classInfoConcise__"
        topics = [
            f"{self.domain}/{agent_filter}/__agentInfo__",
            f"{self.domain}/{agent_filter}/+/{info_topic}",
            f"{self.vrpc_client_id}/#",
        ]
        await self._client.subscribe([(topic, self.qos) for topic in topics])
        logger.info("Client connected successfully.")
        self._is_connected = True
        self._connected.set()
        self.emit("connect")

    async def _say_goodbye(self):
        with suppress(Exception):
            await asyncio.wait_for(
                self._client.publish(
                    f"{self.vrpc_client_id}{_CLIENT_INFO}",
                    json.dumps({"status": "offline"}),
                    qos=self.qos,
                ),
                2,
            )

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
                self._handle_payload(topic, payload)
        except Exception as e:
            logger.error(
                f"Failed to handle message on topic {topic}: {e}", exc_info=True
            )

    def _handle_payload(self, topic, payload):
        # Handle messages addressed directly to this client (RPC responses and callbacks)
        if topic == self.vrpc_client_id:
            call_id = payload.get("i")
            # an id may be any JSON value, not each of them can be looked up
            if not isinstance(call_id, (str, int, float)):
                return
            if call_id in self._pending_calls:
                future = self._pending_calls.pop(call_id)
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
                    self._pending_calls[result] = future
                else:
                    future.set_result(result)
            elif call_id in self._pending_callbacks:
                # Execute one-time remote function callback (__f__)
                callback = self._pending_callbacks.pop(call_id)
                self._call_back(callback, payload)
            return
        if topic.startswith(f"{self.vrpc_client_id}/"):
            # Execute continuous event stream callback (__e__)
            event_id = f"__e__{topic}"
            if event_id in self._event_listeners:
                for callback in list(self._event_listeners[event_id]["listeners"]):
                    self._call_back(callback, payload)
            return

        tokens = topic.split("/")
        if len(tokens) == 3 and tokens[2] == "__agentInfo__":
            domain, agent, _ = tokens
            self._agents[agent].update(payload)
            self.emit("agent", {"domain": domain, "agent": agent, **payload})

        elif len(tokens) == 4 and tokens[3] in (
            "__classInfo__",
            "__classInfoConcise__",
        ):
            domain, agent, class_name, _ = tokens
            old_info = self._agents[agent]["classes"].get(class_name, {})
            self._agents[agent]["classes"][class_name] = payload
            new_instances = set(payload.get("instances", []))
            old_instances = set(old_info.get("instances", []))
            added = list(new_instances - old_instances)
            removed = list(old_instances - new_instances)
            where = {"domain": domain, "agent": agent, "className": class_name}
            if added:
                self.emit("instanceNew", added, where)
            if removed:
                self.emit("instanceGone", removed, where)
            self.emit("class", {"domain": domain, "agent": agent, **payload})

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

    def _call_back(self, callback, payload):
        """Calls a function of the client's user, whose errors are not the client's"""
        args = payload.get("a", [])
        try:
            callback(*(args if isinstance(args, list) else []))
        except Exception as e:
            logger.error(f"A callback raised: {e}", exc_info=True)

    def get_client_id(self):
        return self.vrpc_client_id

    async def create(
        self,
        class_name: str,
        instance: str = None,
        args: list = None,
        agent: str = None,
        is_isolated: bool = False,
        cache_proxy: bool = False,
    ):
        instance = instance or nanoid(size=8)
        args = args or []
        agent = agent or self.default_agent
        if agent == "*":
            raise ValueError("An explicit agent must be specified for creation.")

        function_name = "__createIsolated__" if is_isolated else "__createShared__"
        await self._call_static_remote_method(
            agent, class_name, function_name, [instance, *args]
        )

        proxy = _VrpcProxy(self, agent, class_name, instance)
        if cache_proxy:
            self._proxies[instance] = proxy
        return proxy

    async def get_instance(
        self, instance: str, agent: str = None, class_name: str = None
    ):
        if instance in self._proxies:
            return self._proxies[instance]
        agent, class_name = await self._find_instance_info(instance, agent, class_name)
        return _VrpcProxy(self, agent, class_name, instance)

    async def call_static(
        self, class_name: str, function_name: str, args: list = None, agent: str = None
    ):
        args = args or []
        agent = agent or self.default_agent
        if agent == "*":
            raise ValueError("An explicit agent must be specified for static calls.")
        return await self._call_static_remote_method(
            agent, class_name, function_name, args
        )

    def get_system_information(self) -> dict:
        return dict(self._agents)

    def get_available_agents(self, must_be_online: bool = True) -> list:
        return [
            agent
            for agent, data in self._agents.items()
            if not must_be_online or data.get("status") == "online"
        ]

    def _create_vrpc_client_id(self) -> str:
        identity = self.identity or self._instance
        return f"{self.domain}/{platform.node()}/{identity}"

    def _create_mqtt_client_id(self) -> str:
        client_info = f"{platform.machine()}{os.path.expanduser('~')}{platform.node()}"
        md5 = hashlib.md5(client_info.encode()).hexdigest()[:12]
        return f"vc3{self._instance}{md5}"

    async def _find_instance_info(self, instance, agent=None, class_name=None):
        for _ in range(self.timeout * 10):
            agents_to_search = [agent] if agent else self.get_available_agents()
            for agent_name in agents_to_search:
                classes = self._agents.get(agent_name, {}).get("classes", {})
                for klass, data in classes.items():
                    if class_name and klass != class_name:
                        continue
                    if instance in data.get("instances", []):
                        return agent_name, klass
            await asyncio.sleep(0.1)
        raise ValueError(f"Instance '{instance}' could not be found.")

    async def _call_static_remote_method(self, agent, class_name, function_name, args):
        wrapped_args = await self._wrap_arguments(
            agent, class_name, "__static__", function_name, args
        )
        topic = f"{self.domain}/{agent}/{class_name}/__static__/{function_name}"
        return await self._execute_remote_call(
            topic, {"c": class_name, "f": function_name, "a": wrapped_args}
        )

    async def _call_remote_method(
        self, agent, class_name, instance, function_name, args
    ):
        wrapped_args = await self._wrap_arguments(
            agent, class_name, instance, function_name, args
        )
        topic = f"{self.domain}/{agent}/{class_name}/{instance}/{function_name}"
        return await self._execute_remote_call(
            topic, {"c": instance, "f": function_name, "a": wrapped_args}
        )

    async def _execute_remote_call(self, topic, json_obj):
        if not self._is_connected:
            raise RuntimeError("Client is not connected")
        self._invoke_id += 1
        call_id = f"{self._instance}-{self.get_client_id()}-{self._invoke_id}"
        payload = {
            **json_obj,
            "i": call_id,
            "s": self.vrpc_client_id,
            "v": VRPC_PROTOCOL_VERSION,
        }
        future = asyncio.get_running_loop().create_future()
        self._pending_calls[call_id] = future
        await self._client.publish(topic, json.dumps(payload), qos=self.qos)
        try:
            return await asyncio.wait_for(future, self.timeout)
        except asyncio.TimeoutError:
            for key in [k for k, v in self._pending_calls.items() if v is future]:
                del self._pending_calls[key]
            raise TimeoutError(
                f"Call to topic {topic} timed out (> {self.timeout}s)"
            ) from None

    async def _wrap_arguments(self, agent, class_name, instance, function_name, args):
        wrapped = []
        # the functions of an event emitter, as Node.js names them and as
        # pyee does, and what begins like one of them
        is_continuous_emitter = function_name in (
            "on",
            "addListener",
            "add_listener",
            "vrpcOn",
        ) or function_name.startswith("on")
        is_continuous_remover = function_name in (
            "off",
            "removeListener",
            "remove_listener",
            "vrpcOff",
        )

        for i, arg in enumerate(args):
            if callable(arg):
                if is_continuous_emitter:
                    event = (
                        args[0]
                        if len(args) > 0 and isinstance(args[0], str)
                        else function_name
                    )
                    _id = self._on_remote_event(agent, class_name, instance, event, arg)
                    wrapped.append(_id)
                elif is_continuous_remover:
                    _id = self._off_remote_event(arg)
                    wrapped.append(_id)
                else:
                    # Regular one-time callback (__f__)
                    self._invoke_id += 1
                    remote_id = f"{agent}-{class_name}"
                    _id = f"__f__{remote_id}-{function_name}-{i}-{self._invoke_id}"
                    self._pending_callbacks[_id] = arg
                    wrapped.append(_id)
            else:
                wrapped.append(arg)
        return wrapped

    def _on_remote_event(self, agent, class_name, instance, event, callback):
        # Generate the 12-character MD5 hash for the sub-topic
        callback_id = str(id(callback))
        hash_input = (
            f"{agent}-{class_name}-{instance or '__static__'}-{event}-{callback_id}"
        )
        topic_id = hashlib.md5(hash_input.encode()).hexdigest()[:12]

        topic = f"{self.vrpc_client_id}/{topic_id}"
        event_id = f"__e__{topic}"

        if event_id not in self._event_listeners:
            self._event_listeners[event_id] = {
                "agent": agent,
                "class_name": class_name,
                "instance": instance,
                "event": event,
                "listeners": [callback],
            }
        else:
            if callback not in self._event_listeners[event_id]["listeners"]:
                self._event_listeners[event_id]["listeners"].append(callback)

        return event_id

    def _off_remote_event(self, callback):
        # Find the listener and remove it
        found_id = None
        events_to_delete = []

        for event_id, data in self._event_listeners.items():
            if callback in data["listeners"]:
                data["listeners"].remove(callback)
                found_id = event_id
                if not data["listeners"]:
                    events_to_delete.append(event_id)

        for event_id in events_to_delete:
            del self._event_listeners[event_id]

        return found_id
