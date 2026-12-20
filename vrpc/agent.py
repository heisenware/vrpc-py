# vrpc/agent.py

import asyncio
import hashlib
import json
import logging
import os
import platform
from argparse import ArgumentParser
from contextlib import suppress
from functools import partial

import aiomqtt
from pyee.asyncio import AsyncIOEventEmitter as EventEmitter

from ._mqtt import (
    KEEPALIVE,
    RECONNECT_PERIOD,
    Subscriptions,
    connection_options,
    is_refusal,
    next_delay,
    stop,
)
from .adapter import VrpcAdapter

logger = logging.getLogger(__name__)

VRPC_PROTOCOL_VERSION = 4

_CLIENT_INFO = "/__clientInfo__"
_CREATES = ("__createShared__", "__createIsolated__")
# The functions of the protocol no class info lists: they reach an agent on the
# static topic of any class (AG-2, AG-14)
_UNLISTED = ("__unsubscribe__", "__registrations__", "__end__", "__present__")


class VrpcAgent(EventEmitter):
    """
    Agent capable of making existing code available for remote control.
    This class mirrors the logic and capabilities of VrpcAgent.js.

    Events:
      connect: the agent serves: it is connected, the broker took its
        subscriptions, and it announced itself
      offline: the broker could not be reached, or the connection is lost
      reconnect: the agent tries its broker again
      error (exception): the broker refused the agent, or subscriptions of it
      clientGone (connection id): a connection left that held something
      end: the agent was ended
    """

    def __init__(
        self,
        agent: str = None,
        domain: str = "vrpc",
        broker: str = "mqtts://broker.hivemq.com:8883",
        username: str = None,
        password: str = None,
        token: str = None,
        version: str = "",
        best_effort: bool = True,
        mqtt_client_id: str = None,
        presence_window: float = 90,
    ):
        """
        :param presence_window: after the agent connected anew, the seconds
            a connection that holds something here has to show that it is
            still there. One that does not is treated as gone, see the
            'clientGone' event; it must fit a client's own reconnect. Only
            connections whose requests say that they answer probes are ever
            judged so, and nobody is probed while the agent stays connected.
            0 checks nothing.
        """
        super().__init__()

        self.agent = agent or self._generate_agent_name()
        self.domain = domain
        self.broker = broker
        self.username = username
        self.password = password
        self.token = token
        self.version = version
        self.qos = 0 if best_effort else 1
        self.presence_window = presence_window

        self._validate_domain(self.domain)
        self._validate_agent(self.agent)
        self._connection = connection_options(broker)

        self.mqtt_client_id = mqtt_client_id or self._generate_mqtt_client_id()
        self.base_topic = f"{self.domain}/{self.agent}"

        self._client = None
        self._loop = None
        # The task that keeps the connection, and those that send something
        self._runner = None
        self._tasks = set()
        self._is_ending = False
        self._is_leaving = False
        self._unregister = False
        # The connections whose presence the agent subscribes (AG-10), the
        # client ids of those that answer probes, and those that have yet
        # to show that they are there after the agent was away (AG-15)
        self._watched = set()
        self._answering = {}
        self._unconfirmed = set()
        self._connections = 0
        self._subscriptions = Subscriptions(self.qos, self._report)
        # What the adapter told that changes the topics or the class infos,
        # and whether a request is at work that deals with it before its
        # answer
        self._changes = []
        self._is_handling = False

        VrpcAdapter.on_callback(self._handle_vrpc_callback)
        self.on("error", lambda err: logger.debug(f"Agent error: {err}"))

    @staticmethod
    def from_commandline(defaults: dict = None):
        """Constructs an agent by parsing command line arguments."""
        defaults = defaults or {}
        parser = ArgumentParser(description="VRPC Python Agent", add_help=True)
        parser.add_argument(
            "-a", "--agent", help="Agent name", default=defaults.get("agent")
        )
        parser.add_argument(
            "-d", "--domain", help="Domain name", default=defaults.get("domain", "vrpc")
        )
        parser.add_argument(
            "-b",
            "--broker",
            help="Broker URL",
            default=defaults.get("broker", "mqtts://broker.hivemq.com:8883"),
        )
        parser.add_argument(
            "-u", "--username", help="MQTT username", default=defaults.get("username")
        )
        parser.add_argument(
            "-p",
            "-P",
            "--password",
            help="MQTT password",
            default=defaults.get("password"),
        )
        parser.add_argument(
            "-t", "--token", help="VRPC access token", default=defaults.get("token")
        )
        parser.add_argument(
            "--best-effort",
            dest="best_effort",
            help="Sends messages with MQTT QoS 0, which is the default.",
            action="store_true",
            default=defaults.get("best_effort", True),
        )
        parser.add_argument(
            "--no-best-effort",
            dest="best_effort",
            help="Sends messages with MQTT QoS 1.",
            action="store_false",
        )
        parser.add_argument(
            "-v",
            "-V",
            "--version",
            help="User-defined agent version",
            default=defaults.get("version", ""),
        )
        args = parser.parse_args()
        return VrpcAgent(**vars(args))

    async def serve(self):
        """
        Connects the agent to the broker and serves until end() is called. A
        broker that is not there, or goes away, is tried again and again:
        the 'connect' event tells when the agent serves.
        """
        if self._runner and not self._runner.done():
            raise RuntimeError("The agent serves already")
        self._is_ending = False
        self._is_leaving = False
        self._loop = asyncio.get_running_loop()
        self._runner = asyncio.ensure_future(self._run())
        # what the program registers, makes and deletes while the agent
        # serves is served and announced as what requests make (AG-13)
        listeners = {
            kind: partial(self._handle_change, kind)
            for kind in ("register", "instanceNew", "instanceGone")
        }
        for kind, listener in listeners.items():
            VrpcAdapter.on(kind, listener)
        try:
            await self._runner
        except asyncio.CancelledError:
            # end() stopped the agent. Whoever cancels serve() itself gets
            # that back, after the agent said that it is offline.
            if not self._is_ending:
                raise
        finally:
            for kind, listener in listeners.items():
                VrpcAdapter.off(kind, listener)

    async def end(self, unregister: bool = False):
        """
        Stops the agent: from the call on it executes no request that
        arrives, then announces itself offline and disconnects. serve()
        returns.

        :param unregister: clears what the broker retains of the agent as well
        """
        self._is_ending = True
        self._unregister = unregister
        runner = self._runner
        if runner and not runner.done():
            if runner is asyncio.current_task():
                runner.cancel()
            else:
                await stop(runner, lambda: self._is_leaving)
        self.emit("end")

    def create(
        self,
        class_name: str,
        instance: str = None,
        args: list = None,
        is_isolated: bool = False,
    ):
        """Creates a new instance locally and notifies clients."""
        return VrpcAdapter.create(
            class_name=class_name, instance=instance, args=args, is_isolated=is_isolated
        )

    # --- Connection ---

    async def _run(self):
        """Keeps a connection to the broker and serves on it, until cancelled"""
        delay = RECONNECT_PERIOD
        while True:
            try:
                async with self._connect() as client:
                    self._client = client
                    try:
                        await self._handle_connect()
                        delay = RECONNECT_PERIOD
                        async for message in client.messages:
                            await self._handle_message(message)
                    except asyncio.CancelledError:
                        # The agent ends, or its program does. A broker sends
                        # a will only for a connection that broke, so the
                        # agent says itself that it is offline (AG-4).
                        self._is_leaving = True
                        await self._say_goodbye()
                        raise
            except aiomqtt.MqttError as error:
                logger.warning(f"No connection to {self.broker}: {error}")
                if is_refusal(error):
                    self.emit("error", error)
                delay = next_delay(delay, error)
                self.emit("offline")
            finally:
                self._client = None
            await asyncio.sleep(delay)
            self.emit("reconnect")

    def _connect(self):
        username, password = self.username, self.password
        if self.token:
            # as vrpc-js does: a token is the password of the agent
            username, password = self.base_topic, self.token
        return aiomqtt.Client(
            **self._connection,
            username=username,
            password=password,
            identifier=self.mqtt_client_id,
            keepalive=KEEPALIVE,
            will=aiomqtt.Will(
                topic=f"{self.base_topic}/__agentInfo__",
                payload=self._create_agent_info_payload(status="offline"),
                qos=self.qos,
                retain=True,
            ),
        )

    async def _handle_connect(self):
        """
        Serves first, announces second: a client acts on the announcement at
        once, and a request to a topic the broker has not taken yet is lost
        (protocol, AG-1). Every connection subscribes afresh (TR-2).
        """
        topics = self._generate_topics()
        presences = [f"{client_id}{_CLIENT_INFO}" for client_id in self._watched]
        # what an earlier run left behind under the agent's name (AG-12)
        left = [f"{self.base_topic}/+/__classInfoConcise__"]
        await self._subscribe(topics + presences + left)
        await self._publish_agent_info()
        for class_name in VrpcAdapter.get_available_classes():
            await self._publish_class_infos(class_name)
        logger.info(f"Agent '{self.agent}' connected and listening for messages.")
        self.emit("connect")
        # An agent that was away did not hear who left meanwhile (AG-15)
        self._connections += 1
        self._unconfirmed = set()
        if self._connections > 1 and self.presence_window > 0:
            self._unconfirmed = {
                client_id
                for client_id in self._watched
                if client_id in self._answering
                # no answer could arrive where the broker refused to listen
                and f"{client_id}{_CLIENT_INFO}" not in self._subscriptions.refused
            }
            self._spawn(self._check_presence(self._client))

    async def _subscribe(self, topics):
        """Subscribes, and returns once the broker answered (AG-1, TR-7)"""
        await self._subscriptions.subscribe(self._client, topics)

    def _report(self, error):
        logger.error(str(error))
        self.emit("error", error)

    async def _check_presence(self, client):
        """
        Gives the connections the agent watches a window to show that they
        are there: any request does, and so does their presence. Those that
        stay silent are asked, at once and again, and are gone when the
        window ran out. It runs only while the agent is connected.
        """
        for _ in range(3):
            for client_id in list(self._unconfirmed):
                probe = json.dumps({"agent": self.agent, "v": VRPC_PROTOCOL_VERSION})
                await self._publish(f"{client_id}/__probe__", probe)
            await asyncio.sleep(self.presence_window / 3)
            if self._client is not client:
                return
        for client_id in list(self._unconfirmed):
            logger.info(f"Client '{client_id}' did not show that it is there.")
            await self._client_gone(client_id)

    def _heard(self, client_id, answers_as=None):
        """
        A connection showed itself: it is there. One that answers probes
        says so in its requests, and names who it belongs to (CL-12).
        """
        self._unconfirmed.discard(client_id)
        if isinstance(answers_as, str) and answers_as:
            self._answering[client_id] = answers_as

    async def _say_goodbye(self):
        with suppress(Exception):
            await asyncio.wait_for(self._publish_goodbye(), 2)
        await self._subscriptions.release(self._client)

    async def _publish_goodbye(self):
        info = f"{self.base_topic}/__agentInfo__"
        await self._client.publish(
            info,
            self._create_agent_info_payload(status="offline"),
            qos=self.qos,
            retain=True,
        )
        if not self._unregister:
            return
        # empty retained messages clear what the broker keeps (AG-5)
        topics = [info]
        for class_name in VrpcAdapter.get_available_classes():
            topics.append(f"{self.base_topic}/{class_name}/__classInfo__")
            topics.append(f"{self.base_topic}/{class_name}/__classInfoConcise__")
        for topic in topics:
            await self._client.publish(topic, payload="", qos=self.qos, retain=True)

    # --- Requests ---

    async def _handle_message(self, message: aiomqtt.Message):
        """Callback for incoming MQTT messages."""
        topic = message.topic.value
        logger.debug(f"Agent received message on topic: {topic}")
        try:
            payload = json.loads(message.payload)
        except ValueError:
            return
        # a payload that is no JSON object is nobody's message (TR-5)
        if not isinstance(payload, dict):
            return
        tokens = topic.split("/")
        try:
            if len(tokens) == 4 and topic.endswith(_CLIENT_INFO):
                await self._handle_client_info_message(topic, payload)
            elif len(tokens) == 4 and tokens[3] == "__classInfoConcise__":
                await self._handle_class_info_message(tokens[2], bool(message.retain))
            elif len(tokens) == 5:
                await self._handle_request(tokens, payload)
        except aiomqtt.MqttError:
            raise
        except Exception as e:
            logger.error(
                f"Failed to handle message on topic {topic}: {e}", exc_info=True
            )

    async def _handle_request(self, tokens, json_obj):
        _, _, class_name, instance, method = tokens
        # the topic says what is called, not the payload (MSG-1)
        json_obj["c"] = class_name if instance == "__static__" else instance
        json_obj["f"] = method
        # a request from somebody who is no connection of the domain has no
        # safe place for its answer: nothing is done for it (MSG-2, SEC-2)
        sender = json_obj.get("s")
        if not self._is_connection_id(sender):
            return
        self._heard(sender, json_obj.get("p"))
        self._is_handling = True
        try:
            must_track = VrpcAdapter._call(json_obj)
        finally:
            self._is_handling = False
        is_done = "e" not in json_obj

        # A new instance takes requests before its creator learns of it, who
        # calls it at once (INST-5). Who holds something here is watched:
        # a subscription, an isolated instance (AG-10), as vrpc-js does also
        # who made a shared one.
        changed = await self._serve_changes()
        if must_track or (is_done and method in _CREATES):
            await self._watch(sender)

        # the result or the error, the request's id and the agent's version,
        # nothing of the request (MSG-6). What returned nothing has no result.
        answer = {"e": json_obj["e"]} if not is_done else {}
        if is_done and json_obj.get("r") is not None:
            answer["r"] = json_obj["r"]
        answer.update(i=json_obj.get("i"), v=VRPC_PROTOCOL_VERSION)
        await self._client.publish(sender, VrpcAdapter._encode(answer), qos=self.qos)
        for class_name in changed:
            await self._publish_class_infos(class_name)

    async def _handle_class_info_message(self, class_name, is_retained):
        """
        Clears the class info of a class the agent does not offer that the
        broker retained under its name: what an earlier run left behind. One
        that is routed live comes from an agent that runs (AG-12).
        """
        if not is_retained or class_name in VrpcAdapter._function_registry:
            return
        logger.info(f"Clearing the class info an earlier run left of {class_name}")
        for level in ("__classInfo__", "__classInfoConcise__"):
            await self._client.publish(
                f"{self.base_topic}/{class_name}/{level}",
                payload="",
                qos=self.qos,
                retain=True,
            )

    async def _handle_client_info_message(self, topic, json_obj):
        """Handles a client's status message (e.g., going offline)."""
        client_id = topic[: -len(_CLIENT_INFO)]
        if client_id not in self._watched:
            return
        if json_obj.get("status") == "online":
            # the answer to a probe (CL-12)
            self._heard(client_id)
        elif json_obj.get("status") == "offline":
            logger.info(f"Client '{client_id}' went offline, cleaning up resources.")
            await self._client_gone(client_id)

    async def _client_gone(self, client_id):
        """A connection left, or did not show that it is still there"""
        topic = f"{client_id}{_CLIENT_INFO}"
        # what the connection held goes with it (AG-11, INST-7)
        VrpcAdapter._unregister_client(client_id)
        self._is_handling = True
        try:
            for name, known in list(VrpcAdapter._instances.items()):
                if known["is_isolated"] and known["owner"] == client_id:
                    VrpcAdapter._delete(name)
        finally:
            self._is_handling = False
        for class_name in await self._serve_changes():
            await self._publish_class_infos(class_name)
        self._watched.discard(client_id)
        self._unconfirmed.discard(client_id)
        self._answering.pop(client_id, None)
        await self._subscriptions.unsubscribe(self._client, topic)
        self.emit("clientGone", client_id)

    def _is_connection_id(self, sender):
        """<domain>/<mqttClientId>/<secret>: three levels, none empty or a wildcard"""
        if not isinstance(sender, str) or "+" in sender or "#" in sender:
            return False
        levels = sender.split("/")
        return (
            len(levels) == 3
            and levels[0] == self.domain
            and all(levels)
            and levels[2] != "__agentInfo__"
        )

    async def _watch(self, client_id):
        """Subscribes the presence of a connection that holds something here"""
        if client_id in self._watched:
            return
        await self._subscribe([f"{client_id}{_CLIENT_INFO}"])
        self._watched.add(client_id)
        logger.info(f"Tracking lifetime of client: {client_id}")

    def _handle_change(self, kind, data):
        """
        Takes note of what the adapter tells: a class that is registered, an
        instance that is new or gone, whoever made it so. A request deals
        with it before its answer, everything else at once.
        """
        if not self._client:
            # a connection subscribes and announces all there is
            return
        self._changes.append((kind, data))
        if not self._is_handling:
            self._schedule(self._apply_changes)

    async def _apply_changes(self):
        for class_name in await self._serve_changes():
            await self._publish_class_infos(class_name)

    async def _serve_changes(self):
        """
        Subscribes the topics of what is new and unsubscribes those of what
        is gone (INST-5, INST-6). Returns the classes whose class info says
        something else now, which is published once requests can arrive.
        """
        changes, self._changes = self._changes, []
        classes = []
        for kind, data in changes:
            class_name = data["className"]
            if kind == "register":
                entry = VrpcAdapter._function_registry.get(class_name, {})
                await self._subscribe(
                    f"{self.base_topic}/{class_name}/__static__/{function}"
                    for function in entry.get("static_functions", [])
                )
            elif kind == "instanceNew":
                await self._subscribe([self._instance_topic(class_name, data["instance"])])
            else:
                topic = self._instance_topic(class_name, data["instance"])
                await self._subscriptions.unsubscribe(self._client, topic)
            if not data.get("isIsolated") and class_name not in classes:
                classes.append(class_name)
        return classes

    def _handle_vrpc_callback(self, data: dict):
        """
        Sends what the adapter hands on: the result of a promise, what a
        callback or a listener was called with. Code that runs in a thread of
        its own may call them as well.
        """
        topic = data.get("s")
        if not topic:
            topic = data.get("i")
            if not isinstance(topic, str) or not topic.startswith("__e__"):
                return
            topic = topic[5:]
        message = {key: data[key] for key in ("a", "r", "e", "i", "end") if key in data}
        if "r" in message and message["r"] is None:
            del message["r"]
        message["v"] = VRPC_PROTOCOL_VERSION
        try:
            payload = json.dumps(message, allow_nan=False)
        except (TypeError, ValueError) as e:
            what = "result"
            if "a" in message:
                is_event = str(message.get("i")).startswith("__e__")
                what = f"arguments of this {'event' if is_event else 'callback'}"
            error = {"message": f"The {what} cannot be encoded as JSON: {e}"}
            if "a" in message:
                logger.error(f"{error['message']} ({topic})")
                # An undeliverable notice in place of the callback or the
                # event. A receiver of an older protocol would take it for
                # one without arguments, so it gets nothing (CALL-10, EV-22).
                if data.get("version", 0) < 4:
                    return
            notice = {"i": message.get("i"), "e": error, "v": VRPC_PROTOCOL_VERSION}
            payload = json.dumps(notice)

        self._schedule(partial(self._publish, topic, payload))

    def _schedule(self, function):
        """Runs a coroutine function in the loop of the agent, from any thread"""
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if not self._loop or self._loop.is_closed():
            return
        if running is self._loop:
            self._spawn(function())
        else:
            self._loop.call_soon_threadsafe(lambda: self._spawn(function()))

    async def _publish(self, topic, payload):
        if not self._client:
            return
        try:
            await self._client.publish(topic, payload, qos=self.qos)
        except (aiomqtt.MqttError, ValueError) as e:
            logger.warning(f"Could not send to {topic}: {e}")

    def _spawn(self, coroutine):
        """Runs something next to the requests: a loop does not keep its tasks"""
        task = asyncio.ensure_future(coroutine)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    # --- Topics and announcements ---

    def _generate_topics(self):
        """The topics of all requests the agent takes (AG-2)."""
        topics = [f"{self.base_topic}/+/__static__/{function}" for function in _UNLISTED]
        for class_name in VrpcAdapter.get_available_classes():
            entry = VrpcAdapter._function_registry.get(class_name, {})
            for func in entry.get("static_functions", []):
                topics.append(f"{self.base_topic}/{class_name}/__static__/{func}")
        for name, known in VrpcAdapter._instances.items():
            topics.append(self._instance_topic(known["class_name"], name))
        return topics

    def _instance_topic(self, class_name, instance_name):
        return f"{self.base_topic}/{class_name}/{instance_name}/+"

    async def _publish_agent_info(self):
        """Publishes the agent's online status and metadata."""
        payload = self._create_agent_info_payload(status="online")
        await self._client.publish(
            f"{self.base_topic}/__agentInfo__", payload, qos=self.qos, retain=True
        )

    async def _publish_class_infos(self, class_name):
        """Publishes what a class offers, with its meta data and without (AG-7)."""
        entry = VrpcAdapter._function_registry.get(class_name, {})
        concise = {
            "className": class_name,
            "instances": VrpcAdapter.get_available_instances(class_name),
            "memberFunctions": entry.get("member_functions", []),
            "staticFunctions": entry.get("static_functions", []),
            "v": VRPC_PROTOCOL_VERSION,
        }
        full = {**concise, "meta": VrpcAdapter.get_meta_data(class_name)}
        full["v"] = full.pop("v")
        for level, payload in (("__classInfo__", full), ("__classInfoConcise__", concise)):
            await self._client.publish(
                f"{self.base_topic}/{class_name}/{level}",
                json.dumps(payload),
                qos=self.qos,
                retain=True,
            )

    def _create_agent_info_payload(self, status: str) -> str:
        """Creates the JSON payload for the __agentInfo__ topic."""
        return json.dumps(
            {
                "status": status,
                "hostname": platform.node(),
                "version": self.version,
                "v": VRPC_PROTOCOL_VERSION,
            }
        )

    def _generate_agent_name(self) -> str:
        """Generates a default agent name."""
        try:
            username = os.getlogin()
        except OSError:
            username = "user"
        path_id = hashlib.md5(os.getcwd().encode()).hexdigest()[:4]
        return f"{username}-{path_id}@{platform.node()}-{platform.system().lower()}-py"

    def _generate_mqtt_client_id(self) -> str:
        """Generates a predictable and unique MQTT client ID."""
        hash_str = hashlib.md5(f"{self.domain}{self.agent}".encode()).hexdigest()
        return f"va3{hash_str[:20]}"

    def _validate_domain(self, domain):
        """Validates the domain string."""
        if not domain:
            raise ValueError("Domain must be specified")
        if any(c in domain for c in "+/#*"):
            raise ValueError(
                'Domain must NOT contain any of those characters: "+, /, #, *"'
            )

    def _validate_agent(self, agent):
        """Validates the agent string."""
        if agent and any(c in agent for c in "+/#*"):
            raise ValueError(
                'Agent must NOT contain any of those characters: "+, /, #, *"'
            )
