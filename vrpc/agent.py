# vrpc/agent.py

"""VrpcAgent serves what a program registered with VrpcAdapter, over MQTT"""

from __future__ import annotations

import asyncio
import getpass
import json
import logging
import math
import os
import platform
import sys
from argparse import ArgumentParser, BooleanOptionalAction
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from functools import partial
from typing import Any

import aiomqtt
from pyee.asyncio import AsyncIOEventEmitter as EventEmitter

from . import _json
from ._mqtt import (
    KEEPALIVE,
    Backoff,
    Subscriptions,
    connection_options,
    create_hash,
    stop,
)
from ._version import __version__
from .adapter import VrpcAdapter

logger = logging.getLogger(__name__)

VRPC_PROTOCOL_VERSION = 4

_CLIENT_INFO = "/__clientInfo__"
_CREATES = ("__createShared__", "__createIsolated__")
# The functions of the protocol no class info lists: they reach an agent on the
# static topic of any class (AG-2, AG-14)
_UNLISTED = ("__unsubscribe__", "__registrations__", "__end__", "__present__")
# How much of what arises while the broker is away is kept for when it is back
_QUEUE_MAXIMUM = 10000


class VrpcAgent(EventEmitter):
    """
    Serves what a program registered with VrpcAdapter: it connects to an
    MQTT broker, announces the classes, and answers the requests of clients,
    as VrpcAgent.js does.

        agent = VrpcAgent(domain="my-domain", agent="house", broker="mqtt://localhost:1883")
        await agent.serve()

    Events, listened to with on(<event>, <function>):
      connect: the agent serves: it is connected, the broker took its
        subscriptions, and it announced itself
      offline: the broker could not be reached, or the connection is lost;
        once for an outage
      close: a connection to the broker ended, or could not be made
      reconnect: the agent tries its broker again
      error (exception): what kept the agent from its broker, each time; a
        SubscribeError for subscriptions the broker refused or reduced
      clientGone (connection id, info): a connection left that held something
        here; info["clientId"] names who it belonged to, if it said so
      end: the agent was ended
    """

    def __init__(
        self,
        agent: str | None = None,
        domain: str = "vrpc",
        broker: str = "mqtts://broker.hivemq.com:8883",
        username: str | None = None,
        password: str | None = None,
        token: str | None = None,
        version: str = "",
        best_effort: bool = True,
        mqtt_client_id: str | None = None,
        presence_window: float = 90,
        verify_broker: bool = False,
        ca_file: str | None = None,
    ) -> None:
        """
        :param agent: the name clients reach the agent under; one that is
            stable for this installation if not given
        :param domain: what agents and clients share: they see each other
            within a domain and nobody outside it
        :param broker: the URL of the MQTT broker: mqtt, mqtts, ws or wss
        :param token: a token the agent logs in with, as its password
        :param version: the version of your program, which clients see
        :param best_effort: publishes and subscribes at QoS 0; without, at
            QoS 1, which rides out short connection losses at some cost
        :param mqtt_client_id: the id at the broker, derived from domain and
            agent if not given
        :param username: with a password, what the agent logs in with.
            Without a password it logs in as <domain>/<agent>, with a token
            if it has one and else with a password that follows from where it
            runs - no credential a broker can rely on.
        :param verify_broker: with TLS the connection is encrypted, but only
            with this the agent checks who it talks to: the broker needs a
            valid certificate for the host name in its URL, from an authority
            the system trusts
        :param ca_file: trusts the certificates in this file (PEM) instead,
            that of a company's authority, say, or a broker's self-signed one.
            Implies verify_broker.
        :param presence_window: after the agent connected anew, the seconds
            a connection that holds something here has to show that it is
            still there. One that does not is treated as gone, see the
            'clientGone' event; it must fit a client's own reconnect. Only
            connections whose requests say that they answer probes are ever
            judged so, and nobody is probed while the agent stays connected.
            0 checks nothing.
        """
        super().__init__()
        if not domain:
            raise ValueError("The domain must be specified")
        if any(c in domain for c in "+/#*"):
            raise ValueError(
                'The domain must NOT contain any of those characters: "+", "/", "#", "*"'
            )
        if agent == "":
            raise ValueError("The agent must be specified")
        if agent is None:
            agent = self._generate_agent_name()
        if any(c in agent for c in "+/#*"):
            raise ValueError(
                'The agent must NOT contain any of those characters: "+", "/", "#", "*"'
            )
        is_number = isinstance(presence_window, (int, float)) and not isinstance(
            presence_window, bool
        )
        if not is_number or not math.isfinite(presence_window) or presence_window < 0:
            raise ValueError(
                "The presence window must be a number of seconds, 0 or more"
            )

        self.agent = agent
        self.domain = domain
        self.broker = broker
        self.username = username
        self.password = password
        self.token = token
        self.version = version
        self.qos = 0 if best_effort else 1
        self.presence_window = presence_window
        # what the URL names of a login counts, as for mqtt.js
        self._connection, self._url_login = connection_options(
            broker, verify_broker, ca_file
        )

        self.mqtt_client_id = mqtt_client_id or self._generate_mqtt_client_id()
        self.base_topic = f"{self.domain}/{self.agent}"

        self._client: Any = None
        self._loop: Any = None
        # The task that keeps the connection, and those that send something
        self._runner: Any = None
        self._tasks: set[Any] = set()
        self._is_ending = False
        self._is_leaving = False
        self._has_ended = True
        self._unregister = False
        # The connections whose presence the agent subscribes (AG-10), the
        # client ids of those that answer probes, and those that have yet
        # to show that they are there after the agent was away (AG-15)
        self._watched: set[str] = set()
        self._answering: dict[str, Any] = {}
        self._unconfirmed: set[str] = set()
        self._connections = 0
        self._subscriptions = Subscriptions(self.qos, self._report)
        # What the adapter told that changes the topics or the class infos,
        # whether a request is at work that deals with it before its answer,
        # the classes whose class info is due, and how many batches hold
        # them back
        self._changes: list[Any] = []
        self._is_handling = False
        self._due: list[str] = []
        self._held = 0
        # whether this connection announced the agent, the static topics it
        # subscribed per class, and what arose while the broker was away
        self._is_announced = False
        self._static_topics: dict[str, Any] = {}
        self._queued: list[Any] = []

        VrpcAdapter.on_callback(self._handle_vrpc_callback)
        self.on("error", lambda err: logger.debug(f"Agent error: {err}"))

    @staticmethod
    def from_commandline(**defaults: Any) -> VrpcAgent:
        """
        Constructs an agent from the arguments of the command line, which are
        those of vrpc-js and vrpc-hpp.

        :param defaults: what holds where the command line says nothing, by
            the names of the constructor's parameters: domain, agent, token,
            broker, username, password, version, best_effort, verify_broker,
            ca_file
        """
        parser = ArgumentParser(description="VRPC Python Agent", add_help=True)
        parser.add_argument(
            "-a", "--agent", help="Agent name", default=defaults.get("agent")
        )
        parser.add_argument(
            "-d", "--domain", help="Domain name", default=defaults.get("domain", "vrpc")
        )
        parser.add_argument(
            "-t", "--token", help="Access token", default=defaults.get("token")
        )
        parser.add_argument(
            "-b",
            "--broker",
            help="Broker url",
            default=defaults.get("broker", "mqtts://broker.hivemq.com:8883"),
        )
        parser.add_argument(
            "-u", "--username", help="Username", default=defaults.get("username")
        )
        parser.add_argument(
            "-P", "-p", "--password", help="Password", default=defaults.get("password")
        )
        parser.add_argument(
            "--bestEffort",
            dest="best_effort",
            help="Publishes and subscribes at QoS 0 (the default); --no-bestEffort"
            " uses QoS 1, which rides out short connection losses at some cost.",
            action=BooleanOptionalAction,
            default=defaults.get("best_effort", True),
        )
        parser.add_argument(
            "-V",
            "-v",
            "--userVersion",
            dest="version",
            help="User defined agent version. May be checked on the remote side"
            " for compatibility checks.",
            default=defaults.get("version", ""),
        )
        parser.add_argument(
            "--version",
            help="Returns the VRPC version this agent was built with.",
            action="version",
            version=f"v{__version__}",
        )
        parser.add_argument(
            "--verify-broker",
            dest="verify_broker",
            help="Connects only to a broker with a certificate the system trusts.",
            action="store_true",
            default=defaults.get("verify_broker", False),
        )
        parser.add_argument(
            "--ca-file",
            dest="ca_file",
            metavar="<file>",
            help="Trusts the certificates in this file (PEM) instead.",
            default=defaults.get("ca_file"),
        )
        args = parser.parse_args()
        return VrpcAgent(**vars(args))

    async def serve(self) -> None:
        """
        Connects the agent to the broker and serves until end() is called. A
        broker that is not there, or goes away, is tried again and again:
        the 'connect' event tells when the agent serves.
        """
        if self._runner and not self._runner.done():
            raise RuntimeError("The agent serves already")
        self._is_ending = False
        self._is_leaving = False
        self._has_ended = False
        self._loop = asyncio.get_running_loop()
        logger.info(f"Domain : {self.domain}")
        logger.info(f"Agent  : {self.agent}")
        logger.info(f"Broker : {self.broker}")
        logger.info("Connecting to MQTT server...")
        self._runner = asyncio.ensure_future(self._run())
        # what the program registers, makes and deletes while the agent
        # serves is served and announced as what requests make (AG-16)
        listeners = {
            kind: partial(self._handle_change, kind)
            for kind in ("register", "instanceNew", "instanceGone")
        }
        # a registration whose release failed is gone from the book anyway,
        # a greeting that failed leaves its subscription in place
        listeners["releaseFailed"] = partial(self._warn, "Release of registration")
        listeners["greetFailed"] = partial(self._warn, "Greeting of a subscriber to")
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
            if self._is_ending:
                self._emit_end()

    @staticmethod
    def _warn(what, data):
        logger.warning(
            f"{what} {data.get('context')}::{data.get('function')} failed:"
            f" {data.get('error')}"
        )

    async def end(self, unregister: bool = False) -> None:
        """
        Stops the agent: from the call on it executes no request that
        arrives, then announces itself offline and disconnects. serve()
        returns.

        :param unregister: clears what the broker retains of the agent as well
        """
        self._is_ending = True
        self._unregister = unregister
        runner = self._runner
        if not runner:
            # an agent that never served has nothing to end, and is ended
            self.emit("end")
            return
        if not runner.done():
            current = asyncio.current_task()
            if current is not None and runner is current:
                # a function the agent serves ends it: serve() tells
                current.cancel()
                return
            await stop(runner, lambda: self._is_leaving)
        self._emit_end()

    def _emit_end(self):
        """Once for an agent that served, when it is through with its broker"""
        if not self._has_ended:
            self._has_ended = True
            self.emit("end")

    @contextmanager
    def batch(self) -> Iterator[None]:
        """
        Holds the class infos back while a block makes and deletes instances,
        and publishes one per class at its end.

        A serving agent announces every instance the program makes or
        deletes, and a class info lists all instances of its class. What
        happens in one go is announced once per class anyway; a batch does
        the same for work that waits in between - a restore that reads a
        record per instance, say:

            with agent.batch():
                async for record in records:
                    agent.create("Sensor", record.name, record.args)
        """
        self._held += 1
        try:
            yield
        finally:
            self._held -= 1
            if not self._held:
                self._schedule(self._apply_changes)

    def create(
        self,
        class_name: str,
        instance: str | None = None,
        args: Sequence[Any] | None = None,
        is_isolated: bool = False,
    ) -> Any:
        """
        Creates an instance here, announces it, and returns the instance
        itself. One that exists under the name is returned as it is.
        """
        return VrpcAdapter.create(
            class_name=class_name, instance=instance, args=args, is_isolated=is_isolated
        )

    # --- Connection ---

    async def _run(self):
        """Keeps a connection to the broker and serves on it, until cancelled"""
        backoff = Backoff()
        is_offline = False
        while True:
            try:
                async with self._connect() as client:
                    self._client = client
                    try:
                        await self._handle_connect()
                        is_offline = False
                        backoff.restore()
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
                # whatever kept the agent from its broker is told
                self.emit("error", error)
                delay = backoff.failed(error)
                if not is_offline:
                    # once for an outage, however often the broker is tried
                    is_offline = True
                    self.emit("offline")
                self.emit("close")
            except asyncio.CancelledError:
                self.emit("close")
                raise
            finally:
                # the next connection prepares and announces itself afresh
                self._client = None
                self._is_announced = False
            await asyncio.sleep(delay)
            logger.warning(f"Reconnecting to {self.broker}")
            self.emit("reconnect")

    def _connect(self):
        # As vrpc-js does: an agent logs in as itself, with its token or else
        # with a password that follows from where it runs, unless it was
        # given a password of its own
        username, password = self.username, self.password
        if self.token:
            username, password = self.base_topic, self.token
        elif not password:
            username, password = self.base_topic, self._generate_token()
        if self._url_login:
            username, password = self._url_login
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
        # this connection subscribes and announces all there is
        self._changes, self._due = [], []
        topics = self._generate_topics()
        presences = [f"{client_id}{_CLIENT_INFO}" for client_id in self._watched]
        # what an earlier run left behind under the agent's name (AG-12)
        left = [f"{self.base_topic}/+/__classInfoConcise__"]
        await self._subscriptions.subscribe(self._client, topics + presences + left)
        await self._publish_agent_info()
        classes = VrpcAdapter.get_available_classes()
        if classes:
            logger.info(f"Registering classes: {', '.join(classes)}")
        else:
            logger.warning("No classes are registered")
        for class_name in classes:
            await self._publish_class_infos(class_name)
        self._is_announced = True
        logger.info("[OK]")
        self.emit("connect")
        # what the program changed while the connection was prepared, and
        # what arose while the broker was away
        await self._apply_changes()
        queued, self._queued = self._queued, []
        for topic, payload in queued:
            await self._send(topic, payload)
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
            if self._unconfirmed:
                logger.info(
                    f"Checking the presence of {len(self._unconfirmed)}"
                    f" connection(s) within {self.presence_window} s"
                )
            self._spawn(self._check_presence(self._client))

    async def _subscribe(self, topics):
        """
        Subscribes, and returns once the broker answered (AG-1, TR-7). An
        answer that does not come is told and no longer waited for: whether
        the connection is lost shows elsewhere.
        """
        topics = list(topics)
        try:
            await self._subscriptions.subscribe(self._client, topics)
        except aiomqtt.MqttError as error:
            logger.warning(
                f"Could not subscribe to topic(s) '{','.join(topics)}', because: {error}"
            )

    async def _unsubscribe(self, topics):
        topics = list(topics)
        try:
            await self._subscriptions.unsubscribe(self._client, topics)
        except aiomqtt.MqttError as error:
            logger.warning(
                f"Could not unsubscribe from topic: {','.join(topics)} because: {error}"
            )

    async def _send(self, topic, payload, retain=False):
        """Publishes on the connection that is. What fails is told, not raised."""
        try:
            await self._client.publish(topic, payload, qos=self.qos, retain=retain)
        except (aiomqtt.MqttError, ValueError, AttributeError) as error:
            logger.warning(f"Could not publish MQTT message because: {error}")

    def _report(self, error):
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
            logger.info(
                f"Connection {client_id} did not show itself within"
                f" {self.presence_window} s: it is gone"
            )
            await self._client_gone(client_id, self._answering.get(client_id))

    def _heard(self, client_id, answers_as=None):
        """
        A connection the agent watches showed itself: it is there. One that
        answers probes says so in its requests and in its presence, and
        names who it belongs to (CL-12).
        """
        self._unconfirmed.discard(client_id)
        if isinstance(answers_as, str) and answers_as:
            self._answering[client_id] = answers_as

    async def _say_goodbye(self):
        try:
            await asyncio.wait_for(self._publish_goodbye(), 2)
        except asyncio.TimeoutError:
            logger.warning("The broker did not take the agent's goodbye within 2 s")
        except Exception as error:
            logger.warning(f"The agent could not say goodbye: {error}")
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
            if await self._sweep_class_info(
                topic, message.payload, bool(message.retain)
            ):
                return
            try:
                payload = json.loads(message.payload)
            except (ValueError, TypeError):
                logger.warning(f"Ignoring a message that is no JSON on: {topic}")
                return
            tokens = topic.split("/")
            if len(tokens) == 4 and topic.endswith(_CLIENT_INFO):
                # a payload that is no JSON object is nobody's message (TR-5)
                if isinstance(payload, dict):
                    await self._handle_client_info_message(topic, payload)
            elif len(tokens) != 5:
                logger.warning(f"Ignoring message with invalid topic: {topic}")
            elif not isinstance(payload, dict) or not self._is_connection_id(
                payload.get("s")
            ):
                # a request from somebody who is no connection of the domain
                # has no safe place for its answer: nothing is done for it
                # (MSG-2, SEC-2)
                logger.warning(f"Ignoring a request without a valid sender on: {topic}")
            else:
                await self._handle_request(tokens, payload)
        except aiomqtt.MqttError:
            raise
        except Exception as e:
            logger.error(f"Problem while handling incoming message: {e}", exc_info=True)

    async def _sweep_class_info(self, topic, data, is_retained):
        """
        Clears the class info of a class the agent does not offer that the
        broker retained under its name: what an earlier run left behind,
        whatever it holds. One that is routed live comes from an agent that
        runs - the agent's own announcements and clears among them - and
        passes without a word (AG-12). Returns whether the message was a
        class info.
        """
        prefix = f"{self.base_topic}/"
        if not topic.startswith(prefix):
            return False
        tokens = topic[len(prefix) :].split("/")
        if len(tokens) != 2 or tokens[1] not in (
            "__classInfoConcise__",
            "__classInfo__",
        ):
            return False
        class_name = tokens[0]
        if not is_retained or not data or class_name in VrpcAdapter._function_registry:
            return True
        logger.info(f"Clearing the class info of {class_name}, no longer offered")
        for level in ("__classInfo__", "__classInfoConcise__"):
            await self._send(f"{prefix}{class_name}/{level}", "", retain=True)
        return True

    async def _handle_request(self, tokens, json_obj):
        _, _, class_name, instance, method = tokens
        # the topic says what is called, not the payload (MSG-1)
        json_obj["c"] = class_name if instance == "__static__" else instance
        json_obj["f"] = method
        sender = json_obj["s"]
        if method == "__present__" and instance == "__static__":
            # A client of vrpc-js 3.19.0 answers a probe with a request: it
            # is there. Such a client never says in its requests that it
            # answers probes, so it is neither probed nor judged (AG-14).
            if sender in self._watched:
                self._heard(sender)
            await self._answer(sender, json_obj, {"r": True})
            return
        self._is_handling = True
        try:
            must_track = VrpcAdapter._call(json_obj)
        finally:
            self._is_handling = False
        is_done = "e" not in json_obj
        if not is_done and method in _CREATES:
            # a constructor that raised leaves nothing behind
            logger.warning(
                f"Instantiation of {class_name} failed: {json_obj['e'].get('message')}"
            )

        # A new instance takes requests before its creator learns of it, who
        # calls it at once (INST-5). Who holds something here is watched:
        # a subscription, an isolated instance (AG-10), as vrpc-js does also
        # who made a shared one.
        await self._serve_changes()
        if must_track or (is_done and method in _CREATES):
            await self._watch(sender)
        # The class info goes out before the answer: who gets the answer
        # finds a new instance listed, and a deleted one no more
        await self._flush_class_infos()
        # whoever sends a request is there, and one that answers probes says
        # so in every request, naming who it belongs to (CL-12)
        if sender in self._watched:
            self._heard(sender, json_obj.get("p"))

        # the result or the error, the request's id and the agent's version,
        # nothing of the request (MSG-6). What returned nothing has no result.
        answer = {"e": json_obj["e"]} if not is_done else {}
        if is_done and json_obj.get("r") is not None:
            answer["r"] = json_obj["r"]
        await self._answer(sender, json_obj, answer)

    async def _answer(self, sender, request, answer):
        if "i" in request:
            answer["i"] = request["i"]
        answer["v"] = VRPC_PROTOCOL_VERSION
        await self._send(sender, VrpcAdapter._encode(answer))

    async def _handle_client_info_message(self, topic, json_obj):
        """The presence of a connection: it is gone, or it answers a probe"""
        client_id = topic[: -len(_CLIENT_INFO)]
        status = json_obj.get("status")
        if status == "offline":
            logger.info(f"Client '{client_id}' went offline, cleaning up resources.")
            await self._client_gone(client_id, json_obj.get("clientId"))
        elif status == "online" and client_id in self._watched:
            # the answer to a probe (CL-12)
            self._heard(client_id, json_obj.get("clientId"))

    async def _client_gone(self, client_id, belongs_to=None):
        """
        A connection is gone, as its will says or, after the agent was away,
        its silence

        :param belongs_to: the client id it named, shared by all connections
            of one identity
        """
        # what the connection held goes with it (AG-11, INST-7)
        VrpcAdapter._unregister_client(client_id)
        self._is_handling = True
        try:
            for name, known in list(VrpcAdapter._instances.items()):
                if known["is_isolated"] and known["owner"] == client_id:
                    VrpcAdapter._delete(name)
        finally:
            self._is_handling = False
        await self._apply_changes()
        # A connection id is kept across reconnects: whatever the connection
        # holds after it comes back is watched afresh
        was_watched = client_id in self._watched
        self._watched.discard(client_id)
        self._unconfirmed.discard(client_id)
        self._answering.pop(client_id, None)
        if was_watched and self._client:
            await self._unsubscribe([f"{client_id}{_CLIENT_INFO}"])
        if not isinstance(belongs_to, str) or not belongs_to:
            belongs_to = None
        self.emit("clientGone", client_id, {"clientId": belongs_to})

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
        self._watched.add(client_id)
        await self._subscribe([f"{client_id}{_CLIENT_INFO}"])
        logger.debug(f"Tracking lifetime of client: {client_id}")

    def _handle_change(self, kind, data):
        """
        Takes note of what the adapter tells: a class that is registered, an
        instance that is new or gone, whoever made it so. A request deals
        with it before its answer, everything else at once - once the
        connection is announced, and no batch holds it back.
        """
        if not self._client:
            # a connection subscribes and announces all there is
            return
        self._changes.append((kind, data))
        if self._is_announced and not self._is_handling:
            self._schedule(self._apply_changes)

    async def _apply_changes(self):
        try:
            await self._serve_changes()
            await self._flush_class_infos()
        except aiomqtt.MqttError:
            pass
        except Exception as error:
            logger.error(f"Problem while announcing a change: {error}", exc_info=True)

    async def _serve_changes(self):
        """
        Subscribes the topics of what is new and unsubscribes those of what
        is gone (INST-5, INST-6, AG-16), and notes the classes whose class
        info says something else now: it is due once requests can arrive.
        """
        if not self._client or not self._is_announced:
            return
        changes, self._changes = self._changes, []
        for kind, data in changes:
            class_name = data["className"]
            if kind == "register":
                # a class that is offered anew may offer other functions
                held = self._static_topics.get(class_name, set())
                topics = self._topics_of(class_name)
                self._static_topics[class_name] = topics
                await self._subscribe(sorted(topics - held))
                if held - topics:
                    await self._unsubscribe(sorted(held - topics))
            elif kind == "instanceNew":
                await self._subscribe(
                    [self._instance_topic(class_name, data["instance"])]
                )
            else:
                await self._unsubscribe(
                    [self._instance_topic(class_name, data["instance"])]
                )
            if not data.get("isIsolated") and class_name not in self._due:
                self._due.append(class_name)

    async def _flush_class_infos(self):
        """Publishes the class infos that are due, unless a batch holds them back"""
        if self._held or not self._client or not self._is_announced:
            return
        due, self._due = self._due, []
        for class_name in due:
            if class_name in VrpcAdapter._function_registry:
                await self._publish_class_infos(class_name)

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
            payload = _json.dumps(message)
        except (TypeError, ValueError) as e:
            what = "result"
            if "a" in message:
                is_event = str(message.get("i")).startswith("__e__")
                what = f"arguments of this {'event' if is_event else 'callback'}"
                sent = "an event" if is_event else "a callback"
                logger.warning(
                    f"The arguments of {sent} to {topic} cannot be encoded as JSON: {e}"
                )
                # An undeliverable notice in place of the callback or the
                # event. A receiver of an older protocol would take it for
                # one without arguments, so it gets nothing (CALL-10, EV-22).
                if data.get("version", 0) < 4:
                    return
            error = {"message": f"The {what} cannot be encoded as JSON: {e}"}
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
        """
        Sends what is no answer to a request. What arises while the broker
        is away follows once it is back, as far as it is kept.
        """
        if not self._client:
            if self._is_ending:
                return
            if len(self._queued) >= _QUEUE_MAXIMUM:
                del self._queued[0]
            self._queued.append((topic, payload))
            return
        await self._send(topic, payload)

    def _spawn(self, coroutine):
        """Runs something next to the requests: a loop does not keep its tasks"""
        task = asyncio.ensure_future(coroutine)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    # --- Topics and announcements ---

    def _generate_topics(self):
        """The topics of all requests the agent takes (AG-2)."""
        topics = [
            f"{self.base_topic}/+/__static__/{function}" for function in _UNLISTED
        ]
        self._static_topics = {}
        for class_name in VrpcAdapter.get_available_classes():
            self._static_topics[class_name] = self._topics_of(class_name)
            topics += sorted(self._static_topics[class_name])
        for name, known in VrpcAdapter._instances.items():
            topics.append(self._instance_topic(known["class_name"], name))
        return topics

    def _topics_of(self, class_name):
        """The request topics of a class: one per static function it lists"""
        entry = VrpcAdapter._function_registry.get(class_name, {})
        return {
            f"{self.base_topic}/{class_name}/__static__/{function}"
            for function in entry.get("static_functions", [])
        }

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
        for level, payload in (
            ("__classInfo__", full),
            ("__classInfoConcise__", concise),
        ):
            try:
                payload = _json.dumps(payload)
            except (TypeError, ValueError) as error:
                # meta data somebody declared that JSON cannot carry
                logger.error(f"Problem during publishing class info: {error}")
                continue
            await self._client.publish(
                f"{self.base_topic}/{class_name}/{level}",
                payload,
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

    @staticmethod
    def _user():
        """Who runs the program, as the system has it"""
        try:
            import pwd

            return pwd.getpwuid(os.getuid()).pw_name
        except Exception:
            pass
        try:
            return getpass.getuser()
        except Exception:
            return "user"

    def _generate_agent_name(self) -> str:
        """
        The name of an agent nobody named:
        <user>-<installation id>@<hostname>-<platform>-py. The installation
        id stands for where this vrpc is installed: the same however and from
        wherever the agent is started, different for every installation of a
        user on a host.
        """
        installed = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        return (
            f"{self._user()}-{create_hash(installed, 4)}"
            f"@{platform.node()}-{sys.platform}-py"
        )

    def _generate_mqtt_client_id(self) -> str:
        """
        Follows from domain and agent as in vrpc-js, so that a second agent
        of the same name takes over the session of the first, whatever
        language either is written in (TOP-2)
        """
        return f"va3{create_hash(self.domain + self.agent)}"

    def _generate_token(self) -> str:
        """A password that follows from where the agent runs"""
        facts = [
            self.domain,
            self.agent,
            self._user(),
            os.getcwd(),
            platform.machine(),
            os.path.expanduser("~"),
            platform.node(),
            sys.platform,
            platform.release(),
            platform.system(),
        ]
        return create_hash("".join(facts))
