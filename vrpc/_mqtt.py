# vrpc/_mqtt.py

import asyncio
import json
import logging
import ssl
from urllib.parse import unquote, urlparse

import aiomqtt
from aiomqtt.exceptions import MqttConnectError

# How long an agent or a client waits before it tries its broker again, in
# seconds. One the broker refused waits twice as long each time, up to the
# maximum: it knocks less and less often, not once a second.
RECONNECT_PERIOD = 1
RECONNECT_MAXIMUM = 30

# How often a connection shows the broker that it is alive, in seconds
KEEPALIVE = 30


logger = logging.getLogger("vrpc")


def create_hash(text, length=20):
    """
    The hash vrpc-js derives names from, so that the same input gives the
    same name in every language: the MQTT client id of an agent follows from
    its domain and its name. Two DJB2 hashes with different seeds, in
    hexadecimal.
    """
    hashes = [5381, 52711]
    # as JavaScript counts the characters of a string
    units = text.encode("utf-16-le", "surrogatepass")
    for at in range(0, len(units), 2):
        unit = units[at] | units[at + 1] << 8
        hashes = [(value * 33 ^ unit) & 0xFFFFFFFF for value in hashes]
    return "".join(f"{value:08x}" for value in hashes)[:length]


# The schemes of a broker's URL, as mqtt.js has them: (TLS, websockets, port)
_SCHEMES = {
    "mqtt": (False, False, 1883),
    "tcp": (False, False, 1883),
    "mqtts": (True, False, 8883),
    "ssl": (True, False, 8883),
    "tls": (True, False, 8883),
    "ws": (False, True, 80),
    "wss": (True, True, 443),
}


def connection_options(broker, verify_broker=False, ca_file=None):
    """
    What aiomqtt needs to know of a broker's URL,
    <scheme>://[<user>[:<password>]@]<host>[:<port>][/<path>]: mqtt (or tcp),
    mqtts (or ssl, tls) for TLS, ws and wss for MQTT over websockets.

    With TLS the connection is encrypted, but nobody checks who it goes to
    unless told so, as in vrpc-js and vrpc-hpp:

    :param verify_broker: the broker needs a valid certificate for the host
        name in its URL, from an authority the system trusts
    :param ca_file: trusts the certificates in this file (PEM) instead, that
        of a company's authority, say, or a broker's self-signed one.
        Implies verify_broker.
    :returns: the options, and the login the URL names: (username, password)
        or None
    """
    try:
        url = urlparse(broker)
        port = url.port
    except (ValueError, AttributeError, TypeError):
        url, port = None, None
    if not url or url.scheme not in _SCHEMES or not url.hostname:
        raise ValueError(
            f"Not the URL of a broker: {broker}, <scheme>://<host>[:<port>] is,"
            f" with one of the schemes {', '.join(_SCHEMES)}"
        )
    is_tls, is_websocket, default_port = _SCHEMES[url.scheme]
    context = None
    if is_tls and (verify_broker or ca_file):
        context = ssl.create_default_context(cafile=ca_file or None)
    elif is_tls:
        logger.warning(
            f"The connection to {url.hostname} is encrypted, but nobody checks"
            " who it goes to: see verify_broker and ca_file"
        )
        context = ssl.create_default_context()
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
    elif verify_broker or ca_file:
        logger.warning(
            f"The connection to {url.hostname} is not encrypted: there is no"
            " certificate to verify"
        )
    options = {
        "hostname": url.hostname,
        "port": port or default_port,
        "tls_context": context,
    }
    if is_websocket:
        path = url.path or "/"
        options["transport"] = "websockets"
        options["websocket_path"] = f"{path}?{url.query}" if url.query else path
    login = None
    if url.username:
        login = (unquote(url.username), unquote(url.password) if url.password else None)
    return options, login


def is_refusal(error):
    """Whether the broker was there and did not want the connection"""
    return isinstance(error, MqttConnectError)


class Backoff:
    """
    How long to wait before the broker is tried again. One that refuses the
    connection (bad credentials, not authorized) is asked less and less
    often: every refusal doubles the wait up to the maximum, and it stays so
    until a connection stands. Whatever else keeps a connection from being
    made changes nothing.
    """

    def __init__(self):
        self.restore()

    def restore(self):
        """A connection stands, or there are new credentials to try"""
        self.period = RECONNECT_PERIOD
        self._next = RECONNECT_PERIOD

    def failed(self, error):
        """Takes what kept the connection from being made, returns the wait"""
        if is_refusal(error):
            self.period = self._next
            self._next = min(self._next * 2, RECONNECT_MAXIMUM)
        return self.period


def is_refused(code):
    """Whether a broker's answer to a subscription says that it refused it"""
    is_failure = getattr(code, "is_failure", None)
    return bool(is_failure) if is_failure is not None else code >= 0x80


def _granted(code):
    return getattr(code, "value", code)


class SubscribeError(Exception):
    """
    The broker did not take subscriptions as they were asked for.

    code 'SUBSCRIBE_FAILED': it refused the `topics`. Until it grants them,
    what goes to them is lost; they are tried again.
    code 'SUBSCRIBE_REDUCED_QOS': it grants the `topics` at a lower QoS.
    """

    def __init__(self, message, code, topics, qos):
        super().__init__(message)
        self.code = code
        self.topics = topics
        self.subscribe_options = {"qos": qos}


class Subscriptions:
    """
    Subscribes for an agent or a client. What the broker refuses is told, and
    tried again with a growing delay until the broker grants it: one that
    asks an authorization service may refuse everything while that service
    is away (protocol, TR-7).
    """

    def __init__(self, qos, report):
        """
        :param report: is told a SubscribeError for what the broker refused,
            and for what it granted at a lower QoS
        """
        self.qos = qos
        self.refused = set()
        # what the connection subscribed, whether granted or not
        self.topics = set()
        self._report = report
        self._client = None
        self._task = None

    async def subscribe(self, client, topics):
        """Returns once the broker answered, with the topics it refused"""
        topics = list(topics)
        if client is not self._client:
            # another connection: it subscribes afresh
            self.stop()
            self._client = client
        if not topics:
            return []
        self.topics |= set(topics)
        codes = await client.subscribe([(topic, self.qos) for topic in topics])
        refused = [topic for topic, code in zip(topics, codes) if is_refused(code)]
        self.refused -= set(topics) - set(refused)
        if refused:
            self.refused |= set(refused)
            message = (
                f"Could not subscribe all {len(topics)} topic(s) but got error"
                f" qos=128 on following {len(refused)} topic(s): {','.join(refused)}"
            )
            logger.error(message)
            self._report(SubscribeError(message, "SUBSCRIBE_FAILED", refused, self.qos))
            if not self._task or self._task.done():
                self._task = asyncio.ensure_future(self._retry(client))
        reduced = [
            {"topic": topic, "qos": _granted(code)}
            for topic, code in zip(topics, codes)
            if not is_refused(code) and _granted(code) < self.qos
        ]
        if reduced:
            message = (
                f"Could not subscribe all {len(topics)} topic(s) at desired"
                f" qos={self.qos} but got reduced qos on following {len(reduced)}"
                f" topic(s): {json.dumps(reduced, separators=(',', ':'))}"
            )
            logger.warning(message)
            self._report(
                SubscribeError(
                    message,
                    "SUBSCRIBE_REDUCED_QOS",
                    [entry["topic"] for entry in reduced],
                    self.qos,
                )
            )
        return refused

    async def unsubscribe(self, client, topic):
        """A topic nobody wants any more is not tried again either"""
        topics = [topic] if isinstance(topic, str) else list(topic)
        self.refused -= set(topics)
        self.topics -= set(topics)
        if topics:
            await client.unsubscribe(topics)

    async def release(self, client, timeout=2):
        """
        Unsubscribes everything, before a connection is closed: once the
        broker answered, nothing arrives any more. A connection that is
        closed with something unread is cut instead, and the broker drops
        what it has not taken of it yet - the last answer, the goodbye.
        """
        topics = sorted(self.topics)
        self.stop()
        if topics:
            try:
                await asyncio.wait_for(client.unsubscribe(topics), timeout)
            except (aiomqtt.MqttError, asyncio.TimeoutError):
                pass

    def stop(self):
        self.refused = set()
        self.topics = set()
        if self._task and not self._task.done():
            self._task.cancel()
        self._task = None

    async def _retry(self, client):
        delay = RECONNECT_PERIOD
        while self.refused and self._client is client:
            topics = sorted(self.refused)
            logger.warning(
                f"Retrying {len(topics)} refused subscription(s) in {delay} s:"
                f" {','.join(topics)}"
            )
            await asyncio.sleep(delay)
            delay = min(delay * 2, RECONNECT_MAXIMUM)
            # what was refused when the wait began and is still wanted
            topics = [topic for topic in topics if topic in self.refused]
            if not topics or self._client is not client:
                continue
            try:
                # (a refusal is told again, a grant ends the retries)
                await self.subscribe(client, topics)
            except aiomqtt.MqttError:
                return


async def stop(runner, is_leaving):
    """
    Cancels the task that keeps a connection, and returns once it is done.

    Before Python 3.12 a cancellation gets lost when it arrives just as what
    the task waits for completes: it is repeated until the task says goodbye.
    A goodbye that does not come to an end is cut short.

    :param is_leaving: whether the task took the cancellation and says goodbye
    """
    loop = asyncio.get_running_loop()
    leaving_since = None
    while not runner.done():
        if not is_leaving():
            runner.cancel()
        elif leaving_since is None:
            leaving_since = loop.time()
        elif loop.time() - leaving_since > 6:
            runner.cancel()
        await asyncio.wait({runner}, timeout=0.2)
