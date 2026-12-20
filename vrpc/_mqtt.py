# vrpc/_mqtt.py

import asyncio
from urllib.parse import urlparse

import aiomqtt
from aiomqtt.exceptions import MqttConnectError

# How long an agent or a client waits before it tries its broker again, in
# seconds. One the broker refused waits twice as long each time, up to the
# maximum: it knocks less and less often, not once a second.
RECONNECT_PERIOD = 1
RECONNECT_MAXIMUM = 30

# How often a connection shows the broker that it is alive, in seconds
KEEPALIVE = 30


def connection_options(broker):
    """
    What aiomqtt needs to know of a broker's URL: mqtt://<host>[:<port>], or
    mqtts://<host>[:<port>] for TLS
    """
    try:
        url = urlparse(broker)
        port = url.port
    except (ValueError, AttributeError, TypeError):
        url, port = None, None
    if not url or url.scheme not in ("mqtt", "mqtts") or not url.hostname:
        raise ValueError(
            f"Not the URL of a broker: {broker}, mqtt://<host>[:<port>] or"
            " mqtts://<host>[:<port>] is"
        )
    is_tls = url.scheme == "mqtts"
    return {
        "hostname": url.hostname,
        "port": port or (8883 if is_tls else 1883),
        "tls_params": aiomqtt.TLSParameters() if is_tls else None,
    }


def is_refusal(error):
    """Whether the broker was there and did not want the connection"""
    return isinstance(error, MqttConnectError)


def next_delay(delay, error):
    """How long to wait before the attempt after the one that failed so"""
    if is_refusal(error):
        return min(delay * 2, RECONNECT_MAXIMUM)
    return RECONNECT_PERIOD


def is_refused(code):
    """Whether a broker's answer to a subscription says that it refused it"""
    is_failure = getattr(code, "is_failure", None)
    return bool(is_failure) if is_failure is not None else code >= 0x80


class SubscribeError(Exception):
    """The broker refused subscriptions: until it grants them, what goes to their topics is lost"""

    def __init__(self, topics):
        super().__init__(f"The broker refused to subscribe: {', '.join(topics)}")
        self.topics = topics


class Subscriptions:
    """
    Subscribes for an agent or a client. What the broker refuses is told, and
    tried again with a growing delay until the broker grants it: one that
    asks an authorization service may refuse everything while that service
    is away (protocol, TR-7).
    """

    def __init__(self, qos, report):
        """
        :param report: is told a SubscribeError for what the broker refused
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
            self._report(SubscribeError(refused))
            if not self._task or self._task.done():
                self._task = asyncio.ensure_future(self._retry(client))
        return refused

    async def unsubscribe(self, client, topic):
        """A topic nobody wants any more is not tried again either"""
        self.refused.discard(topic)
        self.topics.discard(topic)
        await client.unsubscribe(topic)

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
            await asyncio.sleep(delay)
            delay = min(delay * 2, RECONNECT_MAXIMUM)
            topics = sorted(self.refused)
            if not topics or self._client is not client:
                return
            try:
                codes = await client.subscribe([(topic, self.qos) for topic in topics])
            except aiomqtt.MqttError:
                return
            self.refused -= {
                topic for topic, code in zip(topics, codes) if not is_refused(code)
            }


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
