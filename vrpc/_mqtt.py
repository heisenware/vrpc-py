# vrpc/_mqtt.py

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
