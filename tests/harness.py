"""
Starts a broker and agents as processes of their own, and talks to them in
plain MQTT: what the tests check is what is on the wire, not what the library
under test makes of it. Nothing here imports that library.
"""

import asyncio
import base64
import hashlib
import itertools
import json
import os
import secrets
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from functools import lru_cache, partial
from pathlib import Path

import paho.mqtt.client as mqtt

ROOT = Path(__file__).resolve().parent.parent
AGENT = ROOT / "tests" / "agent" / "agent.py"
BROKER_IMAGE = "eclipse-mosquitto:2.0.22"

# The protocol version the agent of the library under test speaks, and the
# connections of the harness with it; and the version its client speaks
PROTOCOL = 4
CLIENT_PROTOCOL = 4

# Marks the containers of this run, to remove what an interrupted one left
LABEL = f"vrpc-py-test-{os.getpid()}"

# Everything that runs, to end it even when a test failed half way
running = set()


class Timeout(AssertionError):
    """What was waited for did not happen"""


def until(check, what, timeout=10.0):
    """Returns what check() returns once that is truthy"""
    end = time.monotonic() + timeout
    while True:
        value = check()
        if value:
            return value
        if time.monotonic() > end:
            raise Timeout(f"Waited {timeout} s for {what}")
        time.sleep(0.01)


async def in_thread(function, *args, **options):
    """
    Runs what waits, for tests that share their event loop with what they
    test: that has to go on meanwhile
    """
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, partial(function, *args, **options))


async def eventually(check, what, timeout=10.0):
    """As until(), for tests that share their event loop with what they test"""
    end = time.monotonic() + timeout
    while True:
        value = check()
        if value:
            return value
        if time.monotonic() > end:
            raise Timeout(f"Waited {timeout} s for {what}")
        await asyncio.sleep(0.01)


_names = itertools.count(1)


def unique(prefix="it"):
    """A name no other test of this run uses"""
    return f"{prefix}{next(_names)}"


class Heard:
    """A function that remembers what it was called with"""

    def __init__(self):
        self.calls = []

    def __call__(self, *args):
        self.calls.append(list(args))

    async def times(self, count):
        await eventually(lambda: len(self.calls) >= count, f"{count} calls", 5)
        return self.calls


def free_port():
    with socket.socket() as server:
        server.bind(("127.0.0.1", 0))
        return server.getsockname()[1]


def error_message(answer):
    """The message of an answer's error: agents send an object, older ones a string"""
    error = answer.get("e")
    if error is None:
        return None
    return error["message"] if isinstance(error, dict) else error


def end_all():
    for it in list(running):
        it.end()
    if shutil.which("docker"):
        ids = subprocess.run(
            ["docker", "ps", "-q", "--filter", f"label={LABEL}"],
            capture_output=True,
            text=True,
        ).stdout.split()
        if ids:
            subprocess.run(["docker", "rm", "-f", *ids], capture_output=True)


class Process:
    """A program that runs next to the tests, and what it printed"""

    def __init__(self, command, env=None, cwd=ROOT):
        self.log = ""
        self._process = subprocess.Popen(
            [str(part) for part in command],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            stdin=subprocess.PIPE,
            cwd=cwd,
            env={**os.environ, "PYTHONUNBUFFERED": "1", **(env or {})},
        )
        running.add(self)
        self._reader = threading.Thread(target=self._read, daemon=True)
        self._reader.start()

    def _read(self):
        for line in iter(self._process.stdout.readline, b""):
            self.log += line.decode(errors="replace")

    @property
    def is_running(self):
        return self._process.poll() is None

    def tell(self, line):
        """Writes a line to its standard input"""
        self._process.stdin.write(line.encode() + b"\n")
        self._process.stdin.flush()

    def signal(self, number):
        self._process.send_signal(number)

    def wait(self, timeout=10.0):
        """Returns its exit code, negative for the signal that ended it"""
        try:
            code = self._process.wait(timeout)
        except subprocess.TimeoutExpired:
            raise Timeout(f"Waited {timeout} s for a process to end:\n{self.log}")
        self._reader.join(1)
        running.discard(self)
        return code

    def kill(self):
        """Ends it without a word, as after a power failure"""
        if self.is_running:
            self._process.kill()
        return self.wait()

    def end(self):
        self.kill()
        for stream in (self._process.stdin, self._process.stdout):
            stream.close()


@lru_cache(maxsize=None)
def installed_mosquitto():
    """
    The mosquitto installed here, if it may read a configuration of these
    tests. From Ubuntu 26.04 on AppArmor lets the one of the distribution
    read /etc/mosquitto and nothing else: there, as where none is installed,
    the broker runs in Docker.
    """
    mosquitto = shutil.which("mosquitto")
    if not mosquitto:
        return None
    with tempfile.TemporaryDirectory(prefix="vrpc-broker-") as directory:
        # what it reads and refuses, so that it ends at once either way
        probe = Path(directory) / "probe.conf"
        probe.write_text("vrpc_probe\n")
        try:
            said = subprocess.run(
                [mosquitto, "-c", str(probe)],
                capture_output=True,
                text=True,
                timeout=10,
            )
        except subprocess.TimeoutExpired:
            return mosquitto
    if "Unable to open config file" in said.stdout + said.stderr:
        return None
    return mosquitto


class Broker:
    """A mosquitto, the installed one or else one in Docker"""

    def __init__(self, users=None, tls=False, ws=False):
        """
        :param users: passwords by name; without, anybody may in
        :param tls: listens with TLS as well, at tls_url, with a certificate
            it signed itself for the name localhost: the file `certificate`
        :param ws: listens for MQTT over websockets as well, at ws_url
        """
        self.port = free_port()
        self.url = f"mqtt://127.0.0.1:{self.port}"
        self.ws_port = free_port() if ws else None
        self.ws_url = f"ws://127.0.0.1:{self.ws_port}" if ws else None
        self.tls_port = free_port() if tls else None
        self.tls_url = f"mqtts://localhost:{self.tls_port}" if tls else None
        # the same listener by a name its certificate is not made out for
        self.tls_url_by_address = f"mqtts://127.0.0.1:{self.tls_port}" if tls else None
        self._dir = Path(tempfile.mkdtemp(prefix="vrpc-broker-"))
        self.certificate = str(self._dir / "cert.pem") if tls else None
        self._local = installed_mosquitto()
        if not self._local and not shutil.which("docker"):
            raise RuntimeError(
                "These tests need a broker: Docker, or a mosquitto that may read"
                " a configuration outside /etc/mosquitto"
                if shutil.which("mosquitto")
                else "These tests need a broker: mosquitto or Docker"
            )
        self._process = None
        if tls:
            self._certify()
        self._configure(users)

    @classmethod
    def start_new(cls, users=None, tls=False, ws=False):
        broker = cls(users, tls, ws)
        broker.start()
        return broker

    def _certify(self):
        if not shutil.which("openssl"):
            raise RuntimeError("These tests need openssl, for a certificate")
        made = subprocess.run(
            ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2"]
            + ["-keyout", str(self._dir / "key.pem"), "-out", self.certificate]
            + ["-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost"],
            capture_output=True,
            text=True,
        )
        if made.returncode != 0:
            raise RuntimeError(f"openssl made no certificate:\n{made.stderr}")

    def _configure(self, users):
        def in_broker(file):
            return self._dir / file if self._local else f"/mosquitto/config/{file}"

        lines = [f"listener {self.port} 127.0.0.1" if self._local else "listener 1883"]
        if users:
            entries = []
            for name, password in users.items():
                salt = secrets.token_bytes(12)
                digest = hashlib.pbkdf2_hmac("sha512", password.encode(), salt, 101, 64)
                encoded = [base64.b64encode(part).decode() for part in (salt, digest)]
                entries.append(f"{name}:$7$101${encoded[0]}${encoded[1]}\n")
            (self._dir / "users").write_text("".join(entries))
            (self._dir / "users").chmod(0o600)
            lines += ["allow_anonymous false", f"password_file {in_broker('users')}"]
        else:
            lines.append("allow_anonymous true")
        if self.tls_port:
            lines += [
                f"listener {self.tls_port} 127.0.0.1"
                if self._local
                else "listener 8883",
                f"certfile {in_broker('cert.pem')}",
                f"keyfile {in_broker('key.pem')}",
            ]
        if self.ws_port:
            lines += [
                f"listener {self.ws_port} 127.0.0.1"
                if self._local
                else "listener 9001",
                "protocol websockets",
            ]
        if self._local and os.getuid() == 0:
            # it would give up root, and with it the files of this run
            lines.append("user root")
        (self._dir / "mosquitto.conf").write_text("\n".join(lines) + "\n")

    def start(self):
        if self._local:
            command = [self._local, "-c", self._dir / "mosquitto.conf"]
            self._name = None
        else:
            self._name = f"vrpc-broker-{secrets.token_hex(4)}"
            command = ["docker", "run", "--rm", "--name", self._name]
            command += ["--label", LABEL, "-u", f"{os.getuid()}:{os.getgid()}"]
            command += ["-v", f"{self._dir}:/mosquitto/config:ro"]
            command += ["-p", f"127.0.0.1:{self.port}:1883"]
            if self.tls_port:
                command += ["-p", f"127.0.0.1:{self.tls_port}:8883"]
            if self.ws_port:
                command += ["-p", f"127.0.0.1:{self.ws_port}:9001"]
            command.append(BROKER_IMAGE)
        self._process = Process(command)
        try:
            until(
                lambda: " running" in self._process.log or not self._process.is_running,
                "the broker",
                60,
            )
            if not self._process.is_running:
                raise Timeout("The broker ended")
        except Timeout as error:
            raise RuntimeError(f"{error}, it said:\n{self._process.log}")
        running.add(self)

    def kill(self):
        """Ends without a word: no will is published, nothing is kept"""
        if self._name:
            subprocess.run(["docker", "kill", self._name], capture_output=True)
            self._process.wait(20)
        else:
            self._process.kill()
        self._process.end()
        self._process = None
        running.discard(self)

    def end(self):
        if self._process:
            self.kill()
        shutil.rmtree(self._dir, ignore_errors=True)


# The broker's side of MQTT 3.1.1, as far as FakeBroker needs it

CONNECT, CONNACK, PUBLISH, PUBACK = 1, 2, 3, 4
SUBSCRIBE, SUBACK, UNSUBSCRIBE, UNSUBACK = 8, 9, 10, 11
PINGREQ, PINGRESP, DISCONNECT = 12, 13, 14
_NAMES = {
    CONNECT: "connect",
    PUBLISH: "publish",
    PUBACK: "puback",
    SUBSCRIBE: "subscribe",
    UNSUBSCRIBE: "unsubscribe",
    PINGREQ: "pingreq",
    DISCONNECT: "disconnect",
}


def _length(count):
    out = bytearray()
    while True:
        byte, count = count % 128, count // 128
        out.append(byte | 0x80 if count else byte)
        if not count:
            return bytes(out)


def _packet(kind, flags, body=b""):
    return bytes([kind << 4 | flags]) + _length(len(body)) + body


def _text(value):
    data = value.encode()
    return struct.pack("!H", len(data)) + data


class _Fields:
    def __init__(self, data):
        self._data = data
        self._at = 0

    def byte(self):
        self._at += 1
        return self._data[self._at - 1]

    def number(self):
        self._at += 2
        return struct.unpack("!H", self._data[self._at - 2 : self._at])[0]

    def data(self):
        size = self.number()
        self._at += size
        return self._data[self._at - size : self._at]

    def text(self):
        return self.data().decode()

    def rest(self):
        return self._data[self._at :]

    @property
    def is_empty(self):
        return self._at >= len(self._data)


def _parse(first, body):
    kind, flags = first >> 4, first & 0x0F
    packet = {"cmd": _NAMES.get(kind, str(kind))}
    fields = _Fields(body)
    if kind == CONNECT:
        packet["protocol"], packet["level"] = fields.text(), fields.byte()
        connect = fields.byte()
        packet["keepalive"] = fields.number()
        packet["clean"] = bool(connect & 0x02)
        packet["client_id"] = fields.text()
        packet["will"] = None
        if connect & 0x04:
            packet["will"] = {
                "topic": fields.text(),
                "text": fields.data().decode(),
                "qos": connect >> 3 & 3,
                "retain": bool(connect & 0x20),
            }
            packet["will"]["json"] = json.loads(packet["will"]["text"])
        packet["username"] = fields.text() if connect & 0x80 else None
        packet["password"] = fields.text() if connect & 0x40 else None
    elif kind == PUBLISH:
        packet["topic"] = fields.text()
        packet["qos"], packet["retain"] = flags >> 1 & 3, bool(flags & 1)
        packet["mid"] = fields.number() if packet["qos"] else None
        packet["text"] = fields.rest().decode(errors="replace")
        try:
            packet["json"] = json.loads(packet["text"]) if packet["text"] else None
        except ValueError:
            packet["json"] = None
    elif kind in (SUBSCRIBE, UNSUBSCRIBE):
        packet["mid"] = fields.number()
        packet["topics"], packet["qos"] = [], []
        while not fields.is_empty:
            packet["topics"].append(fields.text())
            if kind == SUBSCRIBE:
                packet["qos"].append(fields.byte())
    elif kind == PUBACK:
        packet["mid"] = fields.number()
    return packet


class FakeBroker:
    """
    Stands in for a broker and for everybody else towards a single peer, to
    see what that peer sends to the broker itself: how it connects, what it
    subscribes, and in which order
    """

    def __init__(self, is_patient=False, is_mute=False, code=0):
        """
        :param is_patient: grants subscriptions only when told, see grant()
        :param is_mute: takes connections and says nothing
        :param code: how it answers a connect, 0 accepts
        """
        self.is_patient = is_patient
        self.is_mute = is_mute
        self.code = code
        # Which subscriptions are refused, and which are granted at QoS 0
        # whatever was asked for
        self.refuses = lambda topic: False
        self.reduces = lambda topic: False
        # When the peer connected, oldest first
        self.connections = []
        self._received = []
        self._sockets = []
        self._socket = None
        self._lock = threading.Lock()
        self._server = socket.create_server(("127.0.0.1", 0))
        self.port = self._server.getsockname()[1]
        self.url = f"mqtt://127.0.0.1:{self.port}"
        running.add(self)
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                peer, _ = self._server.accept()
            except OSError:
                return
            self._socket = peer
            self._sockets.append(peer)
            self.connections.append(time.monotonic())
            threading.Thread(
                target=self._serve, args=(peer, len(self.connections)), daemon=True
            ).start()

    def _serve(self, peer, connection):
        def read(count):
            data = b""
            while len(data) < count:
                chunk = peer.recv(count - len(data))
                if not chunk:
                    raise ConnectionError
                data += chunk
            return data

        try:
            while True:
                first = read(1)[0]
                size, shift = 0, 0
                while True:
                    byte = read(1)[0]
                    size |= (byte & 0x7F) << shift
                    shift += 7
                    if not byte & 0x80:
                        break
                packet = _parse(first, read(size))
                if self.is_mute:
                    continue
                packet["at"] = time.monotonic()
                packet["connection"] = connection
                self._received.append(packet)
                self._answer(packet)
                if packet["cmd"] == "disconnect":
                    # a broker hangs up on who said goodbye
                    peer.close()
                    return
        except (ConnectionError, OSError):
            pass

    def _answer(self, packet):
        cmd, mid = packet["cmd"], packet.get("mid")
        if cmd == "connect":
            self._send(_packet(CONNACK, 0, bytes([0, self.code])))
        elif cmd == "subscribe" and not self.is_patient:
            self.grant(mid)
        elif cmd == "unsubscribe":
            self._send(_packet(UNSUBACK, 0, struct.pack("!H", mid)))
        elif cmd == "publish" and packet["qos"]:
            self._send(_packet(PUBACK, 0, struct.pack("!H", mid)))
        elif cmd == "pingreq":
            self._send(_packet(PINGRESP, 0))

    def _send(self, data):
        with self._lock:
            try:
                self._socket.sendall(data)
            except OSError:
                pass

    def all(self, cmd=None):
        """The packets the peer sent, all or of one kind, oldest first"""
        return [p for p in list(self._received) if not cmd or p["cmd"] == cmd]

    def on(self, topic):
        """What the peer published on a topic, oldest first"""
        return [p for p in self.all("publish") if p["topic"] == topic]

    def quiet(self, seconds=0.3, timeout=10.0):
        """Returns once the peer has sent nothing for a while"""
        until(
            lambda: (
                self._received and time.monotonic() - self._received[-1]["at"] > seconds
            ),
            "the peer to have said all it has to say",
            timeout,
        )

    def subscribed(self):
        """Every topic the peer asked for, oldest first"""
        return [topic for p in self.all("subscribe") for topic in p["topics"]]

    def grant(self, mid=None):
        """Answers a subscription, or all: grants it unless it refuses the topic"""
        for packet in self.all("subscribe"):
            if packet.get("granted") or mid not in (None, packet["mid"]):
                continue
            packet["granted"] = True
            codes = bytes(
                0x80 if self.refuses(topic) else 0 if self.reduces(topic) else qos
                for topic, qos in zip(packet["topics"], packet["qos"])
            )
            self._send(_packet(SUBACK, 0, struct.pack("!H", packet["mid"]) + codes))

    def deliver(self, topic, payload, retain=False):
        """Delivers a message to the peer"""
        text = payload if isinstance(payload, str) else json.dumps(payload)
        self._send(_packet(PUBLISH, int(retain), _text(topic) + text.encode()))

    def drop(self):
        """Cuts the connection of the peer"""
        try:
            self._socket.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self._socket.close()

    def end(self):
        running.discard(self)
        self._server.close()
        for peer in self._sockets:
            try:
                peer.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            peer.close()


_agents = itertools.count(1)


class Agent(Process):
    """An agent process, by default the one of tests/agent/agent.py"""

    # A static function that answers at once: an agent takes its requests in
    # order, so it has dealt with all earlier ones when this one is answered
    sync = "Calc/version"

    def __init__(
        self,
        broker,
        args=(),
        domain="test",
        name=None,
        env=None,
        program=AGENT,
        options=("-d", "-a", "-b"),
        interpreter=sys.executable,
    ):
        """
        :param broker: a Broker, a FakeBroker or the URL of one
        :param args: further arguments of its command line
        :param name: that of an earlier one, which this one succeeds
        :param env: see tests/agent/agent.py
        :param program: another program that serves an agent
        :param options: how the command line names domain, agent and broker
        :param interpreter: what runs the program, node for a JavaScript one
        """
        self.name = name or f"agent{next(_agents)}"
        self.domain = domain
        self.topic = f"{domain}/{self.name}"
        url = broker if isinstance(broker, str) else broker.url
        command = [interpreter, program]
        for option, value in zip(options, (domain, self.name, url)):
            command += [option, value]
        super().__init__(
            [*command, *args], env={"PYTHONPATH": str(ROOT), **(env or {})}
        )

    def interrupt(self):
        """What Ctrl-C does"""
        self.signal(signal.SIGINT)


class Elsewhere:
    """An agent that is no process of the harness: one in the test's own, say"""

    is_running = True
    log = ""

    def __init__(self, name, domain="test", sync="Calc/version"):
        """
        :param sync: a static function of it that answers at once, see Agent
        """
        self.name = name
        self.domain = domain
        self.topic = f"{domain}/{name}"
        self.sync = sync


class RemoteError(Exception):
    """The error an agent answered"""


class Connection:
    """A connection that speaks the protocol by hand"""

    def __init__(
        self,
        broker,
        domain="test",
        id=None,
        username=None,
        password=None,
        mqtt_id=None,
    ):
        """
        :param id: the connection id of an earlier one, which comes back
        :param mqtt_id: an MQTT client id of its own choice
        """
        mqtt_id = mqtt_id or secrets.token_hex(8)
        self.domain = domain
        self.id = id or f"{domain}/{mqtt_id}/{secrets.token_urlsafe(16)}"
        self.received = []
        self._count = itertools.count(1)
        self._granted = set()
        self._watched = set()
        self._connected = None
        # It never comes back by itself: what a test cuts stays cut
        self._client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=mqtt_id,
            protocol=mqtt.MQTTv311,
            reconnect_on_failure=False,
        )
        if username:
            self._client.username_pw_set(username, password)
        self._client.will_set(
            f"{self.id}/__clientInfo__", json.dumps({"status": "offline"})
        )
        self._client.on_connect = self._on_connect
        self._client.on_message = self._on_message
        self._client.on_subscribe = lambda client, data, mid, codes, props: (
            self._granted.add(mid)
        )
        host, port = broker.url.split("://")[1].split(":")
        self._client.connect(host, int(port))
        running.add(self)
        self._client.loop_start()
        until(lambda: self._connected is not None, "the broker to answer")
        if not self._connected:
            self.end()
            raise ConnectionRefusedError("The broker refused the connection")
        self.subscribe(self.id)
        self.subscribe(f"{self.id}/+")

    def _on_connect(self, client, data, flags, code, properties):
        self._connected = not code.is_failure

    def _on_message(self, client, data, message):
        text = message.payload.decode(errors="replace")
        try:
            parsed = json.loads(text) if text else None
        except ValueError:
            parsed = None
        self.received.append(
            {
                "topic": message.topic,
                "text": text,
                "json": parsed,
                "qos": message.qos,
                "retain": bool(message.retain),
            }
        )

    @property
    def is_open(self):
        return self._client.is_connected()

    def _watch(self, topic):
        if topic not in self._watched:
            self._watched.add(topic)
            self.subscribe(topic)

    def subscribe(self, topic, qos=0):
        _, mid = self._client.subscribe(topic, qos)
        until(lambda: mid in self._granted, f"the subscription of {topic}")

    def on(self, topic):
        """What arrived on a topic, newest last"""
        return [m for m in list(self.received) if m["topic"] == topic]

    def answers(self):
        """What arrived for the connection itself: answers and callbacks"""
        return [m["json"] for m in self.on(self.id)]

    def publish(self, topic, payload, retain=False, qos=0):
        text = payload if isinstance(payload, str) else json.dumps(payload)
        self._client.publish(topic, text, qos=qos, retain=retain)

    def send(self, agent, target, args=None, **more):
        """
        Sends a request and returns its correlation id

        :param target: <class>/<instance>/<function>, or <class>/<function>
            for a static one
        :param more: fields of the request to add or to replace; None omits
        """
        tokens = target.split("/")
        if len(tokens) == 2:
            tokens.insert(1, "__static__")
        request = {
            "c": tokens[0] if tokens[1] == "__static__" else tokens[1],
            "f": tokens[2],
            "a": [] if args is None else args,
            "i": f"{self.id}-{next(self._count)}",
            "s": self.id,
            "v": PROTOCOL,
            **more,
        }
        request = {key: value for key, value in request.items() if value is not None}
        topic = agent if isinstance(agent, str) else agent.topic
        self.publish(f"{topic}/{'/'.join(tokens)}", request)
        return request.get("i")

    def answer(self, i, what="the answer", timeout=5.0):
        """The message for the connection that carries this id"""
        return until(
            lambda: next((a for a in self.answers() if a and a.get("i") == i), None),
            what,
            timeout,
        )

    def request(self, agent, target, args=None, timeout=5.0, **more):
        """Sends a request and returns the answer, as it came"""
        i = self.send(agent, target, args, **more)
        return self.answer(i, f"the answer to {target}", timeout)

    def call(self, agent, target, args=None, timeout=5.0, **more):
        """Like request(), but returns the result and raises the error"""
        answer = self.request(agent, target, args, timeout, **more)
        result = answer.get("r")
        if isinstance(result, str) and result.startswith("__p__"):
            answer = self.answer(result, f"the result of {target}", timeout)
        if answer.get("e") is not None:
            raise RemoteError(error_message(answer))
        return answer.get("r")

    def create(self, agent, class_name, *args, name=None, is_isolated=False, **more):
        """Creates an instance and returns its name"""
        kind = "__createIsolated__" if is_isolated else "__createShared__"
        name = name or unique(class_name.lower())
        assert self.call(agent, f"{class_name}/{kind}", [name, *args], **more) == name
        return name

    def is_unanswered(self, i, agent):
        """
        Whether a request stayed without an answer: an agent takes its
        requests in order, so it had its chance once a later one is answered
        """
        self.call(agent, agent.sync)
        return not any(a and a.get("i") == i for a in self.answers())

    def is_gone(self, agent, target):
        """
        Whether an instance is gone: no request reaches it any more (INST-6)

        :param target: <class>/<instance>/<function>
        """
        return self.is_unanswered(self.send(agent, target), agent)

    def settle(self, agent):
        """
        Returns when the agent has sent what earlier requests made it send:
        an event may leave after the answer to the call that caused it
        """
        for _ in range(2):
            self.call(agent, agent.sync)

    def subscription(self, name="s1"):
        """A subscription id of this connection: its events arrive below it"""
        return f"__e__{self.id}/{name}"

    def events(self, name="s1"):
        """
        The arguments of the events that arrived for a subscription: what is
        no event there is a notice
        """
        messages = [m["json"] for m in self.on(f"{self.id}/{name}")]
        return [message["a"] for message in messages if "a" in message]

    def callbacks(self, i):
        """The arguments a one-shot callback was called with, oldest first"""
        return [a["a"] for a in self.answers() if a and a.get("i") == i]

    def agent_info(self, agent, status="online", timeout=10.0):
        """The agent's info once it has that status"""
        topic = f"{agent.topic}/__agentInfo__"
        self._watch(topic)

        def check():
            last = (self.on(topic) or [None])[-1]
            if last and last["json"] and last["json"].get("status") == status:
                return last
            if status == "online" and not agent.is_running:
                raise Timeout(f"{agent.name} ended, it said:\n{agent.log}")

        try:
            return until(check, f"{agent.name} to be {status}", timeout)["json"]
        except Timeout as error:
            raise Timeout(f"{error}, it said:\n{agent.log}")

    def statuses(self, agent):
        """Every status the agent had since somebody asked for its info"""
        return [
            m["json"]["status"]
            for m in self.on(f"{agent.topic}/__agentInfo__")
            if m["json"]
        ]

    def class_info(self, agent, class_name, check=lambda info: True, concise=True):
        """The class info once check() accepts it"""
        level = "__classInfoConcise__" if concise else "__classInfo__"
        topic = f"{agent.topic}/{class_name}/{level}"
        self._watch(topic)

        def accepted():
            last = (self.on(topic) or [None])[-1]
            return last and last["json"] and check(last["json"]) and last

        return until(accepted, f"the class info of {class_name}")["json"]

    def ready(self, agent, timeout=15.0):
        """Returns when the agent serves"""
        self.agent_info(agent, "online", timeout)
        return agent

    def end(self):
        """Ends as a client does that says goodbye"""
        if self._client.is_connected():
            self.publish(f"{self.id}/__clientInfo__", {"status": "offline"})
            self._client.disconnect()
        self._close()

    def drop(self):
        """The network is gone: the broker sends the will"""
        try:
            self._client.socket().shutdown(socket.SHUT_RDWR)
        except (OSError, AttributeError):
            pass
        self._close()

    def _close(self):
        self._client.loop_stop()
        running.discard(self)
