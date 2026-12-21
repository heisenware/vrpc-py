"""
Where an agent does as the one of vrpc-js does: in which order it tells what
changed, what it keeps while its broker is away, what it says, how it finds
and checks its broker (protocol, sections 5, 7, 8 and 13)
"""

import asyncio
import logging
import re
import sys

import pytest

from tests.harness import (
    PROTOCOL,
    ROOT,
    Broker,
    Elsewhere,
    Process,
    eventually,
    free_port,
    in_thread,
    unique,
    until,
)
from vrpc import VrpcAdapter, VrpcAgent
from vrpc._mqtt import Backoff, SubscribeError, connection_options

pytestmark = pytest.mark.usefixtures("clean_adapter")

SYNC = "Thing/version"


class Thing:
    def __init__(self, value=0):
        self.value = value

    def read(self):
        return self.value

    @staticmethod
    def version():
        return "1.0"

    @staticmethod
    def extra():
        return "more"


def class_infos(connection, where, class_name="Thing"):
    topic = f"{where.topic}/{class_name}/__classInfoConcise__"
    return [m for m in connection.received if m["topic"] == topic]


# --- the order in which an agent tells ---


async def test_the_class_info_precedes_the_answer(serve, connection):
    # as vrpc-js does: who gets the answer finds the instance listed
    VrpcAdapter.register(Thing)
    _, _, where = await serve(sync=SYNC)
    await in_thread(connection.ready, where)
    await in_thread(connection.class_info, where, "Thing")

    def position(is_meant):
        return next(n for n, m in enumerate(connection.received) if is_meant(m))

    def lists(instances):
        return lambda m: (
            m["topic"] == f"{where.topic}/Thing/__classInfoConcise__"
            and m["json"]
            and m["json"]["instances"] == instances
        )

    create = await in_thread(connection.send, where, "Thing/__createShared__", ["one"])
    await in_thread(connection.answer, create)
    answered = position(
        lambda m: m["topic"] == connection.id and m["json"]["i"] == create
    )
    assert position(lists(["one"])) < answered

    delete = await in_thread(connection.send, where, "Thing/__delete__", ["one"])
    await in_thread(connection.answer, delete)
    answered = position(
        lambda m: m["topic"] == connection.id and m["json"]["i"] == delete
    )
    listed_again = [
        n
        for n, m in enumerate(connection.received)
        if lists([])(m) and n > position(lists(["one"]))
    ]
    assert listed_again and listed_again[0] < answered


async def test_a_batch_announces_once_what_is_made_step_by_step(serve, connection):
    VrpcAdapter.register(Thing)
    agent, _, where = await serve(sync=SYNC)
    await in_thread(connection.ready, where)
    await in_thread(connection.class_info, where, "Thing")
    before = len(class_infos(connection, where))
    with agent.batch():
        for name in ("a", "b", "c"):
            agent.create("Thing", name)
            await asyncio.sleep(0.1)
        assert len(class_infos(connection, where)) == before
    await eventually(
        lambda: len(class_infos(connection, where)) > before, "the class info"
    )
    await asyncio.sleep(0.2)
    told = class_infos(connection, where)[before:]
    assert [m["json"]["instances"] for m in told] == [["a", "b", "c"]]
    # and takes requests for each of them
    assert await in_thread(connection.call, where, "Thing/c/read") == 0


async def test_without_a_batch_each_step_is_announced(serve, connection):
    VrpcAdapter.register(Thing)
    agent, _, where = await serve(sync=SYNC)
    await in_thread(connection.ready, where)
    await in_thread(connection.class_info, where, "Thing")
    before = len(class_infos(connection, where))
    for name in ("a", "b"):
        agent.create("Thing", name)
        await asyncio.sleep(0.2)
    told = class_infos(connection, where)[before:]
    assert [m["json"]["instances"] for m in told] == [["a"], ["a", "b"]]


async def test_a_class_that_offers_less_is_reached_for_less(serve, connection):
    # AG-16: the topics of what it no longer offers are unsubscribed
    VrpcAdapter.register(Thing)
    _, _, where = await serve(sync=SYNC)
    await in_thread(connection.ready, where)
    assert await in_thread(connection.call, where, "Thing/extra") == "more"
    VrpcAdapter.register(Thing, exclude=["extra"])
    await in_thread(
        connection.class_info,
        where,
        "Thing",
        lambda info: "extra" not in info["staticFunctions"],
    )
    asked = await in_thread(connection.send, where, "Thing/extra")
    assert await in_thread(connection.is_unanswered, asked, where)
    assert await in_thread(connection.call, where, "Thing/version") == "1.0"


# --- requests ---


async def test_an_answer_has_no_id_where_the_request_had_none(serve, connection):
    VrpcAdapter.register(Thing)
    _, _, where = await serve(sync=SYNC)
    await in_thread(connection.ready, where)
    await in_thread(connection.send, where, "Thing/extra", i=None)
    await eventually(lambda: {"r": "more", "v": PROTOCOL} in connection.answers(), "it")


async def test_present_is_answered_for_a_class_only(serve, connection):
    # AG-14: how a client of vrpc-js 3.19.0 shows that it is there
    VrpcAdapter.register(Thing)
    agent, _, where = await serve(sync=SYNC)
    await in_thread(connection.ready, where)
    agent.create("Thing", "one")
    await in_thread(
        connection.class_info, where, "Thing", lambda info: info["instances"]
    )
    assert await in_thread(connection.call, where, "Thing/__present__") is True
    answer = await in_thread(connection.request, where, "Thing/one/__present__")
    assert answer["e"]["message"] == "Could not find function: __present__"


async def test_what_an_agent_ignores_it_says(serve, connection, caplog):
    VrpcAdapter.register(Thing)
    _, _, where = await serve(sync=SYNC)
    await in_thread(connection.ready, where)
    topic = f"{where.topic}/Thing/__static__/version"
    with caplog.at_level(logging.WARNING, logger="vrpc"):
        connection.publish(topic, "no json")
        connection.publish(topic, {"a": [], "i": 1})
        connection.publish(topic, {"a": [], "i": 1, "s": "elsewhere/x/y"})
        await in_thread(connection.settle, where)
    said = [record.getMessage() for record in caplog.records]
    assert said.count(f"Ignoring a message that is no JSON on: {topic}") == 1
    assert said.count(f"Ignoring a request without a valid sender on: {topic}") == 2


async def test_a_constructor_that_raises_is_told(serve, connection, caplog):
    class Picky:
        def __init__(self):
            raise ValueError("not today")

        @staticmethod
        def version():
            return "1.0"

    VrpcAdapter.register(Picky)
    _, _, where = await serve(sync="Picky/version")
    await in_thread(connection.ready, where)
    with caplog.at_level(logging.WARNING, logger="vrpc"):
        answer = await in_thread(
            connection.request, where, "Picky/__createShared__", ["p"]
        )
    assert answer["e"]["message"] == "not today"
    said = [record.getMessage() for record in caplog.records]
    assert "Instantiation of Picky failed: not today" in said


# --- what an agent says of itself ---


async def test_an_agent_says_whom_it_serves_and_what(serve, broker, caplog):
    VrpcAdapter.register(Thing)
    with caplog.at_level(logging.INFO, logger="vrpc"):
        agent, _, _ = await serve(sync=SYNC)
    said = [record.getMessage() for record in caplog.records]
    start = said.index("Domain : test")
    assert said[start : start + 4] == [
        "Domain : test",
        f"Agent  : {agent.agent}",
        f"Broker : {broker.url}",
        "Connecting to MQTT server...",
    ]
    assert "Registering classes: Thing" in said
    assert said.index("[OK]") > said.index("Registering classes: Thing")


async def test_an_agent_that_offers_nothing_says_so(serve, caplog):
    with caplog.at_level(logging.WARNING, logger="vrpc"):
        await serve()
    assert "No classes are registered" in [r.getMessage() for r in caplog.records]


async def test_meta_data_json_cannot_carry_does_not_keep_an_agent_from_serving(
    serve, connection, caplog
):
    VrpcAdapter.register(Thing, meta={"read": {"note": {1, 2}}})
    with caplog.at_level(logging.ERROR, logger="vrpc"):
        _, _, where = await serve(sync=SYNC)
    await in_thread(connection.ready, where)
    assert await in_thread(connection.call, where, "Thing/version") == "1.0"
    said = [record.getMessage() for record in caplog.records]
    assert any(it.startswith("Problem during publishing class info:") for it in said)
    assert (await in_thread(connection.class_info, where, "Thing"))[
        "className"
    ] == "Thing"


# --- while the broker is away ---


async def test_what_arises_while_the_broker_is_away_follows_once_it_is_back(
    serve, start_fake_broker
):
    # as vrpc-js does: the result of a promise, an event, a callback
    broker = start_fake_broker()
    agent, _, _ = await serve(broker)
    offline = asyncio.Event()
    agent.on("offline", offline.set)
    broker.drop()
    await asyncio.wait_for(offline.wait(), 5)
    agent._handle_vrpc_callback(
        {"s": "test/somebody/secret", "i": "__p__work-1", "r": 5}
    )
    agent._handle_vrpc_callback({"i": "__e__test/somebody/secret/s0", "a": [1]})
    await asyncio.sleep(0.1)
    assert broker.on("test/somebody/secret") == []
    await eventually(lambda: len(broker.connections) == 2, "it to connect again", 8)
    await eventually(lambda: broker.on("test/somebody/secret/s0"), "what it kept", 5)
    assert broker.on("test/somebody/secret")[0]["json"] == {
        "r": 5,
        "i": "__p__work-1",
        "v": PROTOCOL,
    }
    # after it announced itself
    published = [p["topic"] for p in broker.all("publish") if p["connection"] == 2]
    assert published.index(f"{agent.base_topic}/__agentInfo__") < published.index(
        "test/somebody/secret"
    )


async def test_every_failure_to_reach_the_broker_is_told():
    agent = VrpcAgent(
        broker=f"mqtt://127.0.0.1:{free_port()}", domain="test", agent="a"
    )
    errors = []
    agent.on("error", errors.append)
    serving = asyncio.ensure_future(agent.serve())
    await eventually(lambda: len(errors) >= 2, "two attempts", 8)
    assert all(isinstance(error, Exception) for error in errors)
    await agent.end()
    await asyncio.wait_for(serving, 2)


async def test_end_is_told_once_the_agent_is_through_with_its_broker(serve, connection):
    VrpcAdapter.register(Thing)
    agent, serving, where = await serve(sync=SYNC)
    await in_thread(connection.ready, where)
    told = []
    for event in ("close", "end"):
        agent.on(event, lambda event=event: told.append(event))
    await agent.end()
    assert told == ["close", "end"]
    await agent.end()
    assert told == ["close", "end"]
    assert (await in_thread(connection.agent_info, where, "offline"))[
        "status"
    ] == "offline"


def test_a_broker_that_refuses_is_asked_less_and_less_often():
    # as vrpc-js does: 1, 2, 4, ... 30 seconds, until a connection stands
    import aiomqtt
    from aiomqtt.exceptions import MqttConnectError

    refusal = MqttConnectError(5)
    backoff = Backoff()
    assert [backoff.failed(refusal) for _ in range(7)] == [1, 2, 4, 8, 16, 30, 30]
    # whatever else keeps it from connecting changes nothing
    assert backoff.failed(aiomqtt.MqttError("no route")) == 30
    backoff.restore()
    assert backoff.failed(aiomqtt.MqttError("no route")) == 1
    assert backoff.failed(refusal) == 1
    assert backoff.failed(refusal) == 2


# --- subscriptions the broker does not take as asked ---


async def test_a_refused_subscription_is_an_error_with_a_code(serve, start_fake_broker):
    VrpcAdapter.register(Thing)
    broker = start_fake_broker()
    broker.refuses = lambda topic: topic.endswith("/Thing/__static__/extra")
    errors = []
    agent = VrpcAgent(broker=broker.url, domain="test", agent=unique("refused"))
    agent.on("error", errors.append)
    serving = asyncio.ensure_future(agent.serve())
    # told again each time it is refused again
    await eventually(lambda: len(errors) >= 2, "the refusals", 8)
    refused = f"{agent.base_topic}/Thing/__static__/extra"
    assert isinstance(errors[0], SubscribeError)
    assert errors[0].code == "SUBSCRIBE_FAILED"
    assert errors[0].topics == [refused]
    assert errors[0].subscribe_options == {"qos": 0}
    assert str(errors[1]) == (
        "Could not subscribe all 1 topic(s) but got error qos=128 on following 1"
        f" topic(s): {refused}"
    )
    await agent.end()
    await asyncio.wait_for(serving, 5)


async def test_a_subscription_granted_at_a_lower_qos_is_told(start_fake_broker):
    VrpcAdapter.register(Thing)
    broker = start_fake_broker()
    broker.reduces = lambda topic: topic.endswith("/Thing/__static__/extra")
    errors = []
    agent = VrpcAgent(
        broker=broker.url, domain="test", agent=unique("reduced"), best_effort=False
    )
    agent.on("error", errors.append)
    serving = asyncio.ensure_future(agent.serve())
    await eventually(lambda: errors, "it to say so", 5)
    reduced = f"{agent.base_topic}/Thing/__static__/extra"
    assert errors[0].code == "SUBSCRIBE_REDUCED_QOS"
    assert errors[0].topics == [reduced]
    assert re.fullmatch(
        r"Could not subscribe all \d+ topic\(s\) at desired qos=1 but got reduced qos"
        r" on following 1 topic\(s\): "
        + re.escape(f'[{{"topic":"{reduced}","qos":0}}]'),
        str(errors[0]),
    )
    # it is no refusal: nothing is tried again
    await asyncio.sleep(1.5)
    assert len(errors) == 1
    await agent.end()
    await asyncio.wait_for(serving, 5)


# --- how an agent logs in ---


async def login_of(start_fake_broker, url=None, **options):
    broker = start_fake_broker()
    agent = VrpcAgent(
        broker=url(broker) if url else broker.url,
        domain="test",
        agent="named",
        **options,
    )
    serving = asyncio.ensure_future(agent.serve())
    await eventually(lambda: broker.all("connect"), "it to connect", 5)
    connect = broker.all("connect")[0]
    await agent.end()
    await asyncio.wait_for(serving, 5)
    return connect["username"], connect["password"]


async def test_an_agent_logs_in_as_itself(start_fake_broker):
    # as vrpc-js does: with a password that follows from where it runs
    username, password = await login_of(start_fake_broker)
    assert username == "test/named"
    assert re.fullmatch(r"[0-9a-f]{16}", password)
    assert (await login_of(start_fake_broker))[1] == password
    # also one that was given a name and no password
    assert await login_of(start_fake_broker, username="anna") == (
        "test/named",
        password,
    )


async def test_an_agent_with_a_token_logs_in_with_it(start_fake_broker):
    login = await login_of(start_fake_broker, token="secret", username="anna")
    assert login == ("test/named", "secret")


async def test_an_agent_logs_in_with_the_name_and_password_it_was_given(
    start_fake_broker,
):
    login = await login_of(start_fake_broker, username="anna", password="12345")
    assert login == ("anna", "12345")


async def test_the_login_in_the_url_of_the_broker_counts(start_fake_broker):
    # as for mqtt.js
    def url(broker):
        return broker.url.replace("://", "://anna:se%40cret@")

    assert await login_of(start_fake_broker, url, token="t") == ("anna", "se@cret")


# --- the URL of a broker ---


@pytest.mark.parametrize(
    "url, port, is_tls, transport",
    [
        ("mqtt://host", 1883, False, None),
        ("tcp://host", 1883, False, None),
        ("mqtts://host", 8883, True, None),
        ("ssl://host", 8883, True, None),
        ("tls://host:8884", 8884, True, None),
        ("ws://host", 80, False, "websockets"),
        ("wss://host", 443, True, "websockets"),
        ("ws://host:9001/mqtt?x=1", 9001, False, "websockets"),
    ],
)
def test_the_url_of_a_broker_says_how_to_reach_it(url, port, is_tls, transport):
    options, login = connection_options(url)
    assert (options["hostname"], options["port"]) == ("host", port)
    assert (options["tls_context"] is not None) is is_tls
    assert options.get("transport") == transport
    assert login is None
    if url.endswith("/mqtt?x=1"):
        assert options["websocket_path"] == "/mqtt?x=1"


@pytest.mark.parametrize(
    "url", ["host", "host:1883", "http://host", "mqtt://", "", None, 5]
)
def test_what_is_no_url_of_a_broker_is_refused(url):
    with pytest.raises(ValueError, match="Not the URL of a broker"):
        VrpcAgent(broker=url, domain="test")


# --- brokers that are reached with TLS, or through websockets ---


@pytest.fixture(scope="module")
def secured():
    """A broker with a certificate it signed itself, and a websocket listener"""
    broker = Broker.start_new(tls=True, ws=True)
    yield broker
    broker.end()


async def test_tls_encrypts_and_checks_nobody_unless_told(
    serve, secured, connect, caplog
):
    # as vrpc-js and vrpc-hpp do
    VrpcAdapter.register(Thing)
    with caplog.at_level(logging.WARNING, logger="vrpc"):
        _, _, where = await serve(secured.tls_url, sync=SYNC)
    assert await in_thread(connect(secured).call, where, "Thing/version") == "1.0"
    said = [record.getMessage() for record in caplog.records]
    assert any("nobody checks who it goes to" in it for it in said)


async def test_a_broker_that_is_to_be_verified_needs_a_certificate_that_is_trusted(
    secured,
):
    agent = VrpcAgent(
        broker=secured.tls_url,
        domain="test",
        agent=unique("strict"),
        verify_broker=True,
    )
    told = []
    for event in ("connect", "error"):
        agent.on(event, lambda *args, event=event: told.append(event))
    serving = asyncio.ensure_future(agent.serve())
    await eventually(lambda: told, "it to be refused", 8)
    assert told[0] == "error"
    await agent.end()
    await asyncio.wait_for(serving, 5)


async def test_a_certificate_the_agent_was_given_is_trusted(serve, secured, connect):
    VrpcAdapter.register(Thing)
    _, _, where = await serve(secured.tls_url, sync=SYNC, ca_file=secured.certificate)
    assert await in_thread(connect(secured).call, where, "Thing/version") == "1.0"


async def test_a_certificate_is_good_for_the_name_it_is_made_out_for(secured):
    agent = VrpcAgent(
        broker=secured.tls_url_by_address,
        domain="test",
        agent=unique("elsewhere"),
        ca_file=secured.certificate,
    )
    told = []
    for event in ("connect", "error"):
        agent.on(event, lambda *args, event=event: told.append(event))
    serving = asyncio.ensure_future(agent.serve())
    await eventually(lambda: told, "it to be refused", 8)
    assert told[0] == "error"
    await agent.end()
    await asyncio.wait_for(serving, 5)


async def test_an_agent_serves_through_websockets(serve, secured, connect):
    VrpcAdapter.register(Thing)
    _, _, where = await serve(secured.ws_url, sync=SYNC)
    assert await in_thread(connect(secured).call, where, "Thing/version") == "1.0"


def test_the_command_line_takes_what_verifies_a_broker(secured, connect):
    from tests.harness import Agent

    agent = Agent(secured.tls_url, ["--ca-file", secured.certificate])
    try:
        visitor = connect(secured)
        visitor.ready(agent)
        assert visitor.call(agent, "Calc/version") == "1.0"
    finally:
        agent.end()
    strict = Agent(secured.tls_url, ["--verify-broker"])
    try:
        until(lambda: "No connection to" in strict.log, "it to be refused", 10)
        assert "CERTIFICATE_VERIFY_FAILED" in strict.log
    finally:
        strict.end()


# --- the program that serves a file ---

ADAPTER = """
from vrpc import VrpcAdapter


class Hello:
    @staticmethod
    def greet(name):
        return f"Hello {name}"


VrpcAdapter.register(Hello)
"""


def program(*args, cwd):
    return Process(
        [sys.executable, "-m", "vrpc", *args],
        env={"PYTHONPATH": str(ROOT)},
        cwd=str(cwd),
    )


def test_the_program_serves_what_a_file_registers(tmp_path, broker, connection):
    (tmp_path / "adapter.py").write_text(ADAPTER)
    name = unique("program")
    served = program(
        "-d", "test", "-a", name, "-b", broker.url, "-v", "7", cwd=tmp_path
    )
    try:
        where = Elsewhere(name)
        info = connection.agent_info(where)
        assert info["version"] == "7"
        assert connection.call(where, "Hello/greet", ["you"]) == "Hello you"
        # it says what it does, as the program of vrpc-js does
        until(lambda: "[OK]" in served.log, "it to say so")
        assert f"Agent  : {name}" in served.log
    finally:
        served.end()


def test_the_program_takes_the_file_it_is_told(tmp_path, broker, connection):
    (tmp_path / "offered.py").write_text(ADAPTER)
    name = unique("program")
    served = program(
        "-d", "test", "-a", name, "-b", broker.url, "--file", "offered.py", cwd=tmp_path
    )
    try:
        where = connection.ready(Elsewhere(name))
        assert connection.call(where, "Hello/greet", ["you"]) == "Hello you"
    finally:
        served.end()


def test_the_program_needs_its_file(tmp_path):
    run = program("-d", "test", cwd=tmp_path)
    assert run.wait() == 1
    assert "Could not find './adapter.py' file" in run.log


def test_the_program_names_a_missing_file_as_it_was_given(tmp_path):
    run = program("-d", "test", "-f", "elsewhere/offered.py", cwd=tmp_path)
    assert run.wait() == 1
    assert "Could not find 'elsewhere/offered.py' file" in run.log


def test_the_program_loads_a_file_given_by_its_absolute_path(
    tmp_path, broker, connection
):
    # wherever it is started, and it announces no version when given none
    (tmp_path / "offered").mkdir()
    (tmp_path / "started").mkdir()
    file = tmp_path / "offered" / "adapter.py"
    file.write_text(ADAPTER)
    name = unique("program")
    served = program(
        "-d",
        "test",
        "-a",
        name,
        "-b",
        broker.url,
        "-f",
        str(file),
        cwd=tmp_path / "started",
    )
    try:
        where = connection.ready(Elsewhere(name))
        assert connection.agent_info(where)["version"] == ""
        assert connection.call(where, "Hello/greet", ["you"]) == "Hello you"
    finally:
        served.end()


@pytest.mark.parametrize(
    "code, said",
    [
        (
            "raise RuntimeError('the database password is missing')",
            "the database password",
        ),
        ("def broken(:\n    pass", "SyntaxError"),
        (
            "import a_module_nobody_installed",
            "No module named 'a_module_nobody_installed'",
        ),
    ],
    ids=["raises", "syntax", "import"],
)
def test_the_program_ends_with_the_error_of_its_file(tmp_path, code, said):
    # what fails while the file is loaded is the file's own, and shown as such
    (tmp_path / "adapter.py").write_text(code + "\n")
    run = program("-d", "test", cwd=tmp_path)
    assert run.wait() == 1
    assert said in run.log
    assert "Could not find" not in run.log


def test_the_program_tells_its_version(tmp_path):
    import vrpc

    run = program("--version", cwd=tmp_path)
    assert run.wait() == 0
    assert run.log.strip() == f"v{vrpc.__version__}"
