"""How a client finds its broker, names itself and leaves (protocol, section 8)"""

import asyncio
import platform
import re
from contextlib import suppress

import aiomqtt
import pytest

from tests.harness import CLIENT_PROTOCOL, Broker, eventually, free_port, in_thread
from vrpc import VrpcClient


def announce(broker, client_qos=0):
    """Has a fake broker tell of an agent nobody that offers Calc.version"""
    info = {"status": "online", "hostname": "elsewhere", "version": "", "v": 4}
    broker.deliver("test/nobody/__agentInfo__", info, retain=True)
    offered = {
        "className": "Calc",
        "instances": [],
        "memberFunctions": [],
        "staticFunctions": ["version"],
        "v": 4,
    }
    broker.deliver("test/nobody/Calc/__classInfoConcise__", offered, retain=True)


@pytest.fixture(scope="module")
def guarded():
    """A broker that wants a name and a password"""
    broker = Broker.start_new({"Erwin": "12345"})
    yield broker
    broker.end()


def test_a_client_needs_a_domain():
    for domain in (None, ""):
        with pytest.raises(ValueError, match="The domain must be specified"):
            VrpcClient(domain=domain)


def test_a_name_with_a_reserved_character_is_refused():
    # TOP-1, in the words of vrpc-js
    for character in "+/#*":
        with pytest.raises(ValueError) as refusal:
            VrpcClient(domain=f"do{character}main")
        assert str(refusal.value) == (
            'The domain must NOT contain any of those characters: "+", "/", "#", "*"'
        )
    for character in "+/#":
        with pytest.raises(ValueError) as refusal:
            VrpcClient(domain="test", agent=f"age{character}nt")
        assert str(refusal.value) == (
            'The agent must NOT contain any of those characters: "+", "/", "#"'
        )
    for character in "+/#$":
        with pytest.raises(ValueError) as refusal:
            VrpcClient(domain="test", identity=f"an{character}na")
        assert str(refusal.value) == (
            'The identity must NOT contain any of those characters: "+", "/", "#", "$"'
        )


def test_a_connection_id_is_domain_mqtt_client_id_and_a_secret():
    # CL-1
    client = VrpcClient(domain="test")
    domain, mqtt_client_id, secret = client.get_connection_id().split("/")
    assert domain == "test"
    assert mqtt_client_id == client.mqtt_client_id
    assert re.fullmatch(r"[A-Za-z0-9_-]{16}", secret)
    # as vrpc-js builds it: what is unique to the client, and where it runs
    assert re.fullmatch(r"vc3[A-Za-z0-9_-]{8}[0-9a-f]{12}", mqtt_client_id)


def test_the_clients_of_a_host_differ_in_the_middle_of_their_mqtt_client_ids():
    one, two = (VrpcClient(domain="test").mqtt_client_id for _ in range(2))
    assert one[11:] == two[11:]
    assert one[3:11] != two[3:11]


def test_two_clients_have_connection_ids_and_secrets_of_their_own():
    clients = [VrpcClient(domain="test") for _ in range(20)]
    assert len({client.get_connection_id() for client in clients}) == 20
    assert len({client.get_connection_id().split("/")[2] for client in clients}) == 20


def test_a_client_may_choose_its_mqtt_client_id():
    client = VrpcClient(domain="test", mqtt_client_id="hmi-3")
    assert client.get_connection_id().startswith("test/hmi-3/")
    for bad in ("a/b", "a+b", "a#b"):
        with pytest.raises(ValueError) as refusal:
            VrpcClient(domain="test", mqtt_client_id=bad)
        assert str(refusal.value) == (
            'The mqtt_client_id must NOT contain any of those characters: "+", "/", "#"'
        )
    for bad in ("", 5):
        with pytest.raises(ValueError, match="must be a non-empty string"):
            VrpcClient(domain="test", mqtt_client_id=bad)


def test_the_client_id_names_who_uses_the_client_not_the_connection():
    # the same for every client of one identity, as agents report it
    one = VrpcClient(domain="test", identity="operator-anna")
    two = VrpcClient(domain="test", identity="operator-anna")
    assert one.get_client_id() == f"test/{platform.node()}/operator-anna"
    assert two.get_client_id() == one.get_client_id()
    assert two.get_connection_id() != one.get_connection_id()
    assert (
        VrpcClient(domain="test").get_client_id()
        != VrpcClient(domain="test").get_client_id()
    )


async def test_connect_returns_once_requests_can_be_sent(broker, agent):
    client = VrpcClient(domain="test", broker=broker.url, timeout=3)
    await client.connect()
    try:
        assert await client.call_static("Calc", "version", agent=agent.name) == "1.0"
    finally:
        await client.end()


async def test_connect_is_emitted_once_the_client_is_connected(start_client):
    client = await start_client()
    assert client.get_connection_id()


async def test_connecting_twice_is_connecting_once(start_client, agent):
    client = await start_client(knows=agent)
    await client.connect()
    assert await client.call_static("Calc", "version", agent=agent.name) == "1.0"


@pytest.mark.parametrize("broker", ["nowhere", "http://host", "mqtt://", "mqtt://h:x"])
def test_a_broker_that_is_no_url_is_refused(broker):
    with pytest.raises(ValueError, match="Not the URL of a broker"):
        VrpcClient(domain="test", broker=broker)


async def test_connecting_fails_when_no_connection_stands_in_time():
    # as vrpc-js does: the broker is tried again and again, as long as
    # [timeout]
    client = VrpcClient(
        domain="test", broker=f"mqtt://127.0.0.1:{free_port()}", timeout=2.5
    )
    told = []
    for event in ("connect", "close", "offline", "reconnect"):
        client.on(event, lambda event=event: told.append(event))
    started = asyncio.get_running_loop().time()
    with pytest.raises(TimeoutError) as failure:
        await client.connect()
    assert 2.4 < asyncio.get_running_loop().time() - started < 4
    assert str(failure.value) == "Connection trial timed out (> 2.5 s)"
    # what kept it from connecting last
    assert isinstance(failure.value.__cause__, aiomqtt.MqttError)
    # offline once for the outage, however often the broker was tried
    assert told[:5] == ["offline", "close", "reconnect", "close", "reconnect"]
    assert told.count("offline") == 1


async def test_a_client_that_failed_to_connect_tries_no_more():
    client = VrpcClient(
        domain="test", broker=f"mqtt://127.0.0.1:{free_port()}", timeout=1.5
    )
    tries = []
    client.on("reconnect", lambda: tries.append(True))
    with pytest.raises(TimeoutError):
        await client.connect()
    tried = len(tries)
    await asyncio.sleep(2.5)
    assert len(tries) == tried


async def test_connecting_fails_when_the_broker_refuses_the_login(guarded):
    client = VrpcClient(
        domain="test",
        broker=guarded.url,
        username="Erwin",
        password="wrong",
        timeout=1,
    )
    errors = []
    client.on("error", errors.append)
    with pytest.raises(TimeoutError) as failure:
        await client.connect()
    # the broker's answer, with its code, is told as it comes
    assert isinstance(errors[0], aiomqtt.MqttCodeError)
    assert failure.value.__cause__ is errors[-1]


async def test_a_client_that_failed_to_connect_can_try_again(agent, broker):
    client = VrpcClient(
        domain="test", broker=f"mqtt://127.0.0.1:{free_port()}", timeout=1
    )
    with pytest.raises(TimeoutError):
        await client.connect()
    client._connection["port"] = broker.port
    await client.connect()
    assert await client.call_static("Calc", "version", agent=agent.name) == "1.0"
    await client.end()


async def test_a_client_that_keeps_trying_connects_once_its_broker_is_there(agent):
    # as vrpc-js does with keepTrying: it tells that it is offline meanwhile
    broker = Broker()
    try:
        client = VrpcClient(domain="test", broker=broker.url, timeout=30)
        told = []
        for event in ("connect", "offline", "reconnect"):
            client.on(event, lambda event=event: told.append(event))
        connecting = asyncio.ensure_future(client.connect(keep_trying=True))
        await eventually(lambda: told[:2] == ["offline", "reconnect"], "it to try", 5)
        assert not connecting.done()
        await in_thread(broker.start)
        await asyncio.wait_for(connecting, 10)
        assert told[-1] == "connect"
        await client.end()
    finally:
        broker.end()


async def test_a_client_that_keeps_trying_does_so_beyond_the_timeout(agent):
    # connect() still fails in time, the client goes on in the background
    broker = Broker()
    try:
        client = VrpcClient(domain="test", broker=broker.url, timeout=1)
        connected = asyncio.Event()
        client.on("connect", connected.set)
        with pytest.raises(TimeoutError, match=r"Connection trial timed out \(> 1 s\)"):
            await client.connect(keep_trying=True)
        await in_thread(broker.start)
        await asyncio.wait_for(connected.wait(), 10)
        # which is to be connected
        await client.connect()
        await client.end()
    finally:
        broker.end()


async def test_connecting_again_waits_for_the_connection_that_is_being_tried():
    broker = Broker()
    try:
        client = VrpcClient(domain="test", broker=broker.url, timeout=1)
        tries = []
        client.on("reconnect", lambda: tries.append(True))
        with pytest.raises(TimeoutError):
            await client.connect(keep_trying=True)
        client.timeout = 30
        waiting = asyncio.ensure_future(client.connect(keep_trying=True))
        await asyncio.sleep(0.5)
        assert not waiting.done()
        await in_thread(broker.start)
        await asyncio.wait_for(waiting, 10)
        # one connection, not two
        assert client._is_connected
        await client.end()
    finally:
        broker.end()


async def test_a_refused_client_tries_new_credentials_at_once(guarded):
    # instead of waiting out a back-off that doubles with every refusal
    client = VrpcClient(
        domain="test",
        broker=guarded.url,
        username="Erwin",
        password="wrong",
        timeout=1,
    )
    errors = []
    client.on("error", errors.append)
    connected = asyncio.Event()
    client.on("connect", connected.set)
    with pytest.raises(TimeoutError):
        await client.connect(keep_trying=True)
    await eventually(lambda: len(errors) == 3, "three refusals", 10)
    client.update_credentials(password="12345")
    await asyncio.wait_for(connected.wait(), 2)
    await client.end()


async def test_a_client_logs_in_with_username_and_password(
    start_agent, start_client, guarded, connect
):
    login = {"username": "Erwin", "password": "12345"}
    agent = start_agent("-u", "Erwin", "-p", "12345", broker=guarded, is_ready=False)
    await in_thread(connect(guarded, **login).ready, agent)
    client = await start_client(guarded, knows=agent, **login)
    assert await client.call_static("Calc", "version", agent=agent.name) == "1.0"


async def test_a_token_is_the_password_a_client_logs_in_with(
    start_client, start_fake_broker
):
    broker = start_fake_broker()
    await start_client(broker, token="s3cr3t-t0k3n")
    connect = broker.all("connect")[0]
    assert connect["password"] == "s3cr3t-t0k3n"
    assert connect["username"]


async def test_a_client_connects_with_a_clean_session_and_mqtt_3_1_1(
    start_client, start_fake_broker
):
    # TR-1, TR-2
    broker = start_fake_broker()
    await start_client(broker)
    connect = broker.all("connect")[0]
    assert (connect["protocol"], connect["level"]) == ("MQTT", 4)
    assert connect["clean"] is True
    assert 1 <= len(connect["client_id"]) <= 23


async def test_the_will_of_a_client_says_that_its_connection_is_gone(
    start_client, start_fake_broker
):
    # CL-4
    broker = start_fake_broker()
    client = await start_client(broker)
    will = broker.all("connect")[0]["will"]
    assert will["topic"] == f"{client.get_connection_id()}/__clientInfo__"
    # (as vrpc-js sets it)
    assert will["json"] == {"status": "offline", "clientId": client.get_client_id()}
    assert will["retain"] is False
    assert broker.all("connect")[0]["client_id"] == client.mqtt_client_id


async def test_the_will_of_a_client_is_not_retained(start_client, start_fake_broker):
    # TR-4: only agent info and class info are
    broker = start_fake_broker()
    await start_client(broker)
    assert broker.all("connect")[0]["will"]["retain"] is False


async def test_a_client_subscribes_what_agents_announce(
    start_client, start_fake_broker
):
    # CL-3
    broker = start_fake_broker()
    await start_client(broker)
    assert "test/+/__agentInfo__" in broker.subscribed()
    assert "test/+/+/__classInfoConcise__" in broker.subscribed()
    assert "test/+/+/__classInfo__" not in broker.subscribed()


async def test_a_client_of_one_agent_subscribes_what_that_agent_announces(
    start_client, start_fake_broker
):
    broker = start_fake_broker()
    await start_client(broker, agent="press-1")
    assert "test/press-1/__agentInfo__" in broker.subscribed()
    assert "test/press-1/+/__classInfoConcise__" in broker.subscribed()
    assert not [topic for topic in broker.subscribed() if topic.startswith("test/+/")]


async def test_a_client_that_needs_meta_data_subscribes_the_full_class_info(
    start_client, start_fake_broker
):
    broker = start_fake_broker()
    await start_client(broker, requires_schema=True)
    assert "test/+/+/__classInfo__" in broker.subscribed()
    assert "test/+/+/__classInfoConcise__" not in broker.subscribed()


async def test_a_client_subscribes_its_own_topics(start_client, start_fake_broker):
    # where its answers, callbacks and events arrive
    broker = start_fake_broker()
    client = await start_client(broker)
    # CL-2: answers on its own topic, events one level below, and never more
    own = [
        topic
        for topic in broker.subscribed()
        if topic.startswith(client.get_connection_id())
    ]
    assert own == [client.get_connection_id(), f"{client.get_connection_id()}/+"]
    assert not [topic for topic in broker.subscribed() if topic.endswith("#")]


async def test_requests_are_sent_with_best_effort_by_default(
    start_client, start_fake_broker
):
    broker = start_fake_broker()
    client = await start_client(broker, timeout=1)
    announce(broker)
    with pytest.raises(TimeoutError):
        await client.call_static("Calc", "version", agent="nobody")
    assert broker.on("test/nobody/Calc/__static__/version")[0]["qos"] == 0


async def test_without_best_effort_requests_are_sent_with_qos_1(
    start_client, start_fake_broker
):
    broker = start_fake_broker()
    client = await start_client(broker, timeout=1, best_effort=False)
    announce(broker)
    with pytest.raises(TimeoutError):
        await client.call_static("Calc", "version", agent="nobody")
    assert broker.on("test/nobody/Calc/__static__/version")[0]["qos"] == 1


async def test_a_client_that_ends_says_goodbye(start_client, connection):
    # CL-4
    client = await start_client()
    topic = f"{client.get_connection_id()}/__clientInfo__"
    await in_thread(connection.subscribe, topic)
    await client.end()
    await eventually(lambda: connection.on(topic), "the goodbye")
    assert connection.on(topic)[0]["json"] == {
        "status": "offline",
        "clientId": client.get_client_id(),
        "v": CLIENT_PROTOCOL,
    }


async def test_the_goodbye_of_a_client_is_not_retained(start_client, connect):
    # TR-4
    client = await start_client()
    topic = f"{client.get_connection_id()}/__clientInfo__"
    await client.end()
    await asyncio.sleep(0.3)
    late = connect()
    await in_thread(late.subscribe, topic)
    await asyncio.sleep(0.3)
    assert late.on(topic) == []


# --- what a client tells of its connection ---


def listen(client):
    """Every event of the connection, in the order it is told"""
    seen = []
    for name in ("connect", "offline", "close", "reconnect", "end"):

        def tell(*args, name=name):
            assert args == (), f"'{name}' carries no argument"
            seen.append(name)

        client.on(name, tell)
    return seen


async def test_a_connection_that_is_lost_is_told(start_client, start_fake_broker):
    broker = start_fake_broker()
    client = await start_client(broker)
    client.on("error", lambda error: None)
    seen = listen(client)
    broker.drop()
    await eventually(lambda: "connect" in seen, "it to be back", 8)
    assert seen == ["offline", "close", "reconnect", "connect"]


async def test_every_attempt_that_fails_is_told_with_a_close(start_fake_broker):
    broker = start_fake_broker(code=5)
    client = VrpcClient(domain="test", broker=broker.url, timeout=1)
    client.on("error", lambda error: None)
    seen = listen(client)
    connecting = asyncio.ensure_future(client.connect(keep_trying=True))
    try:
        await eventually(lambda: seen.count("close") >= 2, "two attempts", 8)
        assert "connect" not in seen
        assert "end" not in seen
    finally:
        with suppress(TimeoutError):
            await connecting
        await client.end()


async def test_the_end_is_told_once_after_the_connection_closed(start_client):
    client = await start_client()
    seen = listen(client)
    client.on("agent", lambda info: None)
    await client.end()
    assert seen == ["close", "end"]
    await asyncio.sleep(0.3)
    assert seen == ["close", "end"]
    # nobody listens any more
    assert client.event_names() == set()
    # ended twice is ended once
    await client.end()
    assert seen == ["close", "end"]


async def test_a_client_that_never_got_through_ends_without_a_close(start_fake_broker):
    # it has no connection to close
    broker = start_fake_broker(code=5)
    client = VrpcClient(domain="test", broker=broker.url, timeout=1)
    client.on("error", lambda error: None)
    connecting = asyncio.ensure_future(client.connect(keep_trying=True))
    await eventually(lambda: len(broker.connections) >= 1, "an attempt")
    seen = listen(client)
    await client.end()
    assert seen == ["end"]
    await asyncio.sleep(1.5)
    assert seen == ["end"]
    with suppress(TimeoutError, ConnectionError):
        await connecting


async def test_a_client_listens_to_its_own_errors_once(start_client):
    # however often it connects
    client = await start_client()
    listeners = len(client.listeners("error"))
    assert listeners == 1
    for token in ("one", "two", "three"):
        await client.reconnect_with_token(token)
    assert len(client.listeners("error")) == listeners
    assert client.get_available_agents() is not None and client._is_connected


async def test_an_error_nobody_listens_to_any_more_harms_nobody(start_fake_broker):
    # the listener of the client's user was there when it connected, and went
    broker = start_fake_broker()
    client = VrpcClient(domain="test", broker=broker.url, timeout=3)

    def listener(error):
        pass

    client.on("error", listener)
    try:
        await client.connect()
        client.remove_listener("error", listener)
        broker.drop()
        await eventually(lambda: len(broker.connections) == 2, "it to connect again", 8)
        await eventually(lambda: client._inbox_ready, "it to be back", 8)
    finally:
        await client.end()


async def test_a_client_that_never_connected_can_be_ended():
    client = VrpcClient(domain="test")
    await client.end()


async def test_a_client_whose_broker_is_gone_can_be_ended(start_fake_broker):
    broker = start_fake_broker()
    client = VrpcClient(domain="test", broker=broker.url)
    connected = asyncio.Event()
    client.on("connect", connected.set)
    await client.connect()
    await asyncio.wait_for(connected.wait(), 5)
    broker.end()
    await asyncio.wait_for(client.end(), 3)


async def test_a_client_that_ended_sends_no_request(start_client, agent):
    client = await start_client(knows=agent, timeout=2)
    await client.end()
    with pytest.raises(Exception) as failure:
        await client.call_static("Calc", "version", agent=agent.name)
    # it fails at once, not by waiting for an answer
    assert not isinstance(failure.value, TimeoutError)


async def test_a_client_comes_back_when_its_connection_was_cut(
    start_client, start_fake_broker
):
    broker = start_fake_broker()
    client = await start_client(broker)
    client.on("error", lambda error: None)
    broker.drop()
    await eventually(lambda: len(broker.connections) == 2, "it to connect again", 8)
    # TR-2: it subscribes afresh
    await eventually(
        lambda: (
            "test/+/__agentInfo__"
            in [
                topic
                for packet in broker.all("subscribe")
                if packet["connection"] == 2
                for topic in packet["topics"]
            ]
        ),
        "it to subscribe afresh",
        8,
    )


async def test_a_subscription_the_broker_refuses_is_told_and_tried_again(
    start_client, start_fake_broker
):
    # TR-7
    broker = start_fake_broker()
    broker.refuses = lambda topic: topic == "test/+/__agentInfo__"
    client_errors = []
    client = VrpcClient(domain="test", broker=broker.url)
    client.on("error", client_errors.append)
    try:
        await client.connect()
        assert len(client_errors) == 1
        assert client_errors[0].topics == ["test/+/__agentInfo__"]
        await eventually(
            lambda: broker.subscribed().count("test/+/__agentInfo__") == 2,
            "it to try again",
            5,
        )
        again = [
            p for p in broker.all("subscribe") if "test/+/__agentInfo__" in p["topics"]
        ]
        assert again[1]["topics"] == ["test/+/__agentInfo__"]
    finally:
        await client.end()


async def test_a_client_comes_back_with_another_token(start_client, start_fake_broker):
    broker = start_fake_broker()
    client = await start_client(broker, token="first")
    await client.reconnect_with_token("second")
    passwords = [connect["password"] for connect in broker.all("connect")]
    assert passwords == ["first", "second"]
    # the same connection, as far as agents are concerned
    wills = [connect["will"]["topic"] for connect in broker.all("connect")]
    assert wills[0] == wills[1] == f"{client.get_connection_id()}/__clientInfo__"


async def test_new_credentials_are_what_the_next_connection_logs_in_with(
    start_client, start_fake_broker
):
    broker = start_fake_broker()
    client = await start_client(broker, username="anna", password="old")
    client.update_credentials(password="new")
    broker.drop()
    await eventually(lambda: len(broker.all("connect")) == 2, "it to come back", 8)
    logins = [(c["username"], c["password"]) for c in broker.all("connect")]
    assert logins == [("anna", "old"), ("anna", "new")]
