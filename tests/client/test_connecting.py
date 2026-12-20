"""How a client finds its broker, names itself and leaves (protocol, section 8)"""

import asyncio
import platform
import re

import aiomqtt
import pytest

from tests.harness import CLIENT_PROTOCOL, Broker, eventually, free_port, in_thread
from vrpc import VrpcClient


@pytest.fixture(scope="module")
def guarded():
    """A broker that wants a name and a password"""
    broker = Broker.start_new({"Erwin": "12345"})
    yield broker
    broker.end()


def test_a_client_needs_a_domain():
    for domain in (None, ""):
        with pytest.raises(ValueError):
            VrpcClient(domain=domain)


def test_a_domain_or_an_agent_with_a_reserved_character_is_refused():
    # TOP-1
    for character in "+/#*":
        with pytest.raises(ValueError):
            VrpcClient(domain=f"do{character}main")
    for character in "+/#":
        with pytest.raises(ValueError):
            VrpcClient(domain="test", agent=f"age{character}nt")


def test_a_connection_id_is_domain_mqtt_client_id_and_a_secret():
    # CL-1
    client = VrpcClient(domain="test")
    domain, mqtt_client_id, secret = client.get_connection_id().split("/")
    assert domain == "test"
    assert mqtt_client_id == client.mqtt_client_id
    assert re.fullmatch(r"[A-Za-z0-9_-]{16,}", secret)
    assert re.fullmatch(r"[^/+#]{1,23}", mqtt_client_id)


def test_two_clients_have_connection_ids_and_secrets_of_their_own():
    clients = [VrpcClient(domain="test") for _ in range(20)]
    assert len({client.get_connection_id() for client in clients}) == 20
    assert len({client.get_connection_id().split("/")[2] for client in clients}) == 20


def test_a_client_may_choose_its_mqtt_client_id():
    client = VrpcClient(domain="test", mqtt_client_id="hmi-3")
    assert client.get_connection_id().startswith("test/hmi-3/")
    for bad in ("a/b", "a+b", "a#b"):
        with pytest.raises(ValueError, match="one topic level"):
            VrpcClient(domain="test", mqtt_client_id=bad)


def test_the_client_id_names_who_uses_the_client_not_the_connection():
    # the same for every client of one identity, as agents report it
    one = VrpcClient(domain="test", identity="operator-anna")
    two = VrpcClient(domain="test", identity="operator-anna")
    assert one.get_client_id() == f"test/{platform.node()}/operator-anna"
    assert two.get_client_id() == one.get_client_id()
    assert two.get_connection_id() != one.get_connection_id()
    assert VrpcClient(domain="test").get_client_id() != VrpcClient(domain="test").get_client_id()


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


async def test_connecting_fails_when_the_broker_is_not_there():
    client = VrpcClient(domain="test", broker=f"mqtt://127.0.0.1:{free_port()}")
    with pytest.raises(aiomqtt.MqttError):
        await asyncio.wait_for(client.connect(), 5)
    await client.end()


async def test_connecting_fails_when_the_broker_refuses_the_login(guarded):
    client = VrpcClient(
        domain="test", broker=guarded.url, username="Erwin", password="wrong"
    )
    errors = []
    client.on("error", errors.append)
    # the broker's answer, with its code
    with pytest.raises(aiomqtt.MqttCodeError):
        await asyncio.wait_for(client.connect(), 5)
    assert len(errors) == 1
    await client.end()


async def test_a_client_that_failed_to_connect_can_try_again(agent, broker):
    client = VrpcClient(domain="test", broker=f"mqtt://127.0.0.1:{free_port()}")
    with pytest.raises(aiomqtt.MqttError):
        await client.connect()
    client._connection["port"] = broker.port
    await client.connect()
    assert await client.call_static("Calc", "version", agent=agent.name) == "1.0"
    await client.end()


async def test_a_client_that_keeps_trying_connects_once_its_broker_is_there(agent):
    # as vrpc-js does with keepTrying: it tells that it is offline meanwhile
    broker = Broker()
    try:
        client = VrpcClient(domain="test", broker=broker.url)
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
    assert will["json"] == {
        "status": "offline",
        "clientId": client.get_client_id(),
        "v": CLIENT_PROTOCOL,
    }
    assert broker.all("connect")[0]["client_id"] == client.mqtt_client_id


async def test_the_will_of_a_client_is_not_retained(start_client, start_fake_broker):
    # TR-4: only agent info and class info are
    broker = start_fake_broker()
    await start_client(broker)
    assert broker.all("connect")[0]["will"]["retain"] is False


async def test_a_client_subscribes_what_agents_announce(start_client, start_fake_broker):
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
    own = [topic for topic in broker.subscribed() if topic.startswith(client.get_connection_id())]
    assert own == [client.get_connection_id(), f"{client.get_connection_id()}/+"]
    assert not [topic for topic in broker.subscribed() if topic.endswith("#")]


async def test_requests_are_sent_with_best_effort_by_default(
    start_client, start_fake_broker
):
    broker = start_fake_broker()
    client = await start_client(broker, timeout=1)
    with pytest.raises(Exception):
        await client.call_static("Calc", "version", agent="nobody")
    assert broker.on("test/nobody/Calc/__static__/version")[0]["qos"] == 0


async def test_without_best_effort_requests_are_sent_with_qos_1(
    start_client, start_fake_broker
):
    broker = start_fake_broker()
    client = await start_client(broker, timeout=1, best_effort=False)
    with pytest.raises(Exception):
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


async def test_end_is_emitted(start_client):
    client = await start_client()
    ended = []
    client.on("end", lambda: ended.append(True))
    await client.end()
    assert ended == [True]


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
    await in_thread(broker.quiet)
    again = [p for p in broker.all("subscribe") if p["connection"] == 2]
    assert "test/+/__agentInfo__" in [t for packet in again for t in packet["topics"]]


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
        again = [p for p in broker.all("subscribe") if "test/+/__agentInfo__" in p["topics"]]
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
