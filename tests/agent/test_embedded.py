"""The agent as a program uses it: constructed, served and ended in its own process"""

import asyncio
import platform
import re
import sys

import aiomqtt
import pytest

from tests.harness import Broker, Elsewhere, eventually, free_port, in_thread, unique
from vrpc import VrpcAdapter, VrpcAgent
from vrpc._mqtt import create_hash

pytestmark = pytest.mark.usefixtures("clean_adapter")


class Foo:
    def __init__(self, value=0):
        self.value = value

    def ping(self):
        return "pong"

    def on(self, event, listener):
        self.listener = listener

    @staticmethod
    def version():
        return "1.0"


@pytest.fixture(scope="module")
def guarded():
    """A broker that wants a name and a password"""
    broker = Broker.start_new({"Erwin": "12345"})
    yield broker
    broker.end()


def test_a_domain_or_an_agent_with_a_reserved_character_is_refused():
    # TOP-1
    # in the words of vrpc-js
    for character in "+/#*":
        with pytest.raises(ValueError) as refusal:
            VrpcAgent(domain=f"do{character}main")
        assert str(refusal.value) == (
            'The domain must NOT contain any of those characters: "+", "/", "#", "*"'
        )
        with pytest.raises(ValueError) as refusal:
            VrpcAgent(agent=f"age{character}nt")
        assert str(refusal.value) == (
            'The agent must NOT contain any of those characters: "+", "/", "#", "*"'
        )


def test_an_agent_needs_a_domain():
    for domain in (None, ""):
        with pytest.raises(ValueError, match="The domain must be specified"):
            VrpcAgent(domain=domain)


def test_an_agent_needs_a_name_or_none_at_all():
    with pytest.raises(ValueError, match="The agent must be specified"):
        VrpcAgent(agent="")
    assert VrpcAgent(agent=None).agent == VrpcAgent().agent


@pytest.mark.parametrize("window", [-1, "90", None, True, float("nan")], ids=repr)
def test_a_presence_window_is_a_number_of_seconds(window):
    with pytest.raises(ValueError) as refusal:
        VrpcAgent(domain="test", presence_window=window)
    assert str(refusal.value) == (
        "The presence window must be a number of seconds, 0 or more"
    )


def test_an_agent_without_options_serves_the_public_domain():
    agent = VrpcAgent()
    assert agent.domain == "vrpc"
    assert agent.broker == "mqtts://broker.hivemq.com:8883"


def test_an_agent_without_a_name_is_named_after_where_it_runs(tmp_path, monkeypatch):
    # as vrpc-js does: <user>-<installation id>@<hostname>-<platform>-py
    name = VrpcAgent().agent
    host = re.escape(platform.node())
    assert re.fullmatch(rf".+-[0-9a-f]{{4}}@{host}-{sys.platform}-py", name)
    # the same however and from wherever it is started
    monkeypatch.chdir(tmp_path)
    assert VrpcAgent().agent == name


def test_the_mqtt_client_id_follows_from_domain_and_agent():
    # the hash of vrpc-js: an agent of the same name takes over the session,
    # whatever language either is written in (TOP-2)
    assert VrpcAgent(domain="test", agent="agent1").mqtt_client_id == (
        "va3" + create_hash("testagent1")
    )
    assert create_hash("testagent1") == "0bf2ea3b2b969a99"
    assert create_hash("") == "000015050000cde7"
    assert create_hash("testagent1", 4) == "0bf2"


@pytest.mark.parametrize("broker", ["nowhere", "http://host", "mqtt://", "mqtt://h:x"])
def test_a_broker_that_is_no_url_is_refused(broker):
    with pytest.raises(ValueError, match="Not the URL of a broker"):
        VrpcAgent(domain="test", broker=broker)


async def test_an_agent_whose_broker_is_not_there_keeps_trying():
    # as vrpc-js does: it tells that it is offline, and tries again
    agent = VrpcAgent(
        broker=f"mqtt://127.0.0.1:{free_port()}", domain="test", agent="a"
    )
    told = []
    for event in ("connect", "close", "offline", "reconnect"):
        agent.on(event, lambda event=event: told.append(event))
    serving = asyncio.ensure_future(agent.serve())
    # offline once for the outage, however often the broker is tried
    await eventually(
        lambda: told[:5] == ["offline", "close", "reconnect", "close", "reconnect"],
        "it",
        8,
    )
    assert not serving.done()
    await agent.end()
    await asyncio.wait_for(serving, 2)


async def test_an_agent_the_broker_refuses_tells_so_and_keeps_trying(guarded):
    agent = VrpcAgent(
        broker=guarded.url, domain="test", agent="a", username="does", password="not"
    )
    errors, tries = [], []
    agent.on("error", errors.append)
    agent.on("reconnect", lambda: tries.append(True))
    serving = asyncio.ensure_future(agent.serve())
    await eventually(lambda: errors and tries, "the refusal and another attempt", 5)
    # the broker's answer, with its code
    assert isinstance(errors[0], aiomqtt.MqttCodeError)
    assert not serving.done()
    await agent.end()
    await asyncio.wait_for(serving, 2)


async def test_an_agent_serves_once_its_broker_takes_its_login(guarded, connect):
    # somebody gave it the right password meanwhile
    agent = VrpcAgent(
        broker=guarded.url,
        domain="test",
        agent=unique("late"),
        username="Erwin",
        password="wrong",
    )
    serving = asyncio.ensure_future(agent.serve())
    refused = []
    agent.on("error", refused.append)
    await eventually(lambda: refused, "the refusal", 5)
    agent.password = "12345"
    watcher = connect(guarded, username="Erwin", password="12345")
    info = await in_thread(watcher.agent_info, Elsewhere(agent.agent), "online", 10)
    assert info["status"] == "online"
    await agent.end()
    await asyncio.wait_for(serving, 2)


async def test_serving_twice_at_once_is_refused(serve):
    agent, _, _ = await serve()
    with pytest.raises(RuntimeError, match="serves already"):
        await agent.serve()


async def test_who_cancels_serving_gets_that_back_and_the_agent_says_goodbye(
    serve, connection
):
    # what Ctrl-C does to a program
    agent, serving, where = await serve()
    await in_thread(connection.agent_info, where)
    serving.cancel()
    with pytest.raises(asyncio.CancelledError):
        await serving
    info = await in_thread(connection.agent_info, where, "offline", 3)
    assert info["status"] == "offline"


async def test_an_agent_logs_in_with_username_and_password(serve, connect, guarded):
    _, _, where = await serve(guarded, username="Erwin", password="12345")
    watcher = connect(guarded, username="Erwin", password="12345")
    assert (await in_thread(watcher.agent_info, where))["status"] == "online"


async def test_connect_is_emitted_and_end_is_emitted(serve):
    agent, _, _ = await serve()
    ended = asyncio.Event()
    agent.on("end", ended.set)
    await agent.end()
    assert ended.is_set()


async def test_an_agent_that_never_served_can_be_ended():
    agent = VrpcAgent(domain="test", agent="never")
    ended = []
    agent.on("end", lambda: ended.append(True))
    await agent.end()
    assert ended == [True]


async def test_an_agent_connects_under_the_mqtt_client_id_it_was_given(
    serve, start_fake_broker
):
    broker = start_fake_broker()
    agent, _, _ = await serve(broker, mqtt_client_id="myMqttClientId")
    assert agent.mqtt_client_id == "myMqttClientId"
    assert broker.all("connect")[0]["client_id"] == "myMqttClientId"


async def test_the_version_of_an_agent_is_in_its_info(serve, connection):
    _, _, where = await serve(version="2.1")
    assert (await in_thread(connection.agent_info, where))["version"] == "2.1"


async def test_what_is_registered_is_served(serve, connection):
    VrpcAdapter.register(Foo)
    _, _, where = await serve()
    await in_thread(connection.ready, where)
    name = await in_thread(connection.create, where, "Foo", 3, name="foo")
    assert await in_thread(connection.call, where, f"Foo/{name}/ping") == "pong"


async def test_an_instance_made_before_serving_is_listed_and_called(serve, connection):
    VrpcAdapter.register(Foo)
    made = VrpcAgent(domain="test", agent="any").create("Foo", "early", [5])
    assert made.value == 5
    _, _, where = await serve()
    info = await in_thread(connection.class_info, where, "Foo")
    assert info["instances"] == ["early"]
    assert await in_thread(connection.call, where, "Foo/early/ping") == "pong"


async def test_an_instance_made_while_serving_is_listed(serve, connection):
    VrpcAdapter.register(Foo)
    agent, _, where = await serve()
    await in_thread(connection.ready, where)
    made = agent.create("Foo", "late", [7])
    assert made.value == 7
    await in_thread(
        connection.class_info, where, "Foo", lambda info: info["instances"] == ["late"]
    )


async def test_an_isolated_instance_made_by_the_program_is_not_listed(
    serve, connection
):
    VrpcAdapter.register(Foo)
    agent, _, where = await serve()
    await in_thread(connection.ready, where)
    agent.create("Foo", "hidden", is_isolated=True)
    agent.create("Foo", "shown")
    info = await in_thread(
        connection.class_info, where, "Foo", lambda info: "shown" in info["instances"]
    )
    assert info["instances"] == ["shown"]


async def test_client_gone_tells_which_connection_left(serve, connect, connection):
    # as vrpc-js does: who made an instance is watched, who only called is not
    VrpcAdapter.register(Foo)
    agent, _, where = await serve()
    await in_thread(connection.ready, where)
    gone = []
    agent.on("clientGone", lambda id, info: gone.append((id, info)))
    caller, creator = connect(), connect()
    await in_thread(creator.create, where, "Foo", name="theirs")
    assert await in_thread(caller.call, where, "Foo/theirs/ping") == "pong"
    await in_thread(caller.end)
    await in_thread(connection.settle, where)
    assert gone == []
    await in_thread(creator.end)
    await eventually(lambda: gone, "the agent to notice", 3)
    # (a connection that never said who it belongs to)
    assert gone == [(creator.id, {"clientId": None})]


async def test_client_gone_tells_who_the_connection_belonged_to(
    serve, connect, connection
):
    # all connections of one identity share the client id
    VrpcAdapter.register(Foo)
    agent, _, where = await serve()
    await in_thread(connection.ready, where)
    gone = []
    agent.on("clientGone", lambda id, info: gone.append((id, info)))
    creator = connect()
    await in_thread(creator.create, where, "Foo", name="theirs")
    await in_thread(creator.settle, where)
    await in_thread(
        creator.publish,
        f"{creator.id}/__clientInfo__",
        {"status": "offline", "clientId": "test/host/somebody"},
    )
    await eventually(lambda: gone, "the agent to notice", 3)
    assert gone == [(creator.id, {"clientId": "test/host/somebody"})]


async def test_client_gone_is_emitted_for_a_listener_that_left(
    serve, connect, connection
):
    VrpcAdapter.register(Foo)
    agent, _, where = await serve()
    await in_thread(connection.ready, where)
    await in_thread(connection.create, where, "Foo", name="foo")
    gone = []
    agent.on("clientGone", lambda id, info: gone.append(id))
    listener = connect()
    await in_thread(
        listener.call, where, "Foo/foo/on", ["changed", listener.subscription()]
    )
    # the agent watches the connection from here on: a will that goes out
    # before the broker took that subscription is heard by nobody
    await in_thread(listener.settle, where)
    listener.drop()
    await eventually(lambda: gone, "the agent to notice", 3)
    assert gone == [listener.id]


async def test_an_agent_that_ends_says_that_it_is_offline(serve, connection):
    agent, _, where = await serve(version="5")
    await in_thread(connection.agent_info, where)
    await agent.end()
    info = await in_thread(connection.agent_info, where, "offline", 3)
    assert info["version"] == "5"


async def test_an_agent_that_ends_stops_serving(serve, connection):
    agent, serving, where = await serve()
    await in_thread(connection.ready, where)
    await agent.end()
    # serve() returns: there is nothing left to wait for
    await asyncio.wait_for(asyncio.shield(serving), 2)


async def test_an_agent_that_ended_answers_no_request(serve, connection):
    VrpcAdapter.register(Foo)
    agent, _, where = await serve()
    await in_thread(connection.ready, where)
    await in_thread(connection.create, where, "Foo", name="foo")
    await agent.end()
    await in_thread(connection.agent_info, where, "offline", 3)
    i = connection.send(where, "Foo/foo/ping")
    await asyncio.sleep(0.5)
    assert [a for a in connection.answers() if a["i"] == i] == []


async def test_an_agent_that_unregisters_clears_what_is_retained(serve, connect):
    # AG-5
    VrpcAdapter.register(Foo)
    agent, _, where = await serve()
    watcher = connect()
    await in_thread(watcher.class_info, where, "Foo")
    await agent.end(unregister=True)
    await asyncio.sleep(0.3)
    late = connect()
    await in_thread(late.subscribe, f"{where.topic}/#")
    await asyncio.sleep(0.3)
    assert late.received == []


async def test_best_effort_is_qos_0_and_the_default(serve, start_fake_broker):
    VrpcAdapter.register(Foo)
    broker = start_fake_broker()
    _, _, where = await serve(broker)
    await eventually(lambda: broker.on(f"{where.topic}/__agentInfo__"), "the info")
    assert broker.on(f"{where.topic}/__agentInfo__")[0]["qos"] == 0
    assert {qos for packet in broker.all("subscribe") for qos in packet["qos"]} == {0}


async def test_without_best_effort_it_is_qos_1(serve, start_fake_broker):
    VrpcAdapter.register(Foo)
    broker = start_fake_broker()
    _, _, where = await serve(broker, best_effort=False)
    await eventually(lambda: broker.on(f"{where.topic}/__agentInfo__"), "the info")
    await in_thread(broker.quiet)
    assert {packet["qos"] for packet in broker.all("publish")} == {1}
    assert {qos for packet in broker.all("subscribe") for qos in packet["qos"]} == {1}
    assert broker.all("connect")[0]["will"]["qos"] == 1
