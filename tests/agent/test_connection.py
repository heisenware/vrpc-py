"""How an agent finds, keeps and regains its broker"""

import time

import pytest

from tests.harness import Broker, until

USERS = {"Erwin": "12345"}


@pytest.fixture(scope="module")
def guarded():
    """A broker that wants a name and a password"""
    broker = Broker.start_new(USERS)
    yield broker
    broker.end()


def test_an_agent_logs_in_with_username_and_password(start_agent, connect, guarded):
    agent = start_agent("-u", "Erwin", "-p", "12345", broker=guarded, is_ready=False)
    watcher = connect(guarded, username="Erwin", password="12345")
    assert watcher.agent_info(agent)["status"] == "online"
    assert watcher.call(agent, "Calc/version") == "1.0"


@pytest.mark.parametrize(
    "login", [["-u", "Erwin", "-p", "wrong"], ["-u", "nobody", "-p", "12345"], []]
)
def test_an_agent_the_broker_refuses_does_not_serve(
    start_agent, connect, guarded, login
):
    agent = start_agent(*login, broker=guarded, is_ready=False)
    watcher = connect(guarded, username="Erwin", password="12345")
    watcher.subscribe(f"{agent.topic}/#")
    time.sleep(1.5)
    assert watcher.on(f"{agent.topic}/__agentInfo__") == []


def test_a_token_is_the_password_an_agent_logs_in_with(start_agent, start_fake_broker):
    # as vrpc-js does: the user is <domain>/<agent>
    broker = start_fake_broker()
    agent = start_agent("-t", "s3cr3t-t0k3n", broker=broker, is_ready=False)
    connect = until(lambda: broker.all("connect"), "the agent to connect")[0]
    assert connect["password"] == "s3cr3t-t0k3n"
    assert connect["username"] == agent.topic


def test_username_and_password_are_what_the_command_line_gave(
    start_agent, start_fake_broker
):
    broker = start_fake_broker()
    start_agent("-u", "Erwin", "-p", "12345", broker=broker, is_ready=False)
    connect = until(lambda: broker.all("connect"), "the agent to connect")[0]
    assert (connect["username"], connect["password"]) == ("Erwin", "12345")


def test_an_agent_serves_once_its_broker_is_there(start_agent, connect):
    # a broker that starts after the agent, as after a power failure
    broker = Broker()
    try:
        agent = start_agent(broker=broker, is_ready=False)
        time.sleep(1)
        broker.start()
        watcher = connect(broker)
        assert watcher.agent_info(agent, timeout=20)["status"] == "online"
        assert watcher.call(agent, "Calc/version") == "1.0"
    finally:
        broker.end()


def test_an_agent_serves_again_after_its_broker_came_back(
    start_agent, start_broker, connect
):
    broker = start_broker()
    agent = start_agent(broker=broker)
    broker.kill()
    broker.start()
    watcher = connect(broker)
    assert watcher.agent_info(agent, timeout=20)["status"] == "online"
    assert watcher.call(agent, "Calc/version") == "1.0"


def test_an_agent_keeps_its_instances_while_its_broker_is_away(
    start_agent, start_broker, connect
):
    broker = start_broker()
    agent = start_agent(broker=broker)
    name = connect(broker).create(agent, "Calc", 5)
    broker.kill()
    broker.start()
    watcher = connect(broker)
    watcher.agent_info(agent, timeout=20)
    assert name in watcher.class_info(agent, "Calc")["instances"]
    assert watcher.call(agent, f"Calc/{name}/add", [1]) == 6


def test_an_agent_comes_back_when_its_connection_was_cut(
    start_agent, start_fake_broker
):
    broker = start_fake_broker()
    agent = start_agent(broker=broker, is_ready=False)
    info = f"{agent.topic}/__agentInfo__"
    until(lambda: broker.on(info), "the agent to serve")
    broker.quiet()
    broker.drop()
    until(
        lambda: len(broker.connections) == 2 or not agent.is_running,
        "the agent to connect again",
        20,
    )
    assert agent.is_running, agent.log
    # TR-2: it subscribes afresh and announces itself again
    until(lambda: len(broker.on(info)) == 2, "the agent to serve again")
    again = [p for p in broker.all("subscribe") if p["connection"] == 2]
    assert f"{agent.topic}/Calc/__static__/version" in [
        topic for packet in again for topic in packet["topics"]
    ]


def test_an_agent_that_cannot_reach_its_broker_says_so(start_agent):
    agent = start_agent(broker="mqtt://127.0.0.1:9", is_ready=False)
    until(lambda: agent.log, "the agent to say something", 15)
    assert "127.0.0.1" in agent.log or "onnect" in agent.log
