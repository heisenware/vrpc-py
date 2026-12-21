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


def test_a_subscription_the_broker_refuses_is_told_and_tried_again(
    start_agent, start_fake_broker
):
    # TR-7: a broker that asks an authorization service may refuse everything
    # while that service is away
    broker = start_fake_broker()
    broker.refuses = lambda topic: topic.endswith("/Calc/__static__/version")
    agent = start_agent(broker=broker, is_ready=False)
    refused = f"{agent.topic}/Calc/__static__/version"
    # it serves what it can meanwhile (AG-1: the broker answered)
    until(lambda: broker.on(f"{agent.topic}/__agentInfo__"), "the agent to serve")
    said = (
        "Could not subscribe all 1 topic(s) but got error qos=128 on following 1"
        f" topic(s): {refused}"
    )
    until(lambda: said in agent.log, "it to say so")
    assert f"Retrying 1 refused subscription(s) in 1 s: {refused}" in agent.log

    def tries():
        return [p for p in broker.all("subscribe") if refused in p["topics"]]

    until(lambda: len(tries()) == 3, "it to try again", 8)
    # what it tries again is what was refused, less and less often
    assert tries()[1]["topics"] == [refused]
    first, second = (b["at"] - a["at"] for a, b in zip(tries(), tries()[1:]))
    assert 0.8 < first < second
    assert agent.is_running


def test_a_subscription_that_is_granted_at_last_is_tried_no_more(
    start_agent, start_fake_broker
):
    broker = start_fake_broker()
    broker.refuses = lambda topic: topic.endswith("/Calc/__static__/version")
    agent = start_agent(broker=broker, is_ready=False)
    refused = f"{agent.topic}/Calc/__static__/version"
    until(lambda: broker.on(f"{agent.topic}/__agentInfo__"), "the agent to serve")
    broker.refuses = lambda topic: False
    until(lambda: broker.subscribed().count(refused) == 2, "it to try again", 5)
    time.sleep(2.5)
    assert broker.subscribed().count(refused) == 2


def test_what_an_earlier_run_left_behind_is_cleared(start_agent, connect):
    # AG-12: the class info of a class the agent does not offer any more
    left = connect()
    name = "returning"
    for level in ("__classInfo__", "__classInfoConcise__"):
        info = {
            "className": "Ghost",
            "instances": ["old"],
            "memberFunctions": [],
            "v": 3,
        }
        left.publish(f"test/{name}/Ghost/{level}", info, retain=True)
    left.subscribe(f"test/{name}/Ghost/+")
    until(
        lambda: len(left.on(f"test/{name}/Ghost/__classInfo__")) == 1, "it to be kept"
    )
    agent = start_agent(name=name)
    for level in ("__classInfo__", "__classInfoConcise__"):
        until(
            lambda: left.on(f"{agent.topic}/Ghost/{level}")[-1]["text"] == "",
            f"{level} to be cleared",
        )
    # nobody who comes later hears of it, and what the agent offers stays
    late = connect()
    late.subscribe(f"{agent.topic}/+/__classInfoConcise__")
    assert late.class_info(agent, "Calc")["className"] == "Calc"
    assert late.on(f"{agent.topic}/Ghost/__classInfoConcise__") == []
