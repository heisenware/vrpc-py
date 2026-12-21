"""
What an agent does when a connection leaves that holds something on it: an
isolated instance or a listener (protocol, section 8.2)
"""

import time

import pytest

from tests.harness import PROTOCOL, until


def leave(connection, how):
    """Says goodbye, or loses the network so that the broker sends the will"""
    connection.end() if how == "goodbye" else connection.drop()


@pytest.mark.parametrize("how", ["goodbye", "will"])
def test_the_isolated_instances_of_a_connection_that_left_are_deleted(
    agent, connect, connection, how
):
    # AG-11, INST-7
    owner = connect()
    names = [owner.create(agent, "Calc", 5, is_isolated=True) for _ in range(2)]
    leave(owner, how)
    for name in names:
        until(lambda: connection.is_gone(agent, f"Calc/{name}/value"), "it to go", 3)
    # the names are free again
    connection.create(agent, "Calc", 1, name=names[0])
    assert connection.call(agent, f"Calc/{names[0]}/value") == 1


def test_no_request_reaches_an_isolated_instance_whose_owner_left(
    agent, connect, connection
):
    # INST-6: its request topic goes with it
    owner = connect()
    name = owner.create(agent, "Calc", is_isolated=True)
    owner.end()
    until(lambda: connection.is_gone(agent, f"Calc/{name}/value"), "it to go", 3)
    i = connection.send(agent, f"Calc/{name}/value")
    assert connection.is_unanswered(i, agent)


def test_the_isolated_instances_of_others_stay(agent, connect, connection):
    leaver = connect()
    gone = leaver.create(agent, "Calc", is_isolated=True)
    mine = connection.create(agent, "Calc", 3, is_isolated=True)
    leaver.end()
    until(lambda: connection.is_gone(agent, f"Calc/{gone}/value"), "it to go", 3)
    assert connection.call(agent, f"Calc/{mine}/value") == 3


def test_a_shared_instance_outlives_the_connection_that_created_it(
    agent, connect, connection
):
    creator = connect()
    name = creator.create(agent, "Calc", 5)
    creator.end()
    connection.settle(agent)
    assert connection.call(agent, f"Calc/{name}/value") == 5
    assert name in connection.class_info(agent, "Calc")["instances"]


@pytest.mark.parametrize("how", ["goodbye", "will"])
def test_the_listeners_of_a_connection_that_left_are_removed(
    agent, connect, connection, how
):
    # AG-11, EV-14
    emitter = f"Emitter/{connection.create(agent, 'Emitter')}"
    subscriber = connect()
    subscriber.call(agent, f"{emitter}/on", ["gone", subscriber.subscription()])
    subscriber.call(agent, f"{emitter}/on", ["shared", subscriber.subscription("s2")])
    connection.call(agent, f"{emitter}/on", ["shared", connection.subscription()])
    leave(subscriber, how)
    until(
        lambda: connection.call(agent, f"{emitter}/count", ["gone"]) == 0,
        "the listener of the connection that left to be removed",
        3,
    )
    # what somebody else subscribed as well stays for them
    assert connection.call(agent, f"{emitter}/count", ["shared"]) == 1
    listed = connection.call(agent, f"{emitter}/__registrations__")
    assert [len(entry["subscriptions"]) for entry in listed] == [1]
    connection.call(agent, f"{emitter}/trigger", ["shared", 1])
    until(lambda: connection.events() == [[1]], "the event of who stayed")


def test_nothing_is_sent_to_a_connection_that_left(agent, connect, connection):
    emitter = f"Emitter/{connection.create(agent, 'Emitter')}"
    subscriber = connect()
    subscriber.call(agent, f"{emitter}/on", ["changed", subscriber.subscription()])
    # on a broker that lets anybody listen, somebody else sees what goes there
    connection.subscribe(f"{subscriber.id}/s1")
    subscriber.end()
    connection.settle(agent)
    connection.call(agent, f"{emitter}/trigger", ["changed", 1])
    connection.settle(agent)
    assert connection.on(f"{subscriber.id}/s1") == []


def test_a_connection_that_only_called_may_leave(agent, connect, connection):
    caller = connect()
    caller.call(agent, "Calc/version")
    caller.end()
    assert connection.call(agent, "Calc/version") == "1.0"


def test_a_connection_that_comes_back_is_watched_afresh(agent, connect, connection):
    # AG-11
    first = connect()
    first.create(agent, "Calc", is_isolated=True)
    first.end()
    again = connect(id=first.id)
    name = again.create(agent, "Calc", 2, is_isolated=True)
    assert again.call(agent, f"Calc/{name}/value") == 2
    again.end()
    until(lambda: connection.is_gone(agent, f"Calc/{name}/value"), "it to go", 3)


@pytest.mark.parametrize(
    "payload",
    ["", "no json", "5", "[]", '{"status": 5}', '{"status": "online"}', "{}"],
    ids=repr,
)
def test_a_presence_that_does_not_say_offline_changes_nothing(
    agent, connection, payload
):
    name = connection.create(agent, "Calc", 4, is_isolated=True)
    connection.publish(f"{connection.id}/__clientInfo__", payload)
    connection.settle(agent)
    assert connection.call(agent, f"Calc/{name}/value") == 4
    assert agent.is_running


def test_the_presence_of_another_connection_does_not_delete_what_is_mine(
    agent, connect, connection
):
    name = connection.create(agent, "Calc", 4, is_isolated=True)
    stranger = connect()
    stranger.create(agent, "Calc", is_isolated=True)
    stranger.end()
    connection.settle(agent)
    assert connection.call(agent, f"Calc/{name}/value") == 4


# --- after the agent was away (protocol, section 8.3) ---

OWNER = "test/hmi-3/s3cr3ts3cr3ts3cr3t"


def away(start_agent, start_fake_broker, window="1.5", answers_probes=True):
    """
    An agent that holds an isolated instance of a connection, lost its own
    connection and came back: it did not hear who left meanwhile
    """
    broker = start_fake_broker()
    agent = start_agent(
        broker=broker, is_ready=False, env={"TEST_PRESENCE_WINDOW": window}
    )
    until(lambda: broker.on(f"{agent.topic}/__agentInfo__"), "the agent to serve")
    request = {"a": ["mine"], "i": 1, "s": OWNER, "v": PROTOCOL}
    if answers_probes:
        request["p"] = "test/host/operator-anna"
    broker.deliver(f"{agent.topic}/Calc/__static__/__createIsolated__", request)
    until(lambda: broker.on(OWNER), "the instance")
    broker.quiet()
    broker.drop()
    until(
        lambda: len(broker.on(f"{agent.topic}/__agentInfo__")) == 2, "it to be back", 15
    )
    return broker, agent


def is_deleted(broker, agent):
    """No request reaches the instance any more"""
    return [
        packet
        for packet in broker.all("unsubscribe")
        if f"{agent.topic}/Calc/mine/+" in packet["topics"]
    ]


def test_an_agent_that_was_away_asks_who_it_watches_whether_they_are_there(
    start_agent, start_fake_broker
):
    # AG-15: at once, and again within the window
    broker, agent = away(start_agent, start_fake_broker)
    probes = until(lambda: broker.on(f"{OWNER}/__probe__"), "the probe", 3)
    assert probes[0]["json"] == {"agent": agent.name, "v": PROTOCOL}
    assert probes[0]["retain"] is False
    until(lambda: len(broker.on(f"{OWNER}/__probe__")) == 3, "it to ask again", 3)
    # it subscribed the presence before it asked
    packets = broker.all()
    asked = packets.index(broker.on(f"{OWNER}/__probe__")[0])
    listening = [
        topic
        for packet in packets[:asked]
        if packet["cmd"] == "subscribe" and packet["connection"] == 2
        for topic in packet["topics"]
    ]
    assert f"{OWNER}/__clientInfo__" in listening


def test_a_connection_that_stays_silent_is_treated_as_gone(
    start_agent, start_fake_broker
):
    # AG-15: as if its presence said offline
    broker, agent = away(start_agent, start_fake_broker)
    until(lambda: is_deleted(broker, agent), "its instance to be deleted", 5)
    # and it is no longer watched
    until(
        lambda: (
            f"{OWNER}/__clientInfo__"
            in [
                topic
                for packet in broker.all("unsubscribe")
                for topic in packet["topics"]
            ]
        ),
        "its presence to be unsubscribed",
        3,
    )


def test_a_connection_that_answers_the_probe_stays(start_agent, start_fake_broker):
    # CL-12: its presence online, on the topic of its will
    broker, agent = away(start_agent, start_fake_broker)
    until(lambda: broker.on(f"{OWNER}/__probe__"), "the probe", 3)
    broker.deliver(f"{OWNER}/__clientInfo__", {"status": "online", "v": PROTOCOL})
    time.sleep(2.5)
    assert not is_deleted(broker, agent)
    assert len(broker.on(f"{OWNER}/__probe__")) < 3


def test_a_connection_that_sends_a_request_stays(start_agent, start_fake_broker):
    # AG-15: any request shows that it is there
    broker, agent = away(start_agent, start_fake_broker)
    request = {
        "a": [],
        "i": 2,
        "s": OWNER,
        "v": PROTOCOL,
        "p": "test/host/operator-anna",
    }
    broker.deliver(f"{agent.topic}/Calc/mine/value", request)
    time.sleep(2.5)
    assert not is_deleted(broker, agent)


def test_a_connection_that_does_not_answer_probes_is_never_judged(
    start_agent, start_fake_broker
):
    # AG-13, AG-15: nobody can tell a client that does not answer from one
    # that is gone
    broker, agent = away(start_agent, start_fake_broker, answers_probes=False)
    time.sleep(2.5)
    assert broker.on(f"{OWNER}/__probe__") == []
    assert not is_deleted(broker, agent)


def test_nobody_is_probed_while_the_agent_stays_connected(agent, connect, connection):
    # AG-13
    owner = connect()
    owner.create(agent, "Calc", is_isolated=True, p="test/host/operator-anna")
    owner.subscribe(f"{owner.id}/__probe__")
    connection.settle(agent)
    time.sleep(0.5)
    assert owner.on(f"{owner.id}/__probe__") == []


def test_a_window_of_zero_checks_nothing(start_agent, start_fake_broker):
    broker, agent = away(start_agent, start_fake_broker, window="0")
    time.sleep(1)
    assert broker.on(f"{OWNER}/__probe__") == []
    assert not is_deleted(broker, agent)
