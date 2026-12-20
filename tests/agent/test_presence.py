"""
What an agent does when a connection leaves that holds something on it: an
isolated instance or a listener (protocol, section 8.2)
"""

import pytest

from tests.harness import until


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
