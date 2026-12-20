"""
Functions that call a handler again and again (protocol, section 12, as far
as version 3 goes): the caller passes a subscription id, and what the handler
is called with arrives on the topic that id names
"""

import pytest

from tests.harness import PROTOCOL, until


@pytest.fixture
def signal(agent, connection):
    """A class that keeps its listeners itself: on and off, as JavaScript names them"""
    return f"Signal/{connection.create(agent, 'Signal')}"


@pytest.fixture
def emitter(agent, connection):
    """An EventEmitter of pyee: on and remove_listener"""
    return f"Emitter/{connection.create(agent, 'Emitter')}"


def arrived(connection, name="s1", count=1):
    return until(
        lambda: len(connection.events(name)) >= count and connection.events(name),
        f"{count} events of {name}",
        5,
    )


def test_an_event_arrives_on_the_topic_its_subscription_names(
    agent, connection, signal
):
    # EV-8
    connection.call(agent, f"{signal}/on", ["changed", connection.subscription()])
    connection.call(agent, f"{signal}/trigger", ["changed", 1, "two"])
    assert arrived(connection) == [[1, "two"]]
    message = connection.on(f"{connection.id}/s1")[0]["json"]
    assert message == {"a": [1, "two"], "i": connection.subscription(), "v": PROTOCOL}


def test_every_event_arrives_once_and_in_order(agent, connection, signal):
    connection.call(agent, f"{signal}/on", ["changed", connection.subscription()])
    for n in range(20):
        connection.send(agent, f"{signal}/trigger", ["changed", n])
    assert arrived(connection, count=20) == [[n] for n in range(20)]
    connection.settle(agent)
    assert len(connection.events()) == 20


def test_only_the_subscribed_event_arrives(agent, connection, signal):
    connection.call(agent, f"{signal}/on", ["changed", connection.subscription()])
    connection.call(agent, f"{signal}/trigger", ["other", 1])
    connection.call(agent, f"{signal}/trigger", ["changed", 2])
    assert arrived(connection) == [[2]]


def test_two_subscriptions_of_a_connection_get_their_own_events(
    agent, connection, signal
):
    connection.call(agent, f"{signal}/on", ["one", connection.subscription("a")])
    connection.call(agent, f"{signal}/on", ["two", connection.subscription("b")])
    connection.call(agent, f"{signal}/trigger", ["one", 1])
    connection.call(agent, f"{signal}/trigger", ["two", 2])
    assert arrived(connection, "a") == [[1]]
    assert arrived(connection, "b") == [[2]]


def test_two_connections_each_get_an_event_once(agent, connection, other, signal):
    for subscriber in (connection, other):
        subscriber.call(agent, f"{signal}/on", ["changed", subscriber.subscription()])
    connection.call(agent, f"{signal}/trigger", ["changed", "news"])
    connection.settle(agent)
    assert connection.events() == [["news"]]
    assert other.events() == [["news"]]


def test_the_events_of_one_instance_are_not_those_of_another(agent, connection, signal):
    quiet = f"Signal/{connection.create(agent, 'Signal')}"
    connection.call(agent, f"{quiet}/on", ["changed", connection.subscription("q")])
    connection.call(agent, f"{signal}/on", ["changed", connection.subscription()])
    connection.call(agent, f"{signal}/trigger", ["changed", 1])
    connection.settle(agent)
    assert connection.events() == [[1]]
    assert connection.events("q") == []


def test_no_event_arrives_after_its_listener_was_removed(agent, connection, signal):
    subscription = connection.subscription()
    connection.call(agent, f"{signal}/on", ["changed", subscription])
    connection.call(agent, f"{signal}/trigger", ["changed", 1])
    connection.call(agent, f"{signal}/off", ["changed", subscription])
    assert connection.call(agent, f"{signal}/count", ["changed"]) == 0
    connection.call(agent, f"{signal}/trigger", ["changed", 2])
    connection.settle(agent)
    assert connection.events() == [[1]]


def test_removing_a_listener_leaves_those_of_others(agent, connection, other, signal):
    for subscriber in (connection, other):
        subscriber.call(agent, f"{signal}/on", ["changed", subscriber.subscription()])
    connection.call(agent, f"{signal}/off", ["changed", connection.subscription()])
    connection.call(agent, f"{signal}/trigger", ["changed", 1])
    connection.settle(agent)
    assert connection.events() == []
    assert other.events() == [[1]]


def test_removing_a_listener_that_was_never_added_harms_nobody(
    agent, connection, signal
):
    connection.request(agent, f"{signal}/off", ["changed", connection.subscription()])
    connection.call(agent, f"{signal}/on", ["changed", connection.subscription()])
    connection.call(agent, f"{signal}/trigger", ["changed", 1])
    assert arrived(connection) == [[1]]


def test_remove_all_listeners_is_answered_with_true(agent, connection, signal):
    # CALL-8
    connection.call(agent, f"{signal}/on", ["changed", connection.subscription()])
    assert connection.call(agent, f"{signal}/removeAllListeners", ["changed"]) is True


def test_remove_all_listeners_ends_the_events_of_the_sender(agent, connection, signal):
    # EV-15
    connection.call(agent, f"{signal}/on", ["changed", connection.subscription()])
    connection.call(agent, f"{signal}/removeAllListeners", ["changed"])
    connection.call(agent, f"{signal}/trigger", ["changed", 1])
    connection.settle(agent)
    assert connection.events() == []


def test_remove_all_listeners_without_an_event_ends_all_events_of_the_sender(
    agent, connection, other, signal
):
    # EV-15
    connection.call(agent, f"{signal}/on", ["one", connection.subscription("a")])
    connection.call(agent, f"{signal}/on", ["two", connection.subscription("b")])
    other.call(agent, f"{signal}/on", ["one", other.subscription()])
    assert connection.call(agent, f"{signal}/removeAllListeners") is True
    connection.call(agent, f"{signal}/trigger", ["one", 1])
    connection.call(agent, f"{signal}/trigger", ["two", 2])
    connection.settle(agent)
    assert connection.events("a") == connection.events("b") == []
    assert other.events() == [[1]]


def test_removing_what_is_no_listener_of_the_sender_is_answered_with_true(
    agent, connection, emitter, signal
):
    # CALL-9: there is nothing of the sender's to remove, and nothing is called
    assert connection.call(agent, f"{emitter}/remove_listener", ["changed", "x"]) is True
    assert connection.call(agent, f"{signal}/off", ["changed", None]) is True
    assert connection.call(agent, f"{signal}/off", ["changed"]) is True


def test_remove_all_listeners_leaves_those_of_others(agent, connection, other, emitter):
    for subscriber in (connection, other):
        subscriber.send(agent, f"{emitter}/on", ["changed", subscriber.subscription()])
    until(lambda: connection.call(agent, f"{emitter}/count", ["changed"]) == 2, "both")
    connection.call(agent, f"{emitter}/removeAllListeners", ["changed"])
    connection.call(agent, f"{emitter}/trigger", ["changed", 1])
    connection.settle(agent)
    assert connection.events() == []
    assert other.events() == [[1]]


def test_an_event_function_of_any_name_gets_a_handler(agent, connection, signal):
    connection.call(agent, f"{signal}/on_value", [connection.subscription()])
    connection.call(agent, f"{signal}/set_value", [5])
    connection.call(agent, f"{signal}/set_value", [6])
    assert arrived(connection, count=2) == [[5], [6]]


def test_the_twin_of_an_event_function_gets_the_handler_to_remove(
    agent, connection, signal
):
    subscription = connection.subscription()
    connection.call(agent, f"{signal}/on_value", [subscription])
    connection.call(agent, f"{signal}/off_value", [subscription])
    assert connection.call(agent, f"{signal}/handlers") == 0
    connection.call(agent, f"{signal}/set_value", [5])
    connection.settle(agent)
    assert connection.events() == []


def test_subscribing_to_an_event_emitter_is_answered(agent, connection, emitter):
    # pyee's on() returns the handler, which no answer can carry
    answer = connection.request(
        agent, f"{emitter}/on", ["changed", connection.subscription()], timeout=2
    )
    assert answer.get("e") is None


def test_the_events_of_an_event_emitter_arrive(agent, connection, emitter):
    connection.send(agent, f"{emitter}/on", ["changed", connection.subscription()])
    until(lambda: connection.call(agent, f"{emitter}/count", ["changed"]) == 1, "it")
    connection.call(agent, f"{emitter}/trigger", ["changed", 1, "two"])
    assert arrived(connection) == [[1, "two"]]


def test_a_listener_of_an_event_emitter_is_removed(agent, connection, emitter):
    subscription = connection.subscription()
    connection.send(agent, f"{emitter}/on", ["changed", subscription])
    until(lambda: connection.call(agent, f"{emitter}/count", ["changed"]) == 1, "it")
    connection.request(agent, f"{emitter}/remove_listener", ["changed", subscription])
    assert connection.call(agent, f"{emitter}/count", ["changed"]) == 0
    connection.call(agent, f"{emitter}/trigger", ["changed", 1])
    connection.settle(agent)
    assert connection.events() == []


def test_events_are_sent_from_a_thread_of_the_program(agent, connection):
    promises = f"Promises/{connection.create(agent, 'Promises')}"
    subscription = connection.subscription()
    connection.call(agent, f"{promises}/emit_from_thread", [subscription, 7])
    assert arrived(connection, count=2) == [[7], [7]]


def test_an_event_json_cannot_encode_harms_nobody(agent, connection, signal):
    connection.call(agent, f"{signal}/on_value", [connection.subscription()])
    # the call may fail for it, the agent may not
    connection.request(agent, f"{signal}/set_a_set")
    connection.call(agent, f"{signal}/set_value", [5])
    assert arrived(connection) == [[5]]


def test_the_events_of_a_deleted_instance_end(agent, connection, emitter):
    connection.send(agent, f"{emitter}/on", ["changed", connection.subscription()])
    until(lambda: connection.call(agent, f"{emitter}/count", ["changed"]) == 1, "it")
    name = emitter.split("/")[1]
    assert connection.call(agent, "Emitter/__delete__", [name]) is True
    # a new instance of that name is nobody's yet
    connection.create(agent, "Emitter", name=name)
    connection.call(agent, f"{emitter}/trigger", ["changed", 1])
    connection.settle(agent)
    assert connection.events() == []
