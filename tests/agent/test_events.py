"""
Functions that call a handler again and again (protocol, section 12). The
caller passes a subscription id in place of the handler. The agent calls the
function once for all who ask for the same, the registration, and sends what
the handler is called with to the topic each id names.
"""

import pytest

from tests.harness import PROTOCOL, error_message, until


@pytest.fixture
def signal(agent, connection):
    """A class that keeps its listeners itself: on and off, as JavaScript names them"""
    return f"Signal/{connection.create(agent, 'Signal')}"


@pytest.fixture
def emitter(agent, connection):
    """An EventEmitter of pyee: on and remove_listener"""
    return f"Emitter/{connection.create(agent, 'Emitter')}"


@pytest.fixture
def sensor(agent, connection):
    """A class whose event functions return a registration, as protocol 4 has it"""
    return f"Sensor/{connection.create(agent, 'Sensor', 5)}"


def arrived(connection, name="s1", count=1):
    return until(
        lambda: len(connection.events(name)) >= count and connection.events(name),
        f"{count} events of {name}",
        5,
    )


def notices(connection, name="s1"):
    """What arrived for a subscription that is no event"""
    return [
        message["json"]
        for message in connection.on(f"{connection.id}/{name}")
        if "a" not in message["json"]
    ]


# --- declaring ---


def test_an_event_arrives_on_the_topic_its_subscription_names(
    agent, connection, signal
):
    # EV-8
    connection.call(agent, f"{signal}/on", ["changed", connection.subscription()])
    connection.call(agent, f"{signal}/trigger", ["changed", 1, "two"])
    assert arrived(connection) == [[1, "two"]]
    message = connection.on(f"{connection.id}/s1")[0]["json"]
    assert message == {"a": [1, "two"], "i": connection.subscription(), "v": PROTOCOL}


def test_subscribing_to_an_event_emitter_is_answered_with_true(
    agent, connection, emitter
):
    # EV-7: pyee's on() hands back the listener, which is nothing to tell
    answer = connection.request(
        agent, f"{emitter}/on", ["changed", connection.subscription()], timeout=2
    )
    assert answer == {"r": True, "i": answer["i"], "v": PROTOCOL}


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


def test_the_events_of_one_instance_are_not_those_of_another(agent, connection, signal):
    quiet = f"Signal/{connection.create(agent, 'Signal')}"
    connection.call(agent, f"{quiet}/on", ["changed", connection.subscription("q")])
    connection.call(agent, f"{signal}/on", ["changed", connection.subscription()])
    connection.call(agent, f"{signal}/trigger", ["changed", 1])
    connection.settle(agent)
    assert connection.events() == [[1]]
    assert connection.events("q") == []


@pytest.mark.parametrize(
    "subscription",
    ["__e__test/somebody/else/s1", "{id}/a/b", "{id}/", "{id}/+", "{id}/#", "{id}"],
)
def test_a_subscription_id_names_a_topic_of_its_sender(
    agent, connection, sensor, subscription
):
    # EV-1, SEC-2: an agent publishes only to its sender's topics
    subscription = subscription.replace("{id}", f"__e__{connection.id}")
    answer = connection.request(agent, f"{sensor}/on_reading", [subscription])
    assert error_message(answer) == (
        "A subscription id must name a topic under its sender's connection id"
    )
    assert connection.call(agent, f"{sensor}/stats")["calls"] == 0


def test_an_event_function_is_called_once_for_all_who_ask_for_the_same(
    agent, connection, other, sensor
):
    # EV-4
    for subscriber in (connection, other):
        subscriber.call(agent, f"{sensor}/on_reading", [subscriber.subscription()])
    connection.call(agent, f"{sensor}/on_reading", [connection.subscription("s2")])
    assert connection.call(agent, f"{sensor}/stats") == {
        "handlers": 1,
        "calls": 1,
        "released": 0,
    }


def test_every_subscription_of_a_registration_gets_each_event_once(
    agent, connection, other, sensor
):
    # EV-8
    for subscriber in (connection, other):
        subscriber.call(agent, f"{sensor}/on_reading", [subscriber.subscription()])
    connection.call(agent, f"{sensor}/read", [6])
    connection.settle(agent)
    assert connection.events() == other.events() == [[5], [6]]


def test_other_arguments_are_another_registration(agent, connection, sensor):
    connection.call(agent, f"{sensor}/on_above", [10, connection.subscription("a")])
    connection.call(agent, f"{sensor}/on_above", [20, connection.subscription("b")])
    assert connection.call(agent, f"{sensor}/stats")["calls"] == 2
    connection.call(agent, f"{sensor}/read", [15])
    connection.call(agent, f"{sensor}/read", [25])
    connection.settle(agent)
    assert connection.events("a") == [[15], [25]]
    assert connection.events("b") == [[25]]


def test_arguments_are_compared_by_value(agent, connection, other, sensor):
    first = [{"b": [1, 2], "a": None}, connection.subscription()]
    second = [{"a": None, "b": [1, 2]}, other.subscription()]
    connection.call(agent, f"{sensor}/on_above", first)
    other.call(agent, f"{sensor}/on_above", second)
    assert connection.call(agent, f"{sensor}/stats")["calls"] == 1
    assert len(connection.call(agent, f"{sensor}/__registrations__")) == 1


def test_declaring_a_subscription_again_changes_nothing(agent, connection, sensor):
    # EV-5: subscriptions are sets
    for _ in range(3):
        assert connection.call(
            agent, f"{sensor}/on_reading", [connection.subscription()]
        )
    connection.call(agent, f"{sensor}/read", [6])
    connection.settle(agent)
    assert connection.events() == [[5], [6]]
    assert connection.call(agent, f"{sensor}/stats")["calls"] == 1


def test_an_id_names_one_registration_on_a_context(agent, connection, signal):
    # EV-6: every target, function and arguments needs its own id
    subscription = connection.subscription()
    connection.call(agent, f"{signal}/on", ["one", subscription])
    answer = connection.request(agent, f"{signal}/on", ["two", subscription])
    assert error_message(answer) == (
        "Subscription id already held here by on with other arguments: every"
        " target, function and arguments needs its own id"
    )
    answer = connection.request(agent, f"{signal}/on_value", [subscription])
    assert "already held here by on" in error_message(answer)
    # what the id holds stays as it is
    connection.call(agent, f"{signal}/trigger", ["one", 1])
    connection.call(agent, f"{signal}/trigger", ["two", 2])
    connection.settle(agent)
    assert connection.events() == [[1]]


@pytest.mark.parametrize(
    "first, second", [("on", "add_listener"), ("add_listener", "on")]
)
def test_add_listener_is_on_under_one_id(agent, connection, first, second):
    # section 12.2: a client gives both one id, and the agent keeps one
    # registration for them, so the second declaration changes nothing (EV-5)
    emitter = f"Emitter/{connection.create(agent, 'Emitter')}"
    subscription = connection.subscription()
    assert (
        connection.call(agent, f"{emitter}/{first}", ["changed", subscription]) is True
    )
    assert (
        connection.call(agent, f"{emitter}/{second}", ["changed", subscription]) is True
    )
    listed = connection.call(agent, f"{emitter}/__registrations__")
    assert [(it["function"], len(it["subscriptions"])) for it in listed] == [(first, 1)]
    assert connection.call(agent, f"{emitter}/count", ["changed"]) == 1
    connection.call(agent, f"{emitter}/trigger", ["changed", 1])
    connection.settle(agent)
    assert connection.events() == [[1]]


@pytest.mark.parametrize("named", ["on", "add_listener"])
def test_a_registration_is_ended_under_either_name(agent, connection, named):
    # EV-20
    emitter = f"Emitter/{connection.create(agent, 'Emitter')}"
    connection.call(agent, f"{emitter}/on", ["changed", connection.subscription()])
    assert connection.call(agent, f"{emitter}/__end__", [named, ["changed"]]) is True
    assert connection.call(agent, f"{emitter}/count", ["changed"]) == 0
    assert connection.call(agent, f"{emitter}/__end__", [named, ["changed"]]) is False


def test_an_id_may_be_held_on_several_contexts(agent, connection, signal):
    other = f"Signal/{connection.create(agent, 'Signal')}"
    subscription = connection.subscription()
    connection.call(agent, f"{signal}/on", ["changed", subscription])
    connection.call(agent, f"{other}/on", ["changed", subscription])
    connection.call(agent, f"{other}/trigger", ["changed", 2])
    assert arrived(connection) == [[2]]


def test_an_id_of_a_client_before_protocol_4_may_hold_several_registrations(
    agent, connection, signal
):
    # VER-1: such clients derive their ids from less
    subscription = connection.subscription()
    connection.call(agent, f"{signal}/on", ["one", subscription], v=3)
    connection.call(agent, f"{signal}/on", ["two", subscription], v=3)
    connection.call(agent, f"{signal}/trigger", ["one", 1])
    connection.call(agent, f"{signal}/trigger", ["two", 2])
    assert arrived(connection, count=2) == [[1], [2]]


def test_what_a_registration_answers_is_its_value(agent, connection, other, sensor):
    # EV-7: the same for every declaration
    for subscriber in (connection, other):
        answer = subscriber.request(
            agent, f"{sensor}/on_above", [10, subscriber.subscription()]
        )
        assert answer["r"] == "above 10"


def test_a_declaration_is_answered_as_a_promise_while_the_first_call_runs(
    agent, connection, other, sensor
):
    # EV-7: one that arrives meanwhile shares the outcome
    first = connection.request(agent, f"{sensor}/on_slow", [connection.subscription()])
    second = other.request(agent, f"{sensor}/on_slow", [other.subscription()])
    assert first["r"].startswith("__p__") and second["r"].startswith("__p__")
    assert connection.answer(first["r"], "the first to settle")["r"] is True
    assert other.answer(second["r"], "the second to settle")["r"] is True
    assert connection.call(agent, f"{sensor}/stats")["calls"] == 1
    connection.call(agent, f"{sensor}/read", [6])
    connection.settle(agent)
    # both were greeted once the registration was live (EV-10)
    assert connection.events() == other.events() == [[5], [6]]


def test_when_the_first_call_fails_every_declaration_fails_and_nothing_is_kept(
    agent, connection, other, sensor
):
    # EV-7
    first = connection.request(
        agent, f"{sensor}/on_broken", [connection.subscription()]
    )
    second = other.request(agent, f"{sensor}/on_broken", [other.subscription()])
    for caller, promise in ((connection, first["r"]), (other, second["r"])):
        assert error_message(caller.answer(promise, "the outcome")) == "no sensor"
    assert connection.call(agent, f"{sensor}/__registrations__") == []


def test_an_event_function_the_class_does_not_list_is_not_called(
    agent, connection, sensor
):
    # CALL-1
    answer = connection.request(
        agent, f"{sensor}/_register", [connection.subscription()]
    )
    assert error_message(answer) == "Could not find function: _register"


def test_two_handlers_of_one_call_are_two_subscriptions(agent, connection, sensor):
    ids = [connection.subscription("reading"), connection.subscription("twice")]
    connection.call(agent, f"{sensor}/on_both", ids)
    connection.call(agent, f"{sensor}/read", [7])
    assert arrived(connection, "reading", 2) == [[5], [7]]
    assert arrived(connection, "twice", 2) == [[10], [14]]


def test_a_static_function_registers_on_its_class(agent, connection, other):
    for subscriber in (connection, other):
        subscriber.call(agent, "Sensor/on_any", [subscriber.subscription()])
    assert connection.call(agent, "Sensor/tell_all", ["news"]) == 1
    connection.settle(agent)
    assert connection.events() == other.events() == [["news"]]
    for subscriber in (connection, other):
        subscriber.call(agent, "Sensor/__unsubscribe__", [subscriber.subscription()])
    assert connection.call(agent, "Sensor/tell_all", ["nobody"]) == 0


# --- greeting ---


def test_every_new_subscription_is_greeted_once(agent, connection, other, sensor):
    # EV-10: the first one included, and nobody else with it
    connection.call(agent, f"{sensor}/on_reading", [connection.subscription()])
    assert arrived(connection) == [[5]]
    connection.call(agent, f"{sensor}/read", [6])
    other.call(agent, f"{sensor}/on_reading", [other.subscription()])
    assert arrived(other) == [[6]]
    connection.settle(agent)
    assert connection.events() == [[5], [6]]


def test_a_subscription_that_is_declared_again_is_not_greeted_again(
    agent, connection, sensor
):
    # EV-5
    for _ in range(2):
        connection.call(agent, f"{sensor}/on_reading", [connection.subscription()])
    connection.settle(agent)
    assert connection.events() == [[5]]


def test_a_greeting_that_fails_does_not_remove_the_subscription(
    agent, connection, sensor
):
    # EV-10
    assert connection.call(agent, f"{sensor}/on_grumpy", [connection.subscription()])
    connection.call(agent, f"{sensor}/read", [6])
    assert arrived(connection) == [[6]]


def test_without_a_greeting_nobody_is_greeted(agent, connection, signal):
    connection.call(agent, f"{signal}/on", ["changed", connection.subscription()])
    connection.call(agent, f"{signal}/trigger", ["changed", 1])
    late = connection.subscription("late")
    connection.call(agent, f"{signal}/on", ["changed", late])
    connection.settle(agent)
    assert connection.events("late") == []


# --- withdrawing and releasing ---


def test_unsubscribe_withdraws_what_the_sender_names(agent, connection, sensor):
    # EV-14
    for name in ("a", "b"):
        connection.call(agent, f"{sensor}/on_reading", [connection.subscription(name)])
    answer = connection.request(
        agent, "Sensor/__unsubscribe__", [connection.subscription("a")]
    )
    assert answer["r"] is True
    connection.call(agent, f"{sensor}/read", [6])
    connection.settle(agent)
    assert connection.events("a") == [[5]]
    assert connection.events("b") == [[5], [6]]


def test_unsubscribe_reaches_the_agent_on_the_topic_of_any_class(
    agent, connection, sensor
):
    # AG-2
    connection.call(agent, f"{sensor}/on_reading", [connection.subscription()])
    assert connection.call(agent, "Calc/__unsubscribe__", [connection.subscription()])
    assert connection.call(agent, f"{sensor}/stats")["handlers"] == 0


def test_unsubscribe_withdraws_only_what_is_the_senders(
    agent, connection, other, sensor
):
    connection.call(agent, f"{sensor}/on_reading", [connection.subscription()])
    assert other.call(agent, "Sensor/__unsubscribe__", [connection.subscription()])
    connection.call(agent, f"{sensor}/read", [6])
    assert arrived(connection, count=2) == [[5], [6]]


@pytest.mark.parametrize(
    "args", [[], ["__e__nobody"], [5, None, {"id": 1}, {"id": "x", "context": "y"}]]
)
def test_unsubscribe_of_what_nobody_holds_is_answered_with_true(
    agent, connection, args
):
    assert connection.call(agent, "Calc/__unsubscribe__", args) is True


def test_a_subscription_of_all_instances_is_withdrawn_from_one_of_them(
    start_agent, connection
):
    # EV-14: it holds one id on every instance of the class
    agent = start_agent()
    names = [connection.create(agent, "Sensor", n) for n in (1, 2)]
    subscription = connection.subscription()
    connection.call(agent, "Sensor/__callAll__", ["on_reading", subscription])
    entry = {"id": subscription, "context": names[0]}
    assert connection.call(agent, "Sensor/__unsubscribe__", [entry]) is True
    for name in names:
        connection.call(agent, f"Sensor/{name}/read", [9])
    connection.settle(agent)
    # each was greeted, and the one that is still subscribed tells its reading
    assert sorted(connection.events()) == sorted(
        [[names[0], 1], [names[1], 2], [names[1], 9]]
    )


def test_the_last_subscription_that_leaves_releases_the_registration(
    agent, connection, other, sensor
):
    # EV-11: once, and not before
    for subscriber in (connection, other):
        subscriber.call(agent, f"{sensor}/on_reading", [subscriber.subscription()])
    connection.call(agent, "Sensor/__unsubscribe__", [connection.subscription()])
    assert connection.call(agent, f"{sensor}/stats")["released"] == 0
    connection.call(agent, f"{sensor}/read", [6])
    assert arrived(other, count=2) == [[5], [6]]
    other.call(agent, "Sensor/__unsubscribe__", [other.subscription()])
    assert connection.call(agent, f"{sensor}/stats") == {
        "handlers": 0,
        "calls": 1,
        "released": 1,
    }
    assert connection.call(agent, f"{sensor}/__registrations__") == []


def test_a_released_registration_is_registered_anew_for_who_comes_next(
    agent, connection, sensor
):
    connection.call(agent, f"{sensor}/on_reading", [connection.subscription()])
    connection.call(agent, "Sensor/__unsubscribe__", [connection.subscription()])
    connection.call(agent, f"{sensor}/on_reading", [connection.subscription("again")])
    assert connection.call(agent, f"{sensor}/stats")["calls"] == 2
    assert arrived(connection, "again") == [[5]]


def test_an_event_emitter_takes_its_listener_back_when_the_last_one_left(
    agent, connection, other, emitter
):
    # EV-12: what Python has to undo on()
    for subscriber in (connection, other):
        subscriber.call(agent, f"{emitter}/on", ["changed", subscriber.subscription()])
    assert connection.call(agent, f"{emitter}/count", ["changed"]) == 1
    connection.call(agent, "Emitter/__unsubscribe__", [connection.subscription()])
    assert connection.call(agent, f"{emitter}/count", ["changed"]) == 1
    other.call(agent, "Emitter/__unsubscribe__", [other.subscription()])
    assert connection.call(agent, f"{emitter}/count", ["changed"]) == 0


def test_the_twin_of_an_event_function_releases_it(agent, connection, signal):
    # EV-12: off for on, off_<name> for on_<name>, with the same arguments
    connection.call(agent, f"{signal}/on", ["changed", connection.subscription("a")])
    connection.call(agent, f"{signal}/on_value", [connection.subscription("b")])
    assert connection.call(agent, f"{signal}/count", ["changed"]) == 1
    assert connection.call(agent, f"{signal}/handlers") == 1
    ids = [connection.subscription("a"), connection.subscription("b")]
    connection.call(agent, "Signal/__unsubscribe__", ids)
    assert connection.call(agent, f"{signal}/count", ["changed"]) == 0
    assert connection.call(agent, f"{signal}/handlers") == 0


def test_a_registration_nobody_can_undo_is_kept_silent_and_used_again(
    agent, connection, sensor
):
    # EV-12
    connection.call(agent, f"{sensor}/subscribe", [connection.subscription()])
    connection.call(agent, "Sensor/__unsubscribe__", [connection.subscription()])
    listed = connection.call(agent, f"{sensor}/__registrations__")
    assert [(entry["function"], entry["state"]) for entry in listed] == [
        ("subscribe", "silent")
    ]
    connection.call(agent, f"{sensor}/read", [6])
    connection.settle(agent)
    assert connection.events() == []
    connection.call(agent, f"{sensor}/subscribe", [connection.subscription("again")])
    connection.call(agent, f"{sensor}/read", [7])
    assert arrived(connection, "again") == [[7]]
    assert connection.call(agent, f"{sensor}/stats")["calls"] == 1


def test_a_release_that_fails_does_not_keep_the_registration(agent, connection, sensor):
    # EV-13
    connection.call(agent, f"{sensor}/on_sticky", [connection.subscription()])
    connection.call(agent, "Sensor/__unsubscribe__", [connection.subscription()])
    assert connection.call(agent, f"{sensor}/__registrations__") == []
    # its handler is silent, whatever the code behind it still does (EV-9)
    connection.call(agent, f"{sensor}/read", [6])
    connection.settle(agent)
    assert connection.events() == []
    assert agent.is_running


def test_no_event_arrives_after_its_listener_was_removed(agent, connection, signal):
    # EV-16: a remover with a subscription id
    subscription = connection.subscription()
    connection.call(agent, f"{signal}/on", ["changed", subscription])
    connection.call(agent, f"{signal}/trigger", ["changed", 1])
    assert connection.call(agent, f"{signal}/off", ["changed", subscription]) is True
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


def test_a_remover_withdraws_what_it_names_with_its_own_arguments(
    agent, connection, signal
):
    # EV-16: off("one", id) undoes on("one", id), not on("two", id)
    subscription = connection.subscription()
    for event in ("one", "two"):
        connection.call(agent, f"{signal}/on", [event, subscription], v=3)
    connection.call(agent, f"{signal}/off", ["one", subscription], v=3)
    for event in ("one", "two"):
        connection.call(agent, f"{signal}/trigger", [event, event])
    connection.settle(agent)
    assert connection.events() == [["two"]]


def test_a_remover_is_never_called(agent, connection, emitter):
    # EV-16: remove_listener of pyee would raise for what is no listener of it
    subscription = connection.subscription()
    connection.call(agent, f"{emitter}/on", ["changed", subscription])
    for remover in ("remove_listener", "off", "removeListener"):
        assert connection.call(agent, f"{emitter}/{remover}", ["changed", subscription])
    assert connection.call(agent, f"{emitter}/count", ["changed"]) == 0


def test_removing_a_listener_that_was_never_added_is_answered_with_true(
    agent, connection, signal
):
    subscription = connection.subscription()
    assert connection.call(agent, f"{signal}/off", ["changed", subscription]) is True
    connection.call(agent, f"{signal}/on", ["changed", subscription])
    connection.call(agent, f"{signal}/trigger", ["changed", 1])
    assert arrived(connection) == [[1]]


def test_the_twin_of_an_event_function_is_its_remover(agent, connection, signal):
    # EV-16: off_<name> for on_<name>
    subscription = connection.subscription()
    connection.call(agent, f"{signal}/on_value", [subscription])
    connection.call(agent, f"{signal}/set_value", [5])
    assert connection.call(agent, f"{signal}/off_value", [subscription]) is True
    assert connection.call(agent, f"{signal}/handlers") == 0
    connection.call(agent, f"{signal}/set_value", [6])
    connection.settle(agent)
    assert connection.events() == [[5]]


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


def test_remove_all_listeners_leaves_those_of_others(agent, connection, other, emitter):
    for subscriber in (connection, other):
        subscriber.call(agent, f"{emitter}/on", ["changed", subscriber.subscription()])
    connection.call(agent, f"{emitter}/remove_all_listeners", ["changed"])
    connection.call(agent, f"{emitter}/trigger", ["changed", 1])
    connection.settle(agent)
    assert connection.events() == []
    assert other.events() == [[1]]


def test_removing_what_is_no_listener_of_the_sender_is_answered_with_true(
    agent, connection, emitter, signal
):
    # CALL-9: there is nothing of the sender's to remove, and nothing is called
    assert (
        connection.call(agent, f"{emitter}/remove_listener", ["changed", "x"]) is True
    )
    assert connection.call(agent, f"{signal}/off", ["changed", None]) is True


# --- ending ---


def test_a_registration_its_source_ends_tells_every_subscription(
    agent, connection, other, sensor
):
    # EV-17, EV-18
    for subscriber in (connection, other):
        subscriber.call(agent, f"{sensor}/on_reading", [subscriber.subscription()])
    connection.call(agent, f"{sensor}/end", ["worn out"])
    name = sensor.split("/")[1]
    for subscriber in (connection, other):
        until(lambda: notices(subscriber), "the ended notice")
        assert notices(subscriber) == [
            {
                "i": subscriber.subscription(),
                "end": {"reason": "worn out", "by": "source", "context": name},
                "v": PROTOCOL,
            }
        ]
    assert connection.call(agent, f"{sensor}/stats")["released"] == 1
    assert connection.call(agent, f"{sensor}/__registrations__") == []


def test_a_source_that_gives_no_reason_just_ended(agent, connection, sensor):
    connection.call(agent, f"{sensor}/on_reading", [connection.subscription()])
    connection.call(agent, f"{sensor}/end")
    until(lambda: notices(connection), "the ended notice")
    assert notices(connection)[0]["end"]["reason"] == "ended"


def test_a_registration_whose_source_failed_says_so(agent, connection, sensor):
    # EV-18
    connection.call(agent, f"{sensor}/on_reading", [connection.subscription()])
    connection.call(agent, f"{sensor}/fail", ["broke"])
    until(lambda: notices(connection), "the ended notice")
    assert notices(connection)[0]["end"] == {
        "reason": "broke",
        "by": "source",
        "failed": True,
        "context": sensor.split("/")[1],
    }


def test_a_subscription_before_protocol_4_is_not_told_that_it_ended(
    agent, connection, sensor
):
    # EV-17: its client would call the handler without arguments
    connection.call(agent, f"{sensor}/on_reading", [connection.subscription()], v=3)
    connection.call(agent, f"{sensor}/end", ["worn out"])
    connection.settle(agent)
    assert notices(connection) == []
    assert connection.call(agent, f"{sensor}/stats")["handlers"] == 0


def test_no_event_arrives_after_the_end(agent, connection, sensor):
    connection.call(agent, f"{sensor}/on_reading", [connection.subscription()])
    connection.call(agent, f"{sensor}/end")
    connection.call(agent, f"{sensor}/read", [6])
    connection.settle(agent)
    assert connection.events() == [[5]]


def test_a_request_ends_a_registration_for_all_its_subscriptions(
    agent, connection, other, sensor
):
    # EV-20
    for subscriber in (connection, other):
        subscriber.call(agent, f"{sensor}/on_above", [10, subscriber.subscription()])
    assert (
        connection.call(agent, f"{sensor}/__end__", ["on_above", [10], "anna"]) is True
    )
    for subscriber in (connection, other):
        until(lambda: notices(subscriber), "the ended notice")
        assert notices(subscriber)[0]["end"] == {
            "reason": "ended",
            "by": "anna",
            "context": sensor.split("/")[1],
        }
    assert connection.call(agent, f"{sensor}/stats")["handlers"] == 0


@pytest.mark.parametrize(
    "args", [["on_above", [11]], ["on_reading", []], ["doesNotExist"], []]
)
def test_ending_what_is_not_registered_answers_false(agent, connection, sensor, args):
    connection.call(agent, f"{sensor}/on_above", [10, connection.subscription()])
    assert connection.call(agent, f"{sensor}/__end__", args) is False
    assert connection.call(agent, f"{sensor}/stats")["handlers"] == 1


def test_a_withdrawal_is_not_told_as_an_end(agent, connection, other, sensor):
    for subscriber in (connection, other):
        subscriber.call(agent, f"{sensor}/on_reading", [subscriber.subscription()])
    connection.call(agent, "Sensor/__unsubscribe__", [connection.subscription()])
    other.call(agent, "Sensor/__unsubscribe__", [other.subscription()])
    connection.settle(agent)
    assert notices(connection) == notices(other) == []


def test_the_events_of_a_deleted_instance_end_without_a_notice(
    agent, connection, sensor
):
    # INST-6: a loss, which nobody decided
    connection.call(agent, f"{sensor}/on_reading", [connection.subscription()])
    name = sensor.split("/")[1]
    assert connection.call(agent, "Sensor/__delete__", [name]) is True
    # a new instance of that name is nobody's yet
    connection.create(agent, "Sensor", name=name)
    connection.call(agent, f"{sensor}/read", [6])
    connection.settle(agent)
    assert connection.events() == [[5]]
    assert notices(connection) == []


# --- listing ---


def test_the_registrations_of_an_instance_are_listed(start_agent, connection, other):
    # EV-19
    agent = start_agent()
    sensor = f"Sensor/{connection.create(agent, 'Sensor', 5)}"
    mine, theirs = connection.subscription(), other.subscription()
    connection.call(agent, f"{sensor}/on_above", [10, mine], l={mine: {"app": "panel"}})
    other.call(agent, "Sensor/__callAll__", ["on_above", 10, theirs])
    connection.call(agent, f"{sensor}/read", [15])
    connection.call(agent, f"{sensor}/read", [16])
    listed = connection.call(agent, f"{sensor}/__registrations__")
    assert len(listed) == 1
    assert {key: listed[0][key] for key in listed[0] if key != "rate"} == {
        "function": "on_above",
        "args": [10],
        "state": "live",
        "subscriptions": [
            {"label": {"app": "panel"}, "callAll": False},
            {"label": None, "callAll": True},
        ],
        "events": 2,
    }
    assert 0 < listed[0]["rate"] <= 2


def test_subscription_ids_are_never_listed(agent, connection, sensor):
    # EV-3: they are secrets of their connection
    connection.call(agent, f"{sensor}/on_reading", [connection.subscription()])
    listed = connection.request(agent, f"{sensor}/__registrations__")
    assert connection.id not in str(listed["r"])


def test_the_latest_label_of_a_subscription_counts(agent, connection, sensor):
    # CL-7
    mine = connection.subscription()
    for label in ("first", {"app": "second"}):
        connection.call(agent, f"{sensor}/on_reading", [mine], l={mine: label})
    listed = connection.call(agent, f"{sensor}/__registrations__")
    assert listed[0]["subscriptions"] == [
        {"label": {"app": "second"}, "callAll": False}
    ]


def test_the_registrations_of_a_class_are_its_static_ones(agent, connection, sensor):
    connection.call(agent, f"{sensor}/on_reading", [connection.subscription("a")])
    connection.call(agent, "Sensor/on_any", [connection.subscription("b")])
    listed = connection.call(agent, "Sensor/__registrations__")
    assert [entry["function"] for entry in listed] == ["on_any"]
    connection.call(agent, "Sensor/__unsubscribe__", [connection.subscription("b")])
    assert connection.call(agent, "Sensor/__registrations__") == []


def test_the_registrations_of_an_isolated_instance_are_its_owners(
    agent, connection, other
):
    # INST-3
    name = connection.create(agent, "Sensor", is_isolated=True)
    connection.call(agent, f"Sensor/{name}/on_reading", [connection.subscription()])
    refusal = f"Instance '{name}' is isolated to another connection"
    answer = other.request(agent, f"Sensor/{name}/__registrations__")
    assert error_message(answer) == refusal
    answer = other.request(agent, f"Sensor/{name}/__end__", ["on_reading", []])
    assert error_message(answer) == refusal
    assert len(connection.call(agent, f"Sensor/{name}/__registrations__")) == 1


# --- one-shots, and what cannot travel ---


def test_a_one_shot_is_no_subscription(agent, connection, emitter):
    # EV-21
    answer = connection.request(
        agent, f"{emitter}/once", ["changed", connection.subscription()]
    )
    assert answer.get("e") is None
    assert connection.call(agent, f"{emitter}/__registrations__") == []
    connection.call(agent, f"{emitter}/trigger", ["changed", 1])
    connection.call(agent, f"{emitter}/trigger", ["changed", 2])
    connection.settle(agent)
    assert connection.events() == [[1]]


def test_an_event_json_cannot_encode_is_told_to_a_subscription_of_protocol_4(
    agent, connection, sensor
):
    # EV-22: an undeliverable notice in place of the event, and it stays
    connection.call(agent, f"{sensor}/on_reading", [connection.subscription()])
    connection.request(agent, f"{sensor}/read_a_set")
    until(lambda: notices(connection), "the notice")
    assert notices(connection) == [
        {
            "i": connection.subscription(),
            "e": {
                "message": "The arguments of this event cannot be encoded as JSON:"
                " Object of type set is not JSON serializable"
            },
            "v": PROTOCOL,
        }
    ]
    connection.call(agent, f"{sensor}/read", [6])
    assert arrived(connection, count=2) == [[5], [6]]


def test_an_event_json_cannot_encode_is_not_told_to_an_older_subscription(
    agent, connection, sensor
):
    connection.call(agent, f"{sensor}/on_reading", [connection.subscription()], v=3)
    connection.request(agent, f"{sensor}/read_a_set")
    connection.call(agent, f"{sensor}/read", [6])
    connection.settle(agent)
    assert notices(connection) == []
    assert connection.events() == [[5], [6]]


def test_a_request_to_show_presence_is_answered_with_true(agent, connection):
    # AG-14: how clients of vrpc-js 3.19.0 answer a probe
    assert connection.request(agent, "Calc/__present__")["r"] is True
    assert connection.request(agent, "DoesNotExist/__present__")["r"] is True


def test_events_are_sent_from_a_thread_of_the_program(agent, connection):
    promises = f"Promises/{connection.create(agent, 'Promises')}"
    subscription = connection.subscription()
    connection.call(agent, f"{promises}/emit_from_thread", [subscription, 7])
    assert arrived(connection, count=2) == [[7], [7]]
