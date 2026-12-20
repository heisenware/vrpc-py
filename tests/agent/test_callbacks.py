"""Functions a caller passes to be called back once or a few times (protocol, 9.3)"""

import pytest

from tests.harness import PROTOCOL, until


@pytest.fixture
def caller(agent, connection):
    return f"Caller/{connection.create(agent, 'Caller')}"


def called(connection, i, times=1):
    return until(
        lambda: len(connection.callbacks(i)) >= times and connection.callbacks(i),
        f"the callback {i}",
        5,
    )


def test_a_callback_is_published_to_the_sender_under_its_id(agent, connection, caller):
    # CALL-5
    connection.call(agent, f"{caller}/call", ["__f__mine-1", 1, "two"])
    assert called(connection, "__f__mine-1") == [[1, "two"]]


def test_a_callback_message_carries_nothing_of_the_request(agent, connection, caller):
    connection.call(agent, f"{caller}/call", ["__f__mine", 1])
    called(connection, "__f__mine")
    message = next(a for a in connection.answers() if a["i"] == "__f__mine")
    assert message == {"a": [1], "i": "__f__mine", "v": PROTOCOL}


def test_a_callback_without_arguments_has_an_empty_list(agent, connection, caller):
    connection.call(agent, f"{caller}/call", ["__f__mine"])
    assert called(connection, "__f__mine") == [[]]


def test_a_callback_called_twice_arrives_twice_in_order(agent, connection, caller):
    connection.call(agent, f"{caller}/call_twice", ["__f__twice"])
    assert called(connection, "__f__twice", 2) == [[1], [2]]


def test_two_callbacks_of_one_call_arrive_under_their_own_ids(
    agent, connection, caller
):
    connection.call(agent, f"{caller}/call_both", ["__f__a", "__f__b"])
    assert called(connection, "__f__a") == [["first"]]
    assert called(connection, "__f__b") == [["second"]]


def test_a_callback_may_be_called_after_the_call_was_answered(
    agent, connection, caller
):
    connection.call(agent, f"{caller}/call_after", ["__f__late", "late", 0.2])
    assert connection.callbacks("__f__late") == []
    assert called(connection, "__f__late") == [["late"]]


@pytest.mark.parametrize(
    "value",
    [None, True, 0, 1.5, "", "größer ✓", [], {}, [1, [2]], {"a": {"b": None}}],
    ids=repr,
)
def test_a_callback_carries_what_it_was_called_with(agent, connection, caller, value):
    connection.call(agent, f"{caller}/call", ["__f__value", value])
    assert called(connection, "__f__value") == [[value]]


def test_a_callback_goes_to_the_caller_alone(agent, connection, other, caller):
    connection.call(agent, f"{caller}/call", ["__f__mine", "secret"])
    called(connection, "__f__mine")
    other.settle(agent)
    assert other.callbacks("__f__mine") == []


def test_two_connections_may_use_the_same_callback_id(agent, connection, other, caller):
    connection.call(agent, f"{caller}/call", ["__f__same", "one"])
    other.call(agent, f"{caller}/call", ["__f__same", "two"])
    assert called(connection, "__f__same") == [["one"]]
    assert called(other, "__f__same") == [["two"]]


def test_a_static_function_takes_a_callback(agent, connection):
    connection.call(agent, "Caller/call_static", ["__f__static", 5])
    assert called(connection, "__f__static") == [[5]]


def test_a_callback_is_called_from_a_thread_of_the_program(agent, connection):
    promises = f"Promises/{connection.create(agent, 'Promises')}"
    connection.call(agent, f"{promises}/call_from_thread", ["__f__thread", 7])
    assert called(connection, "__f__thread") == [[7]]


def test_a_callback_json_cannot_encode_is_told_to_a_caller_of_protocol_4(
    agent, connection, caller
):
    # CALL-10: an undeliverable notice in place of the callback
    answer = connection.request(agent, f"{caller}/call_with_a_set", ["__f__set"], v=4)
    assert answer.get("e") is None
    notice = connection.answer("__f__set", "the notice")
    assert notice == {
        "i": "__f__set",
        "e": {
            "message": "The arguments of this callback cannot be encoded as JSON:"
            " Object of type set is not JSON serializable"
        },
        "v": PROTOCOL,
    }


def test_a_callback_json_cannot_encode_is_not_told_to_an_older_caller(
    agent, connection, caller
):
    # its client would call the callback without arguments
    answer = connection.request(agent, f"{caller}/call_with_a_set", ["__f__set"], v=3)
    assert answer.get("e") is None
    connection.settle(agent)
    assert not [a for a in connection.answers() if a["i"] == "__f__set"]
    connection.call(agent, f"{caller}/call", ["__f__fine", 1])
    assert called(connection, "__f__fine") == [[1]]
