"""How an agent answers requests (protocol, sections 6 and 9)"""

import pytest

from tests.harness import PROTOCOL, RemoteError, error_message


@pytest.fixture
def calc(agent, connection):
    return f"Calc/{connection.create(agent, 'Calc')}"


def test_a_call_is_answered_with_the_result(agent, connection, calc):
    answer = connection.request(agent, f"{calc}/add", [5])
    assert answer["r"] == 5
    assert answer.get("e") is None


def test_an_answer_is_result_id_and_version_and_nothing_of_the_request(
    agent, connection, calc
):
    # MSG-6
    answer = connection.request(agent, f"{calc}/add", [5], i="mine")
    assert answer == {"r": 5, "i": "mine", "v": PROTOCOL}


def test_an_error_is_answered_without_a_result(agent, connection, calc):
    answer = connection.request(agent, f"{calc}/fail", ["no"], i="mine")
    assert answer == {"e": {"message": "no"}, "i": "mine", "v": PROTOCOL}


def test_a_function_that_returns_nothing_is_answered_without_a_result(
    agent, connection, calc
):
    answer = connection.request(agent, f"{calc}/nothing", i="mine")
    assert answer == {"i": "mine", "v": PROTOCOL}


def test_the_second_answer_of_a_promise_is_result_id_and_version(
    agent, connection, calc
):
    promise = connection.request(agent, f"{calc}/later", ["done"])["r"]
    second = connection.answer(promise, "the second answer")
    assert second == {"r": "done", "i": promise, "v": PROTOCOL}
    promise = connection.request(agent, f"{calc}/fail_later", ["no"])["r"]
    second = connection.answer(promise, "the second answer")
    assert second == {"e": {"message": "no"}, "i": promise, "v": PROTOCOL}


@pytest.mark.parametrize(
    "sender",
    [
        "other/somebody/secret",
        "test/somebody",
        "test/somebody/secret/more",
        "test//secret",
        "test/somebody/",
        "test/+/secret",
        "test/somebody/#",
        "test/somebody/__agentInfo__",
        5,
        ["test/somebody/secret"],
    ],
    ids=repr,
)
def test_a_request_whose_sender_is_no_connection_of_the_domain_is_ignored(
    agent, connection, calc, sender
):
    # MSG-2, SEC-2: there is no safe place to answer, so nothing is done
    connection.send(agent, f"{calc}/add", [1], s=sender)
    assert connection.call(agent, f"{calc}/value") == 0


@pytest.mark.parametrize(
    "function", ["_hidden", "__init__", "__class__", "__dict__", "version", "name"]
)
def test_only_the_functions_the_class_info_lists_are_reached(
    agent, connection, calc, function
):
    # CALL-1, SEC-3: whatever the object behind the instance happens to have
    answer = connection.request(agent, f"{calc}/{function}")
    assert error_message(answer) == f"Could not find function: {function}"


def test_what_an_event_emitter_does_to_its_listeners_is_not_offered(agent, connection):
    # SEC-3: an emit would fake events to every subscriber
    info = connection.class_info(agent, "Emitter")
    offered = {"on", "add_listener", "once", "remove_listener", "remove_all_listeners"}
    assert set(info["memberFunctions"]) == offered | {"trigger", "count"}
    emitter = f"Emitter/{connection.create(agent, 'Emitter')}"
    for function in ("emit", "listeners", "event_names", "listens_to"):
        answer = connection.request(agent, f"{emitter}/{function}", ["changed"])
        assert error_message(answer) == f"Could not find function: {function}"


def test_the_answer_carries_the_id_of_the_request(agent, connection, calc):
    for i in ("mine", "with/slash and space", 17):
        assert connection.request(agent, f"{calc}/value", i=i)["i"] == i


def test_the_answer_goes_to_the_sender_alone(agent, connection, other, calc):
    connection.call(agent, f"{calc}/add", [1])
    other.call(agent, "Calc/version")
    assert len(other.answers()) == 1


def test_an_instance_keeps_its_state_between_calls(agent, connection, calc):
    assert [connection.call(agent, f"{calc}/add", [x]) for x in (1, 2, 3)] == [1, 3, 6]
    assert connection.call(agent, f"{calc}/value") == 6


def test_arguments_arrive_in_order(agent, connection, calc):
    args = [1, "two", [3], {"four": 4}, None, True, 2.5]
    assert connection.call(agent, f"{calc}/collect", args) == args


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        False,
        0,
        -1,
        2**53,
        1.5,
        "",
        "text",
        "größer ✓ 日本",
        "__static__",
        [],
        {},
        [[1, [2, [3]]], {"a": {"b": [None]}}],
        {"with space": 1, "ü": 2},
    ],
    ids=repr,
)
def test_a_value_comes_back_as_it_was_sent(agent, connection, calc, value):
    assert connection.call(agent, f"{calc}/echo", [value]) == value


def test_a_large_value_comes_back_as_it_was_sent(agent, connection, calc):
    value = "x" * 500_000
    assert connection.call(agent, f"{calc}/echo", [value]) == value


def test_arguments_left_out_take_their_defaults(agent, connection, calc):
    assert connection.call(agent, f"{calc}/defaults", [1]) == [1, 2, "three"]
    assert connection.call(agent, f"{calc}/defaults", [1, 5]) == [1, 5, "three"]
    assert connection.call(agent, f"{calc}/defaults", [1, 5, 6]) == [1, 5, 6]


def test_a_function_that_returns_nothing_is_answered(agent, connection, calc):
    answer = connection.request(agent, f"{calc}/nothing")
    assert answer.get("r") is None
    assert answer.get("e") is None


def test_an_exception_is_answered_as_an_error_with_its_message(
    agent, connection, calc
):
    answer = connection.request(agent, f"{calc}/fail", ["out of range"])
    assert error_message(answer) == "out of range"
    assert answer.get("r") is None


def test_an_error_is_an_object_with_a_message(agent, connection, calc):
    # MSG-7, as vrpc-js answers since 3.x
    assert connection.request(agent, f"{calc}/fail", ["no"])["e"]["message"] == "no"


def test_a_failed_call_leaves_the_instance_usable(agent, connection, calc):
    connection.request(agent, f"{calc}/fail")
    assert connection.call(agent, f"{calc}/add", [2]) == 2


@pytest.mark.parametrize("args", [[], [1, 2]], ids=["too few", "too many"])
def test_a_wrong_number_of_arguments_is_answered_with_an_error(
    agent, connection, calc, args
):
    assert "add()" in error_message(connection.request(agent, f"{calc}/add", args))
    assert connection.call(agent, f"{calc}/value") == 0


def test_an_unknown_function_of_an_instance_is_answered_with_an_error(
    agent, connection, calc
):
    answer = connection.request(agent, f"{calc}/doesNotExist")
    assert error_message(answer) == "Could not find function: doesNotExist"


def test_a_request_for_an_unknown_instance_is_not_answered(agent, connection):
    # CALL-3: no agent subscribes its topic
    i = connection.send(agent, "Calc/nobody/value")
    assert connection.is_unanswered(i, agent)


def test_a_static_function_is_called_on_the_class(agent, connection):
    assert connection.call(agent, "Calc/version") == "1.0"
    assert connection.call(agent, "Calc/multiply", [6, 7]) == 42


def test_a_classmethod_is_called_as_a_static_function(agent, connection):
    assert connection.call(agent, "Calc/name", timeout=2) == "Calc"


def test_a_static_function_a_class_inherits_is_called(agent, connection):
    assert connection.call(agent, "Derived/inherited_static", timeout=2) == (
        "base static"
    )


def test_inherited_and_overridden_functions_are_called(agent, connection):
    name = connection.create(agent, "Derived")
    assert connection.call(agent, f"Derived/{name}/inherited") == "base"
    assert connection.call(agent, f"Derived/{name}/overridden") == "derived"
    assert connection.call(agent, f"Derived/{name}/own") == "own"


def test_a_request_for_an_unknown_static_function_is_not_answered(agent, connection):
    i = connection.send(agent, "Calc/doesNotExist")
    assert connection.is_unanswered(i, agent)


def test_a_member_function_is_no_static_function(agent, connection):
    # there is no instance it could be called on
    i = connection.send(agent, "Calc/value")
    assert connection.is_unanswered(i, agent)


def test_a_coroutine_is_answered_as_a_promise(agent, connection, calc):
    # CALL-6
    first = connection.request(agent, f"{calc}/later", ["done"], timeout=2)
    assert first["r"].startswith("__p__")
    second = connection.answer(first["r"], "the second answer")
    assert second["r"] == "done"
    assert second.get("e") is None


def test_a_coroutine_that_raises_is_answered_with_its_error(agent, connection, calc):
    first = connection.request(agent, f"{calc}/fail_later", ["too late"], timeout=2)
    assert first["r"].startswith("__p__")
    second = connection.answer(first["r"], "the second answer")
    assert error_message(second) == "too late"


def test_the_error_of_a_promise_comes_without_a_result(agent, connection, calc):
    first = connection.request(agent, f"{calc}/fail_later", timeout=2)
    assert "r" not in connection.answer(first["r"], "the second answer")


def test_a_static_coroutine_is_answered_as_a_promise(agent, connection):
    assert connection.call(agent, "Calc/multiply_later", [3, 4], timeout=2) == 12


def test_pending_promises_have_ids_of_their_own(agent, connection, calc):
    ids = [
        connection.request(agent, f"{calc}/later", [n, 0.2], timeout=2)["r"]
        for n in range(5)
    ]
    assert len(set(ids)) == 5
    for n, promise in enumerate(ids):
        assert connection.answer(promise, "a result")["r"] == n


def test_a_coroutine_does_not_keep_other_calls_waiting(agent, connection, calc):
    slow = connection.request(agent, f"{calc}/later", ["slow", 1], timeout=2)["r"]
    assert connection.call(agent, f"{calc}/later", ["fast", 0.01]) == "fast"
    assert connection.call(agent, f"{calc}/add", [1]) == 1
    assert not [a for a in connection.answers() if a["i"] == slow]
    assert connection.answer(slow, "the slow result")["r"] == "slow"


@pytest.mark.parametrize("kind", ["coroutine", "future", "task", "thread"])
def test_what_python_has_for_a_promise_is_answered_as_one(agent, connection, kind):
    # a coroutine, a future, a task, and the future of a pool of threads
    promises = f"Promises/{connection.create(agent, 'Promises')}"
    first = connection.request(agent, f"{promises}/{kind}", ["done"])
    assert first["r"].startswith("__p__")
    assert connection.answer(first["r"], "the second answer")["r"] == "done"


def test_a_future_that_fails_is_answered_with_its_error(agent, connection):
    promises = f"Promises/{connection.create(agent, 'Promises')}"
    with pytest.raises(RemoteError, match="too late"):
        connection.call(agent, f"{promises}/failing_future", ["too late"])


def test_a_task_that_was_cancelled_is_answered_with_an_error(agent, connection):
    promises = f"Promises/{connection.create(agent, 'Promises')}"
    with pytest.raises(RemoteError):
        connection.call(agent, f"{promises}/cancelled_task")


def test_work_handed_to_a_thread_does_not_keep_other_calls_waiting(agent, connection):
    promises = f"Promises/{connection.create(agent, 'Promises')}"
    slow = connection.request(agent, f"{promises}/to_thread", [1])["r"]
    assert connection.call(agent, "Calc/version") == "1.0"
    assert not [a for a in connection.answers() if a["i"] == slow]
    assert connection.answer(slow, "the slow result")["r"] == "done"


def test_the_ids_of_promises_differ_from_agent_to_agent(start_agent, connection):
    # CALL-6: answers reach a sender on one topic, whoever sends them
    ids = []
    for _ in range(2):
        agent = start_agent()
        promises = f"Promises/{connection.create(agent, 'Promises')}"
        ids.append(connection.request(agent, f"{promises}/coroutine", [1])["r"])
    assert ids[0] != ids[1]


def test_a_result_json_cannot_encode_is_answered(agent, connection, calc):
    # vrpc-js of protocol 3 answered "__vrpc::not-serializable__", protocol 4
    # asks for an error (MSG-8): either way the caller is not left waiting
    answer = connection.request(agent, f"{calc}/unserializable", timeout=2)
    assert error_message(answer) or answer["r"] == "__vrpc::not-serializable__"


def test_calls_of_two_connections_do_not_mix(agent, connection, other):
    mine = f"Calc/{connection.create(agent, 'Calc', 100)}"
    theirs = f"Calc/{other.create(agent, 'Calc', 200)}"
    sent = [
        (caller, caller.send(agent, f"{target}/add", [1]))
        for _ in range(10)
        for caller, target in ((connection, mine), (other, theirs))
    ]
    results = [caller.answer(i)["r"] for caller, i in sent]
    assert results[0::2] == list(range(101, 111))
    assert results[1::2] == list(range(201, 211))


def test_requests_are_served_in_the_order_they_arrive(agent, connection, calc):
    ids = [connection.send(agent, f"{calc}/add", [1]) for _ in range(200)]
    connection.answer(ids[-1])
    results = {a["i"]: a["r"] for a in connection.answers()}
    assert [results[i] for i in ids] == list(range(1, 201))


def test_the_topic_decides_what_is_called_not_the_payload(agent, connection, calc):
    # MSG-1: a broker can authorize topics, not payloads
    other = f"Calc/{connection.create(agent, 'Calc', 50)}"
    answer = connection.request(
        agent, f"{calc}/add", [1], c=other.split("/")[1], f="value"
    )
    assert answer["r"] == 1
    assert connection.call(agent, f"{other}/value") == 50


def test_a_request_without_arguments_counts_as_none(agent, connection, calc):
    # MSG-3
    assert connection.request(agent, f"{calc}/value", a=None)["r"] == 0


@pytest.mark.parametrize("args", ["x", {"0": 1}, 5], ids=repr)
def test_arguments_that_are_no_list_are_answered_with_an_error(
    agent, connection, calc, args
):
    # MSG-3
    answer = connection.request(agent, f"{calc}/echo", a=args, timeout=2)
    assert error_message(answer) == "The arguments of a request must be an array"


def test_a_number_json_does_not_know_travels_as_null(agent, connection):
    # as vrpc-js writes it: infinity, which Python would write as a word no
    # other language reads
    answer = connection.request(agent, "Calc/multiply", [1e308, 10], timeout=2)
    assert "e" not in answer
    assert answer.get("r") is None


@pytest.mark.parametrize(
    "payload",
    ["", "no json", "[1, 2]", "5", '"text"', "null", "{", '{"a": [], "i": 1}'],
    ids=repr,
)
def test_a_payload_that_is_no_request_harms_nobody(agent, connection, calc, payload):
    # TR-5
    connection.publish(f"{agent.topic}/{calc}/add", payload)
    assert connection.call(agent, f"{calc}/value") == 0
    assert agent.is_running


def test_a_request_without_sender_harms_nobody(agent, connection, calc):
    connection.send(agent, f"{calc}/value", s=None)
    assert connection.call(agent, f"{calc}/value") == 0


def test_only_the_reserved_beginnings_of_a_string_mean_something(
    agent, connection, calc
):
    # only the beginnings __f__ and __e__ mean something (CALL-4)
    for value in ("f__", "_f_", "__g__x", "e__x"):
        assert connection.call(agent, f"{calc}/echo", [value]) == value


def test_an_agent_serves_while_a_request_fails(agent, connection, calc):
    functions = ("fail", "value", "fail", "value")
    ids = [connection.send(agent, f"{calc}/{function}") for function in functions]
    answers = [connection.answer(i) for i in ids]
    assert [bool(error_message(a)) for a in answers] == [True, False, True, False]
