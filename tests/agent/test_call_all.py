"""
Calling every shared instance of a class with one request, or those a
selection names (protocol, section 11)
"""

import json

import pytest

from tests.harness import RemoteError


def compact(value):
    """A value as an error message quotes it, as JSON.stringify writes it"""
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


def of(results, names):
    """The entries of these instances by name: a module shares its agent"""
    return {entry["id"]: entry for entry in results if entry["id"] in names}


def error(entry):
    err = entry.get("err")
    return err["message"] if isinstance(err, dict) else err


def test_every_shared_instance_is_called(agent, connection):
    # ALL-1, ALL-2
    names = [connection.create(agent, "Calc", value) for value in (1, 2, 3)]
    results = of(connection.call(agent, "Calc/__callAll__", ["value"]), names)
    assert [results[name]["val"] for name in names] == [1, 2, 3]
    assert [error(results[name]) for name in names] == [None, None, None]


def test_call_all_is_answered_as_a_promise(agent, connection):
    # ALL-2
    name = connection.create(agent, "Calc", 4)
    first = connection.request(agent, "Calc/__callAll__", ["value"])
    assert first["r"].startswith("__p____callAll__-")
    results = connection.answer(first["r"], "the second answer")["r"]
    assert {"id": name, "val": 4} in results


def test_an_entry_is_the_instance_with_its_result_or_with_its_error(agent, connection):
    # ALL-2, MSG-7
    small = connection.create(agent, "Picky", 1)
    big = connection.create(agent, "Picky", 100)
    results = connection.call(agent, "Picky/__callAll__", ["fits", 10])
    assert {"id": small, "val": True} in results
    assert {"id": big, "err": {"message": "does not fit"}} in results


@pytest.mark.parametrize("function", ["doesNotExist", "_hidden", "version", None, 5])
def test_a_function_the_class_does_not_list_fails_the_whole_request(
    agent, connection, function
):
    # ALL-1, CALL-1
    connection.create(agent, "Calc")
    with pytest.raises(RemoteError, match=f"Could not find function: {function}"):
        connection.call(agent, "Calc/__callAll__", [function])


def test_call_all_without_a_function_is_an_error(agent, connection):
    with pytest.raises(RemoteError, match="Could not find function"):
        connection.call(agent, "Calc/__callAll__", [])


def test_listeners_are_removed_from_every_instance_at_once(agent, connection):
    # EV-16
    names = [connection.create(agent, "Signal") for _ in range(2)]
    subscription = connection.subscription("all")
    connection.call(agent, "Signal/__callAll__", ["on", "changed", subscription])
    results = connection.call(
        agent, "Signal/__callAll__", ["off", "changed", subscription]
    )
    assert all({"id": name, "val": True} in results for name in names)
    for name in names:
        connection.call(agent, f"Signal/{name}/trigger", ["changed", 7])
    connection.settle(agent)
    assert connection.events("all") == []


def test_the_arguments_go_to_every_instance(agent, connection):
    names = [connection.create(agent, "Calc", value) for value in (10, 20)]
    results = of(connection.call(agent, "Calc/__callAll__", ["add", 5]), names)
    assert [results[name]["val"] for name in names] == [15, 25]
    assert connection.call(agent, f"Calc/{names[0]}/value") == 15


def test_isolated_instances_take_no_part(agent, connection):
    shared = connection.create(agent, "Calc", 1)
    isolated = connection.create(agent, "Calc", 2, is_isolated=True)
    connection.call(agent, "Calc/__callAll__", ["add", 5])
    results = connection.call(agent, "Calc/__callAll__", ["value"])
    assert isolated not in [entry["id"] for entry in results]
    assert of(results, [shared])[shared]["val"] == 6
    assert connection.call(agent, f"Calc/{isolated}/value") == 2


def test_an_instance_that_fails_reports_its_error_the_others_their_results(
    agent, connection
):
    small = connection.create(agent, "Picky", 1)
    big = connection.create(agent, "Picky", 100)
    results = of(
        connection.call(agent, "Picky/__callAll__", ["fits", 10]), [small, big]
    )
    assert results[small]["val"] is True
    assert error(results[small]) is None
    assert error(results[big]) == "does not fit"
    assert results[big].get("val") is None


def test_coroutines_are_awaited_for_every_instance(agent, connection):
    names = [connection.create(agent, "Calc") for _ in range(3)]
    results = connection.call(agent, "Calc/__callAll__", ["later", "done"], timeout=2)
    results = of(results, names)
    assert [results[name]["val"] for name in names] == ["done"] * 3


def test_a_coroutine_that_raises_is_the_error_of_its_instance(agent, connection):
    name = connection.create(agent, "Calc")
    results = connection.call(
        agent, "Calc/__callAll__", ["fail_later", "too late"], timeout=2
    )
    assert error(of(results, [name])[name]) == "too late"


def test_a_class_without_instances_answers_an_empty_list(agent, connection):
    assert connection.call(agent, "Slow/__callAll__", ["block", 0]) == []


def test_a_function_the_class_does_not_have_is_an_error(agent, connection):
    name = connection.create(agent, "Picky", 1)
    try:
        results = connection.call(agent, "Picky/__callAll__", ["doesNotExist"])
    except RemoteError as failure:
        # protocol 4 refuses the whole request (ALL-1)
        assert "doesNotExist" in str(failure)
    else:
        assert "doesNotExist" in error(of(results, [name])[name])


def test_a_callback_carries_the_name_of_its_instance_first(agent, connection):
    # ALL-3
    names = [connection.create(agent, "Caller") for _ in range(2)]
    connection.call(agent, "Caller/__callAll__", ["call", "__f__mine", "hello", 2])
    connection.settle(agent)
    called = [args for args in connection.callbacks("__f__mine") if args[0] in names]
    assert sorted(called) == sorted([name, "hello", 2] for name in names)


def test_an_event_carries_the_name_of_its_instance_first(agent, connection):
    names = [connection.create(agent, "Signal") for _ in range(2)]
    subscription = connection.subscription("all")
    connection.call(agent, "Signal/__callAll__", ["on", "changed", subscription])
    connection.call(agent, f"Signal/{names[1]}/trigger", ["changed", 7])
    connection.settle(agent)
    assert connection.events("all") == [[names[1], 7]]


# --- the instances a selection names ---

NAMES = ["line-1", "line-3", "line-31", "press-1", "Line-1"]


@pytest.fixture(scope="module")
def plant(broker):
    """An agent with instances to select from: calculators that hold their number"""
    from tests.harness import Agent, Connection

    agent = Agent(broker)
    maker = Connection(broker)
    maker.ready(agent)
    for number, name in enumerate(NAMES):
        maker.create(agent, "Calc", number, name=name)
    maker.create(agent, "Calc", 99, name="line-hidden", is_isolated=True)
    yield agent
    maker.end()
    agent.end()


def selected(connection, agent, selection, function="value", *args):
    results = connection.call(
        agent, "Calc/__callMatching__", [selection, function, *args]
    )
    return sorted(entry["id"] for entry in results)


def test_every_class_lists_the_function_that_calls_selected_instances(
    agent, connection
):
    # ALL-6
    for class_name in ("Calc", "Signal", "Sensor"):
        info = connection.class_info(agent, class_name)
        assert "__callMatching__" in info["staticFunctions"]


@pytest.mark.parametrize(
    "selection, names",
    [
        ("line-*", ["line-1", "line-3", "line-31"]),
        ("line-3*", ["line-3", "line-31"]),
        ("*-1", ["Line-1", "line-1", "press-1"]),
        ("*", sorted(NAMES)),
        ("**", sorted(NAMES)),
        ("l*-*1", ["line-1", "line-31"]),
        ("line-3", ["line-3"]),
        ("*ine-1", ["Line-1", "line-1"]),
        ("LINE-*", []),
        ("line", []),
        ("line-.", []),
        ("line-?", []),
        ("[lL]ine-1", []),
        (["press-1", "line-3*"], ["line-3", "line-31", "press-1"]),
        (["line-1", "line-1", "nobody"], ["line-1"]),
    ],
    ids=repr,
)
def test_a_selection_selects_the_names_one_of_its_patterns_matches(
    plant, connection, selection, names
):
    # ALL-4, ALL-5: * stands for a run of characters, nothing else is special
    assert selected(connection, plant, selection) == names


def test_the_selected_instances_are_called_and_no_other(plant, connection):
    results = connection.call(plant, "Calc/__callMatching__", ["line-3*", "add", 100])
    assert sorted((entry["id"], entry["val"]) for entry in results) == [
        ("line-3", 101),
        ("line-31", 102),
    ]
    connection.call(plant, "Calc/__callMatching__", ["line-3*", "add", -100])
    assert connection.call(plant, "Calc/line-1/value") == 0


def test_call_matching_is_answered_as_a_promise(plant, connection):
    first = connection.request(plant, "Calc/__callMatching__", ["press-*", "value"])
    assert first["r"].startswith("__p____callMatching__-")
    assert connection.answer(first["r"], "the second answer")["r"] == [
        {"id": "press-1", "val": 3}
    ]


def test_isolated_instances_are_never_selected(plant, connection):
    assert "line-hidden" not in selected(connection, plant, "line-*")
    assert selected(connection, plant, "line-hidden") == []


@pytest.mark.parametrize(
    "selection",
    ["", [], ["line-1", ""], ["line-1", 5], 5, None, {"a": 1}, True],
    ids=repr,
)
def test_what_is_no_selection_is_an_error(plant, connection, selection):
    # ALL-4

    with pytest.raises(RemoteError) as failure:
        connection.call(plant, "Calc/__callMatching__", [selection, "value"])
    assert str(failure.value) == (
        f"Invalid selection: {compact(selection)} (a pattern or a list of them)"
    )


@pytest.mark.parametrize("function", ["doesNotExist", "_hidden", "version", None])
def test_a_function_the_class_does_not_list_fails_the_selected_call_as_well(
    plant, connection, function
):
    with pytest.raises(RemoteError, match=f"Could not find function: {function}"):
        connection.call(plant, "Calc/__callMatching__", ["*", function])


def test_a_callback_of_a_selected_call_carries_its_instance_first(
    start_agent, connection
):
    # ALL-3
    agent = start_agent()
    for name in ("a-1", "a-2", "b-1"):
        connection.create(agent, "Caller", name=name)
    connection.call(agent, "Caller/__callMatching__", ["a-*", "call", "__f__mine", 7])
    connection.settle(agent)
    assert sorted(connection.callbacks("__f__mine")) == [["a-1", 7], ["a-2", 7]]


def test_selected_instances_are_subscribed_at_once(start_agent, connection):
    agent = start_agent()
    for number, name in enumerate(("a-1", "a-2", "b-1")):
        connection.create(agent, "Sensor", number, name=name)
    subscription = connection.subscription()
    connection.call(
        agent, "Sensor/__callMatching__", ["a-*", "on_reading", subscription]
    )
    for name in ("a-1", "a-2", "b-1"):
        connection.call(agent, f"Sensor/{name}/read", [9])
    connection.settle(agent)
    assert sorted(connection.events()) == [
        ["a-1", 0],
        ["a-1", 9],
        ["a-2", 1],
        ["a-2", 9],
    ]
