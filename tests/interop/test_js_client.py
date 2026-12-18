"""The client of vrpc-js, the reference implementation, uses the Python agent"""

import pytest

from tests.harness import unique, until
from tests.interop.conftest import JavaScriptError


@pytest.fixture
def at(agent, js):
    """What says where: the agent, once the client has heard of all it offers"""
    where = {"agent": agent.name}
    # class infos arrive in the order of their names
    until(lambda: "Slow" in js.do("classes", options=where), "the client to hear")
    return where


def create(js, at, class_name, *args, **options):
    options = {**at, "className": class_name, "args": list(args), **options}
    return js.do("create", options=options)


def test_the_client_sees_the_agent_and_its_classes(js, at):
    classes = js.do("classes", options=at)
    assert {"Calc", "Caller", "Signal", "Emitter"} <= set(classes)


def test_the_client_sees_the_functions_of_a_class(js, at):
    options = {**at, "className": "Calc"}
    assert "add" in js.do("memberFunctions", options=options)
    assert "version" in js.do("staticFunctions", options=options)


def test_an_instance_is_created_and_called(js, at):
    calc = create(js, at, "Calc", 5)
    assert js.call(calc, "add", 1) == 6
    assert js.call(calc, "value") == 6


def test_a_named_instance_is_listed(js, at):
    name = unique("named")
    assert create(js, at, "Calc", instance=name) == name
    until(
        lambda: name in js.do("instances", options={**at, "className": "Calc"}),
        "the instance to be listed",
    )


@pytest.mark.parametrize(
    "value",
    [None, True, 0, 1.5, "", "größer ✓ 日本", [], {}, [1, [2, {"a": None}]]],
    ids=repr,
)
def test_a_value_comes_back_as_it_was_sent(js, at, value):
    calc = create(js, at, "Calc")
    assert js.call(calc, "echo", value) == value


def test_a_static_function_is_called(js, at):
    options = {**at, "className": "Calc"}
    assert js.do("callStatic", options={**options, "functionName": "version"}) == "1.0"
    multiply = {**options, "functionName": "multiply", "args": [6, 7]}
    assert js.do("callStatic", options=multiply) == 42


def test_an_exception_rejects_with_its_message(js, at):
    calc = create(js, at, "Calc")
    with pytest.raises(JavaScriptError, match="out of range"):
        js.call(calc, "fail", "out of range")
    assert js.call(calc, "add", 1) == 1


def test_a_constructor_that_raises_rejects_with_its_message(js, at):
    with pytest.raises(JavaScriptError, match="size must not be negative"):
        create(js, at, "Picky", -1)


def test_a_coroutine_resolves_with_its_result(js, at):
    calc = create(js, at, "Calc")
    assert js.call(calc, "later", "done") == "done"


def test_a_coroutine_that_raises_rejects_with_its_message(js, at):
    calc = create(js, at, "Calc")
    with pytest.raises(JavaScriptError, match="too late"):
        js.call(calc, "fail_later", "too late")


def test_a_function_passed_as_argument_is_called_back(js, at):
    caller = create(js, at, "Caller")
    name = unique("callback")
    js.call(caller, "call", {"function": name}, 1, "two")
    assert until(lambda: js.called(name), "the callback") == [[1, "two"]]


def test_a_listener_hears_the_events_of_an_instance(js, at):
    signal = create(js, at, "Signal")
    name = unique("listener")
    js.call(signal, "on", "changed", {"function": name})
    js.call(signal, "trigger", "changed", 1, "two")
    assert until(lambda: js.called(name), "the event") == [[1, "two"]]


def test_a_removed_listener_hears_nothing_more(js, at):
    signal = create(js, at, "Signal")
    name = unique("listener")
    js.call(signal, "on", "changed", {"function": name})
    js.call(signal, "trigger", "changed", 1)
    until(lambda: js.called(name), "the event")
    js.call(signal, "off", "changed", {"function": name})
    assert js.call(signal, "count", "changed") == 0
    js.call(signal, "trigger", "changed", 2)
    js.call(signal, "count", "changed")
    assert js.called(name) == [[1]]


def test_a_listener_hears_the_events_of_an_event_emitter(js, at):
    # what a Python program has for events: an EventEmitter of pyee
    emitter = create(js, at, "Emitter")
    name = unique("listener")
    js.call(emitter, "on", "changed", {"function": name})
    js.call(emitter, "trigger", "changed", 1)
    assert until(lambda: js.called(name), "the event") == [[1]]


def test_every_instance_of_a_class_is_called_at_once(start_agent, start_js_client):
    agent = start_agent()
    js = start_js_client(agent=agent.name)
    until(lambda: agent.name in js.do("agents"), "the client to hear of the agent")
    for n in (1, 2):
        options = {"className": "Calc", "instance": f"calc-{n}", "args": [n]}
        js.do("create", options=options)
    until(
        lambda: len(js.do("instances", options={"className": "Calc"})) == 2,
        "the instances to be listed",
    )
    results = js.do("callAll", options={"className": "Calc", "functionName": "value"})
    assert sorted((entry["id"], entry["val"]) for entry in results) == [
        ("calc-1", 1),
        ("calc-2", 2),
    ]


def test_an_instance_is_deleted(js, at):
    name = create(js, at, "Calc")
    listed = {**at, "className": "Calc"}
    until(lambda: name in js.do("instances", options=listed), "it to be listed")
    assert js.do("delete", instance=name, options=listed) is True
    until(lambda: name not in js.do("instances", options=listed), "it to be gone")


def test_an_isolated_instance_is_called_and_not_listed(js, at):
    hidden = create(js, at, "Calc", 4, isIsolated=True)
    assert js.call(hidden, "add", 1) == 5
    shown = create(js, at, "Calc")
    listed = {**at, "className": "Calc"}
    until(lambda: shown in js.do("instances", options=listed), "it to be listed")
    assert hidden not in js.do("instances", options=listed)


def test_an_instance_somebody_else_created_is_found(js, at, agent, connection):
    name = connection.create(agent, "Calc", 7)
    until(
        lambda: name in js.do("instances", options={**at, "className": "Calc"}),
        "it to be listed",
    )
    js.do("getInstance", instance=name, options=at)
    assert js.call(name, "value") == 7


def test_the_agent_notices_that_the_client_ended(agent, start_js_client, connection):
    js = start_js_client(agent=agent.name)
    until(lambda: agent.name in js.do("agents"), "the client to hear of the agent")
    hidden = js.do("create", options={"className": "Calc", "isIsolated": True})
    assert js.call(hidden, "value") == 0
    js.end()
    until(lambda: connection.is_gone(agent, f"Calc/{hidden}/value"), "it to go", 5)
