"""
What the adapter does with a request, without any broker: call() takes one as
a JSON string and returns the answer as one (protocol, sections 6 and 9 to 11)
"""

import asyncio
import json

import pytest

from vrpc import VrpcAdapter

pytestmark = pytest.mark.usefixtures("clean_adapter")

SENDER = "test/somebody/secret"


class Calc:
    def __init__(self, value=0):
        self._value = value

    def add(self, x):
        self._value += x
        return self._value

    def value(self):
        return self._value

    def collect(self, *values):
        return list(values)

    def nothing(self):
        pass

    def fail(self, message):
        raise RuntimeError(message)

    def unserializable(self):
        return {1, 2, 3}

    def call(self, callback, *args):
        callback(*args)

    async def later(self, value):
        await asyncio.sleep(0.01)
        return value

    async def fail_later(self, message):
        await asyncio.sleep(0.01)
        raise RuntimeError(message)

    @staticmethod
    def multiply(a, b):
        return a * b


class Picky:
    def __init__(self, size):
        if size < 0:
            raise ValueError("size must not be negative")
        self._size = size

    def fits(self, limit):
        if self._size > limit:
            raise ValueError("does not fit")
        return True


def call(context, function, *args, i=1):
    request = {"c": context, "f": function, "a": list(args), "s": SENDER, "i": i}
    return json.loads(VrpcAdapter.call(json.dumps(request)))


def message(answer):
    error = answer.get("e")
    return error["message"] if isinstance(error, dict) else error


@pytest.fixture
def calc():
    VrpcAdapter.register(Calc)
    VrpcAdapter.create("Calc", "calc", [10])
    return "calc"


@pytest.fixture
def sent():
    """What the adapter hands to whoever sends its messages"""
    messages = []
    VrpcAdapter.on_callback(messages.append)
    return messages


def test_an_answer_is_the_request_with_its_result(calc):
    answer = call(calc, "add", 5, i="mine")
    assert answer["r"] == 15
    assert answer["i"] == "mine"
    assert answer.get("e") is None


def test_arguments_arrive_in_order(calc):
    args = [1, "two", [3], {"four": 4}, None, True, 2.5]
    assert call(calc, "collect", *args)["r"] == args


def test_an_instance_keeps_its_state_between_calls(calc):
    assert [call(calc, "add", 1)["r"] for _ in range(3)] == [11, 12, 13]


def test_a_function_that_returns_nothing_has_no_result(calc):
    answer = call(calc, "nothing")
    assert answer.get("r") is None
    assert answer.get("e") is None


def test_an_exception_is_the_error_of_the_answer(calc):
    answer = call(calc, "fail", "out of range")
    assert message(answer) == "out of range"
    assert answer.get("r") is None


def test_a_static_function_is_called_on_the_class(calc):
    assert call("Calc", "multiply", 6, 7)["r"] == 42


def test_a_function_that_does_not_exist_is_an_error(calc):
    assert "doesNotExist" in message(call(calc, "doesNotExist"))
    assert "doesNotExist" in message(call("Calc", "doesNotExist"))


def test_a_context_that_does_not_exist_is_an_error(calc):
    assert "nobody" in message(call("nobody", "value"))


def test_a_wrong_number_of_arguments_is_an_error(calc):
    assert message(call(calc, "add"))
    assert message(call(calc, "add", 1, 2))
    assert call(calc, "value")["r"] == 10


def test_a_result_json_cannot_encode_is_answered(calc):
    # as an error (MSG-8), or as vrpc-js of protocol 3 did
    answer = call(calc, "unserializable")
    assert message(answer) or answer["r"] == "__vrpc::not-serializable__"


def test_an_instance_is_created_by_a_request():
    VrpcAdapter.register(Calc)
    assert call("Calc", "__createShared__", "mine", 4)["r"] == "mine"
    assert VrpcAdapter.get_available_instances("Calc") == ["mine"]
    assert call("mine", "value")["r"] == 4


def test_an_isolated_instance_is_created_by_a_request():
    VrpcAdapter.register(Calc)
    assert call("Calc", "__createIsolated__", "mine", 4)["r"] == "mine"
    assert VrpcAdapter.get_available_instances("Calc") == []
    assert call("mine", "value")["r"] == 4


def test_a_constructor_that_raises_is_the_error_of_the_create():
    VrpcAdapter.register(Picky)
    answer = call("Picky", "__createShared__", "mine", -1)
    assert message(answer) == "size must not be negative"
    assert VrpcAdapter.get_available_instances("Picky") == []


def test_a_create_without_a_name_is_an_error():
    VrpcAdapter.register(Calc)
    assert message(call("Calc", "__createShared__"))


def test_an_instance_is_deleted_by_a_request(calc):
    assert call("Calc", "__delete__", calc)["r"] is True
    assert VrpcAdapter.get_available_instances("Calc") == []
    assert call("Calc", "__delete__", calc)["r"] is False
    assert "calc" in message(call(calc, "value"))


def test_creating_and_deleting_is_told_to_the_program():
    VrpcAdapter.register(Calc)
    told = []
    for event in ("create", "beforeDelete", "delete"):
        VrpcAdapter._emitter.on(
            event, lambda data, event=event: told.append((event, data))
        )
    call("Calc", "__createShared__", "mine", 4)
    call("Calc", "__delete__", "mine")
    assert told == [
        (
            "create",
            {"className": "Calc", "instance": "mine", "isIsolated": False, "args": [4]},
        ),
        ("beforeDelete", {"instance": "mine", "className": "Calc"}),
        ("delete", {"instance": "mine", "className": "Calc"}),
    ]


def test_a_callback_is_handed_on_with_its_id_and_its_sender(calc, sent):
    # CALL-5
    call(calc, "call", "__f__mine", 1, "two")
    assert sent == [{"a": [1, "two"], "s": SENDER, "i": "__f__mine"}]


def test_a_callback_called_twice_is_handed_on_twice(calc, sent):
    VrpcAdapter.get_instance(calc).call = lambda callback: (callback(1), callback(2))
    call(calc, "call", "__f__mine")
    assert [message["a"] for message in sent] == [[1], [2]]


async def test_a_coroutine_is_answered_as_a_promise(calc, sent):
    # CALL-6
    answer = call(calc, "later", "done")
    assert answer["r"].startswith("__p__")
    await asyncio.sleep(0.1)
    assert len(sent) == 1
    assert sent[0]["i"] == answer["r"]
    assert sent[0]["r"] == "done"
    assert sent[0]["s"] == SENDER


async def test_a_coroutine_that_raises_is_answered_with_its_error(calc, sent):
    answer = call(calc, "fail_later", "too late")
    await asyncio.sleep(0.1)
    assert sent[0]["i"] == answer["r"]
    assert message(sent[0]) == "too late"


async def test_pending_promises_have_ids_of_their_own(calc, sent):
    ids = {call(calc, "later", n, i=n)["r"] for n in range(10)}
    assert len(ids) == 10
    await asyncio.sleep(0.2)
    assert sorted(message["r"] for message in sent) == list(range(10))


def test_call_all_calls_every_shared_instance():
    # ALL-1, ALL-2
    VrpcAdapter.register(Calc)
    for n in (1, 2):
        VrpcAdapter.create("Calc", f"calc-{n}", [n])
    VrpcAdapter.create("Calc", "hidden", [9], is_isolated=True)
    results = call("Calc", "__callAll__", "add", 10)["r"]
    assert sorted((entry["id"], entry["val"]) for entry in results) == [
        ("calc-1", 11),
        ("calc-2", 12),
    ]
    assert call("hidden", "value")["r"] == 9


def test_call_all_tells_which_instance_failed():
    VrpcAdapter.register(Picky)
    VrpcAdapter.create("Picky", "small", [1])
    VrpcAdapter.create("Picky", "big", [100])
    results = {
        entry["id"]: entry for entry in call("Picky", "__callAll__", "fits", 10)["r"]
    }
    assert results["small"]["val"] is True
    error = results["big"]["err"]
    assert (error["message"] if isinstance(error, dict) else error) == "does not fit"


def test_call_all_without_instances_is_an_empty_list():
    VrpcAdapter.register(Calc)
    assert call("Calc", "__callAll__", "value")["r"] == []


def test_a_callback_of_call_all_names_its_instance_first(sent):
    # ALL-3
    VrpcAdapter.register(Calc)
    for n in (1, 2):
        VrpcAdapter.create("Calc", f"calc-{n}")
    call("Calc", "__callAll__", "call", "__f__mine", "hello")
    assert sorted(message["a"] for message in sent) == [
        ["calc-1", "hello"],
        ["calc-2", "hello"],
    ]


async def test_call_all_awaits_coroutines(sent):
    VrpcAdapter.register(Calc)
    for n in (1, 2):
        VrpcAdapter.create("Calc", f"calc-{n}")
    answer = call("Calc", "__callAll__", "later", "done")
    assert answer["r"].startswith("__p__")
    await asyncio.sleep(0.2)
    assert sent[0]["i"] == answer["r"]
    assert sorted((entry["id"], entry["val"]) for entry in sent[0]["r"]) == [
        ("calc-1", "done"),
        ("calc-2", "done"),
    ]
