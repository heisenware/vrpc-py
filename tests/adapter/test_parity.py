"""
Where the adapter does as the one of vrpc-js does: what a class offers and
keeps to itself, what a request reaches, what travels (protocol, sections 6,
9, 10, 12 and 16)
"""

import asyncio
import datetime
import json
import time
from typing import Callable

import pytest
from pyee import EventEmitter

from vrpc import VrpcAdapter, _pattern
from vrpc._json import dumps, wire_error

pytestmark = pytest.mark.usefixtures("clean_adapter")

SENDER = "test/somebody/secret"
OTHER = "test/another/secret"


def request(context, function, *args, s=SENDER, **more):
    asked = {"c": context, "f": function, "a": list(args), "s": s, "i": 1, **more}
    VrpcAdapter._call(asked)
    return asked


def message(answer):
    return answer.get("e", {}).get("message")


@pytest.fixture
def sent():
    """What the adapter hands to whoever sends its messages"""
    messages = []
    VrpcAdapter.on_callback(messages.append)
    return messages


class Lamp:
    """A class with a function of its own that is named as a remover is"""

    def __init__(self):
        self.is_on = True
        self.callbacks = []

    def off(self, how="at once"):
        self.is_on = False
        return f"dark {how}"

    def read(self):
        """
        Whether it is lit

        :nosideeffects:
        """
        return self.is_on

    def write(self, value):
        self.is_on = value

    def keep(self, callback):
        self.callbacks.append(callback)

    def myself(self):
        return self

    def moment(self):
        return datetime.datetime(2026, 12, 20, 10, 30)

    def ratio(self):
        return [float("nan"), float("inf"), 0.5]

    def fail(self):
        try:
            raise KeyError("fuse")
        except KeyError as error:
            raise RuntimeError("no light") from error

    def refuse(self):
        raise NotImplementedError


class Bell(EventEmitter):
    """An event emitter that has something of its own"""

    def ring(self, *args):
        self.emit("rung", *args)


class Loud(EventEmitter):
    def emit(self, event, *args):
        return super().emit(event, *args)


# --- what a request reaches ---


def test_a_function_of_a_class_that_is_named_like_a_remover_is_called():
    # only a call with a place for a listener takes a listener back
    VrpcAdapter.register(Lamp)
    lamp = VrpcAdapter.create("Lamp", "lamp")
    assert request("lamp", "off")["r"] == "dark at once"
    assert lamp.is_on is False
    assert request("lamp", "off", "slowly")["r"] == "dark slowly"


def test_taking_back_a_listener_that_is_none_is_answered_with_true():
    VrpcAdapter.register(Bell)
    VrpcAdapter.create("Bell", "bell")
    assert request("bell", "remove_listener", "rung", None)["r"] is True
    assert request("bell", "remove_listener", "rung", "no function")["r"] is True


def test_a_request_is_answered_with_what_the_call_yields_not_what_it_brought():
    # MSG-6
    VrpcAdapter.register(Lamp)
    VrpcAdapter.create("Lamp", "lamp")
    answer = request("lamp", "read", e="mine", r="mine too")
    assert "e" not in answer
    assert answer["r"] is True
    answer = request("lamp", "missing", r="mine")
    assert "r" not in answer
    assert message(answer) == "Could not find function: missing"


@pytest.mark.parametrize(
    "function", ["__createShared__", "__createIsolated__", "__delete__", "__callAll__"]
)
def test_a_protocol_function_a_list_leaves_out_is_not_there(function):
    # CALL-1: as a function the class does not have
    VrpcAdapter.register(Lamp, exclude=["@create", "@delete", "__callAll__"])
    answer = request("Lamp", function, "lamp")
    assert message(answer) == f"Could not find function: {function}"
    assert VrpcAdapter.get_available_instances("Lamp") == []
    # the program itself makes and deletes as it likes
    VrpcAdapter.create("Lamp", "mine")
    assert VrpcAdapter.delete("mine") is True


def test_a_class_without_a_list_offers_every_protocol_function():
    VrpcAdapter.register(Lamp)
    assert request("Lamp", "__createShared__", "lamp")["r"] == "lamp"
    assert request("Lamp", "__callAll__", "read")["r"] == [{"id": "lamp", "val": True}]
    assert request("Lamp", "__delete__", "lamp")["r"] is True


def test_call_all_of_a_class_that_is_not_there_finds_no_function():
    assert (
        message(request("Nope", "__callAll__", "read"))
        == "Could not find function: read"
    )


def test_taking_all_listeners_back_from_what_is_not_there_is_answered_with_true():
    # the sender has nothing there
    assert request("nobody", "remove_all_listeners", "rung")["r"] is True


def test_a_request_without_a_function_is_answered():
    answer = {"c": "Lamp", "a": [], "s": SENDER}
    VrpcAdapter.register(Lamp)
    VrpcAdapter._call(answer)
    assert message(answer) == "Could not find function: None"


def test_a_function_that_returns_nothing_leaves_no_result():
    VrpcAdapter.register(Lamp)
    VrpcAdapter.create("Lamp", "lamp")
    asked = {"c": "lamp", "f": "write", "a": [False], "s": SENDER, "i": 1}
    assert "r" not in json.loads(VrpcAdapter.call(json.dumps(asked)))


# --- what travels ---


def test_an_exception_travels_with_its_cause():
    VrpcAdapter.register(Lamp)
    VrpcAdapter.create("Lamp", "lamp")
    assert request("lamp", "fail")["e"] == {
        "message": "no light",
        "cause": {"message": "'fuse'"},
    }


def test_an_exception_that_says_nothing_travels_as_its_type():
    VrpcAdapter.register(Lamp)
    VrpcAdapter.create("Lamp", "lamp")
    assert request("lamp", "refuse")["e"] == {"message": "NotImplementedError"}
    assert wire_error(ValueError("")) == {"message": "ValueError"}


def test_numbers_json_does_not_know_travel_as_null_and_dates_as_text():
    # as JSON.stringify writes them
    VrpcAdapter.register(Lamp)
    VrpcAdapter.create("Lamp", "lamp")
    for function, expected in (
        ("ratio", [None, None, 0.5]),
        ("moment", "2026-12-20T10:30:00"),
    ):
        asked = {"c": "lamp", "f": function, "a": [], "s": SENDER, "i": 1}
        assert json.loads(VrpcAdapter.call(json.dumps(asked)))["r"] == expected
    assert dumps({"a": [float("-inf")], "b": 1}) == '{"a": [null], "b": 1}'


def test_what_json_cannot_carry_otherwise_is_still_an_error():
    VrpcAdapter.register(Lamp)
    VrpcAdapter.create("Lamp", "lamp")
    asked = {"c": "lamp", "f": "myself", "a": [], "s": SENDER, "i": 1}
    answer = json.loads(VrpcAdapter.call(json.dumps(asked)))
    assert answer["e"]["message"].startswith("The result cannot be encoded as JSON")


def test_an_emitter_that_answers_with_itself_or_its_listener_has_nothing_to_tell(sent):
    class Chained(EventEmitter):
        def again(self):
            return self

    VrpcAdapter.register(Chained)
    VrpcAdapter.create("Chained", "one")
    assert request("one", "again")["r"] is True
    # pyee hands back the listener it was given
    assert request("one", "once", "rung", "__f__once")["r"] is True
    assert request("Chained", "__callAll__", "once", "rung", "__f__all")["r"] == [
        {"id": "one", "val": True}
    ]


# --- callbacks of what is gone ---


def test_the_callback_of_a_deleted_instance_falls_silent(sent):
    # INST-6
    VrpcAdapter.register(Lamp)
    lamp = VrpcAdapter.create("Lamp", "lamp")
    request("lamp", "keep", "__f__kept")
    lamp.callbacks[0](1)
    VrpcAdapter.delete("lamp")
    lamp.callbacks[0](2)
    # also when another object has its name by then
    VrpcAdapter.create("Lamp", "lamp")
    lamp.callbacks[0](3)
    assert [message["a"] for message in sent] == [[1]]


def test_the_callback_of_a_class_always_speaks(sent):
    class Keeper:
        kept = []

        @staticmethod
        def keep(callback):
            Keeper.kept.append(callback)

    VrpcAdapter.register(Keeper)
    request("Keeper", "keep", "__f__kept")
    Keeper.kept[0]("still")
    assert [message["a"] for message in sent] == [["still"]]


# --- classes that are registered again ---


def test_other_code_under_the_name_of_a_class_with_instances_is_refused():
    VrpcAdapter.register(Lamp)
    for name in ("a", "b", "c", "d", "e", "f"):
        VrpcAdapter.create("Lamp", name)
    other = type("Lamp", (), {"read": lambda self: 1})
    with pytest.raises(ValueError) as refusal:
        VrpcAdapter.register(other)
    assert str(refusal.value) == (
        'Cannot register class "Lamp" again with other code while it has instances'
        " (a, b, c, d, e, ...): delete them first"
    )
    for name in ("a", "b", "c", "d", "e", "f"):
        VrpcAdapter.delete(name)
    VrpcAdapter.register(other)
    assert VrpcAdapter.create("Lamp", "g").read() == 1


def test_an_instance_offers_what_its_class_offers_now(sent):
    # AG-16
    VrpcAdapter.register(Lamp)
    VrpcAdapter.create("Lamp", "lamp")
    assert request("lamp", "write", False)["r"] is None
    VrpcAdapter.register(Lamp, exclude=["write"])
    assert message(request("lamp", "write", True)) == "Could not find function: write"
    assert request("lamp", "read")["r"] is False


def test_who_subscribed_to_what_is_no_longer_offered_is_told(sent):
    # EV-18
    class Meter:
        def __init__(self):
            self.handlers = []

        def on_value(self, handler):
            self.handlers.append(handler)

        def on_limit(self, handler):
            self.handlers.append(handler)

    VrpcAdapter.register(Meter)
    VrpcAdapter.create("Meter", "meter")
    ids = [f"__e__{SENDER}/s{n}" for n in (0, 1)]
    request("meter", "on_value", ids[0], v=4)
    request("meter", "on_limit", ids[1], v=4)
    VrpcAdapter.register(Meter, exclude=["on_limit"])
    ended = [message for message in sent if "end" in message]
    assert [(m["i"], m["end"]) for m in ended] == [
        (ids[1], {"reason": "no longer offered", "by": "agent", "context": "meter"})
    ]


# --- instances the program registers ---


def test_a_class_known_through_instances_is_not_constructed():
    VrpcAdapter.register_instance(Lamp(), "Lamp", "mine")
    assert "no request makes one" in message(request("Lamp", "__createShared__", "x"))
    with pytest.raises(TypeError, match="no request makes one"):
        VrpcAdapter.create("Lamp", "y")
    assert request("mine", "read")["r"] is True


def test_a_registered_instance_offers_what_its_class_does_and_what_it_was_given():
    lamp = Lamp()
    lamp.blink = lambda times=1: times * 2
    lamp._hidden = lambda: None
    VrpcAdapter.register_instance(lamp, "Lamp", "mine")
    entry = VrpcAdapter._function_registry["Lamp"]
    assert "blink" in entry["member_functions"]
    assert "_hidden" not in entry["member_functions"]
    assert entry["meta"]["read"]["description"] == "Whether it is lit"
    assert request("mine", "blink", 4)["r"] == 8


def test_a_registered_instance_cannot_offer_other_than_its_class():
    VrpcAdapter.register(Lamp)
    with pytest.raises(ValueError) as refusal:
        VrpcAdapter.register_instance(Lamp(), "Lamp", "mine", include=["read"])
    assert str(refusal.value) == (
        'Cannot register instance "mine" of class "Lamp": the class is registered'
        " and publishes other functions than `include` says"
    )
    # one that says the same, or nothing, is taken
    VrpcAdapter.register_instance(Lamp(), "Lamp", "mine")


def test_an_instance_registered_under_another_class_leaves_the_first():
    told = []
    for event in ("register", "instanceNew", "instanceGone"):
        VrpcAdapter.on(
            event, lambda data, event=event: told.append((event, data["className"]))
        )
    lamp = Lamp()
    VrpcAdapter.register_instance(lamp, "Lamp", "mine")
    VrpcAdapter.register_instance(lamp, "Lamp", "mine")
    VrpcAdapter.register_instance(lamp, "Light", "mine")
    assert told == [
        ("register", "Lamp"),
        ("instanceNew", "Lamp"),
        ("register", "Light"),
        ("instanceGone", "Lamp"),
        ("instanceNew", "Light"),
    ]


def test_names_are_checked_in_the_words_of_the_reference():
    VrpcAdapter.register(Lamp)
    VrpcAdapter.create("Lamp", "lamp")
    with pytest.raises(ValueError) as refusal:
        VrpcAdapter.register(type("lamp", (), {}))
    assert (
        str(refusal.value) == 'Cannot register class "lamp": an instance has that name'
    )
    with pytest.raises(ValueError) as refusal:
        VrpcAdapter.register_instance(Lamp(), "Same", "Same")
    assert str(refusal.value) == 'Invalid instance name: "Same" is the name of a class'
    with pytest.raises(ValueError) as refusal:
        VrpcAdapter.create("Lamp", "")
    assert str(refusal.value) == 'Invalid instance name: ""'
    with pytest.raises(ValueError) as refusal:
        VrpcAdapter.create("Lamp", "grö/1")
    assert str(refusal.value) == 'Invalid instance name: "grö/1"'
    with pytest.raises(ValueError, match='^Cannot register class "Lamp": '):
        VrpcAdapter.register(Lamp, include=["read"], exclude=["write"])


# --- event emitters ---


def test_the_functions_of_an_event_emitter_are_declared_free_of_side_effects():
    # section 16.3: each caller gets and takes back its own listeners
    VrpcAdapter.register(Bell)
    meta = VrpcAdapter.get_meta_data("Bell")
    assert meta == {
        name: {"nosideeffects": True}
        for name in (
            "on",
            "add_listener",
            "once",
            "remove_listener",
            "remove_all_listeners",
        )
    }
    assert "ring" in VrpcAdapter._function_registry["Bell"]["member_functions"]


def test_an_emitter_keeps_its_emit_to_itself_whoever_defines_it():
    # SEC-3: it would fake events to every subscriber
    VrpcAdapter.register(Loud)
    assert "emit" not in VrpcAdapter._function_registry["Loud"]["member_functions"]
    VrpcAdapter.create("Loud", "loud")
    assert message(request("loud", "emit", "rung")) == "Could not find function: emit"


def test_an_emitter_function_a_class_overrides_is_its_own():
    class Counting(EventEmitter):
        def on(self, event, listener):
            """Counts who listens"""
            return super().on(event, listener)

    VrpcAdapter.register(Counting)
    meta = VrpcAdapter.get_meta_data("Counting")
    assert meta["on"]["description"] == "Counts who listens"
    assert "nosideeffects" not in meta["on"]
    assert meta["once"] == {"nosideeffects": True}


# --- meta data ---


class Documented:
    def read(self):
        """
        Reads

        :nosideeffects:
        """

    def old(self, value: int = 3):
        """
        Does it the old way

        :param value: how often
        :deprecated: use fresh() instead
        """

    def older(self):
        """
        Does it the oldest way

        .. deprecated:: 2.0
           gone with
           the next version
        """

    def oldest(self):
        """
        :deprecated:
        """

    def inner(self):
        """
        Is for the class alone

        :private:
        """

    def each(self, handler: Callable[[str, int], None], done: "Done"):
        """
        Calls for each

        :param handler: is called per item
        :param done: is called at the end
        """

    @staticmethod
    def helper():
        """
        Helps inside

        :private:
        """


class Done:
    """Tells how it went"""

    def __call__(self, error: str, count: int = 0):
        """
        :param error: what went wrong, if anything
        :param count: how many there were
        """


Documented.each.__annotations__["done"] = Done


class Heir(Documented):
    def read(self):
        return 1

    def old(self, value: int = 3):
        """Its own way"""


def test_a_function_on_its_way_out_says_so():
    VrpcAdapter.register(Documented)
    meta = VrpcAdapter.get_meta_data("Documented")
    assert meta["old"]["deprecated"] == "use fresh() instead"
    assert meta["older"]["deprecated"] == "gone with the next version"
    assert meta["oldest"]["deprecated"] is True
    assert "deprecated" not in meta["read"]


def test_a_private_field_keeps_a_function_inside():
    VrpcAdapter.register(Documented)
    entry = VrpcAdapter._function_registry["Documented"]
    assert "inner" not in entry["member_functions"]
    assert "helper" not in entry["static_functions"]
    assert "inner" not in entry["meta"]
    VrpcAdapter.create("Documented", "one")
    assert message(request("one", "inner")) == "Could not find function: inner"
    # unless all is offered
    VrpcAdapter.delete("one")
    VrpcAdapter.register(Documented, only_public=False)
    entry = VrpcAdapter._function_registry["Documented"]
    assert "inner" in entry["member_functions"]
    assert entry["meta"]["inner"]["description"] == "Is for the class alone"


def test_a_parameter_that_is_a_function_tells_how_it_is_called():
    VrpcAdapter.register(Documented)
    handler, done = VrpcAdapter.get_meta_data("Documented")["each"]["params"]
    assert handler["callback"] == {
        "name": "handler",
        "description": "",
        "params": [
            {"name": "arg0", "optional": False, "description": "", "type": "str"},
            {"name": "arg1", "optional": False, "description": "", "type": "int"},
        ],
    }
    assert done["callback"] == {
        "name": "Done",
        "description": "Tells how it went",
        "params": [
            {
                "name": "error",
                "optional": False,
                "description": "what went wrong, if anything",
                "type": "str",
            },
            {
                "name": "count",
                "optional": True,
                "description": "how many there were",
                "type": "int",
                "defaultValue": "0",
            },
        ],
    }


def test_an_override_takes_the_documentation_but_not_the_promise():
    # META-1: that was made for other code
    VrpcAdapter.register(Heir)
    meta = VrpcAdapter.get_meta_data("Heir")
    assert meta["read"]["description"] == "Reads"
    assert "nosideeffects" not in meta["read"]
    assert meta["old"]["description"] == "Its own way"
    assert "deprecated" not in meta["old"]


def test_what_nothing_is_said_about_has_empty_text():
    class Terse:
        def take(self, value):
            """
            :param value:
            """

    VrpcAdapter.register(Terse)
    assert VrpcAdapter.get_meta_data("Terse")["take"] == {
        "description": "",
        "params": [{"name": "value", "optional": False, "description": "", "type": ""}],
        "ret": None,
    }


# --- disposal ---


async def test_a_disposal_that_does_not_end_is_told_and_goes_on(monkeypatch):
    class Slow:
        done = False

        async def aclose(self):
            await asyncio.sleep(0.3)
            Slow.done = True

    monkeypatch.setattr(VrpcAdapter, "dispose_timeout", 0.1)
    failed = []
    VrpcAdapter.on("disposeFailed", failed.append)
    VrpcAdapter.register(Slow)
    VrpcAdapter.create("Slow", "slow")
    VrpcAdapter.delete("slow")
    await asyncio.sleep(0.2)
    assert [(it["instance"], it["className"]) for it in failed] == [("slow", "Slow")]
    assert str(failed[0]["error"]) == "dispose did not settle within 0.1 s"
    # it is not cut: what it gives back it gives back
    assert Slow.done is False
    await asyncio.sleep(0.3)
    assert Slow.done is True


# --- registrations ---


class Source:
    def __init__(self):
        self.handlers = []

    def on_value(self, *args):
        self.handlers.append(args)

    @staticmethod
    def on_any(handler):
        pass


def test_a_registration_made_with_null_is_ended_with_null(sent):
    VrpcAdapter.register(Source)
    VrpcAdapter.create("Source", "source")
    # as vrpc-js does: no arguments are none, null is one
    request("source", "on_value", None, f"__e__{SENDER}/s0", v=4)
    assert request("source", "__end__", "on_value")["r"] is False
    assert request("source", "__end__", "on_value", [], "me")["r"] is False
    assert request("source", "__end__", "on_value", None, "me")["r"] is True
    assert [message["end"]["by"] for message in sent if "end" in message] == ["me"]


def test_a_withdrawal_at_an_instance_does_not_reach_what_a_class_holds(sent):
    VrpcAdapter.register(Source)
    held = f"__e__{SENDER}/s0"
    request("Source", "on_any", held, v=4)

    def subscribed():
        return [
            len(it["subscriptions"])
            for it in request("Source", "__registrations__")["r"]
        ]

    request("Source", "__unsubscribe__", {"id": held, "context": "Source"})
    assert subscribed() == [1]
    request("Source", "__unsubscribe__", held)
    assert subscribed() in ([0], [])


# --- name patterns ---


def test_a_pattern_is_matched_in_a_time_its_length_bounds():
    # it is somebody else's: one that backtracks would stall the agent
    pattern = "*a" * 30 + "*b"
    started = time.monotonic()
    assert _pattern.matches(pattern, "a" * 200) is False
    assert time.monotonic() - started < 0.5


@pytest.mark.parametrize(
    "pattern, name, expected",
    [
        ("line-*", "line-3", True),
        ("line-*", "line-", True),
        ("*-3", "line-3", True),
        ("*", "", True),
        ("", "", True),
        ("", "a", False),
        ("a*b*c", "a-b-b-c", True),
        ("a*b*c", "a-c", False),
        ("line.3", "line-3", False),
        ("Line-*", "line-3", False),
        ("**", "anything", True),
        ("a?", "ab", False),
    ],
)
def test_a_pattern_matches_as_the_protocol_says(pattern, name, expected):
    # ALL-5
    assert _pattern.matches(pattern, name) is expected


def test_a_selection_of_everything_is_recognised():
    assert _pattern.selects_all("*") is True
    assert _pattern.selects_all(["a", "*"]) is True
    assert _pattern.selects_all("**") is False
    assert _pattern.selects_all(["a*"]) is False
