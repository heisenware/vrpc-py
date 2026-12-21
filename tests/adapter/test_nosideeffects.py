# Whether calling a function changes anything another caller, a device or
# storage could observe is one declared fact in the class info: a
# `:nosideeffects:` field in the docstring, or `meta` at registration for
# code whose docstrings cannot carry it (protocol, section 16.3)

import pytest

from tests.adapter.fixtures.sample_class_side_effects import Sensor
from vrpc import nosideeffects
from vrpc.adapter import VrpcAdapter


@pytest.fixture(autouse=True)
def clean_adapter():
    VrpcAdapter._function_registry.clear()
    VrpcAdapter._instances.clear()
    yield
    VrpcAdapter._function_registry.clear()
    VrpcAdapter._instances.clear()


def info_of(class_name):
    entry = VrpcAdapter._function_registry[class_name]
    return {
        "memberFunctions": entry["member_functions"],
        "staticFunctions": entry["static_functions"],
        "meta": VrpcAdapter.get_meta_data(class_name),
    }


def test_a_function_with_the_field_is_declared():
    VrpcAdapter.register(Sensor)
    meta = VrpcAdapter.get_meta_data("Sensor")
    assert meta["read"]["nosideeffects"] is True
    assert meta["units"]["nosideeffects"] is True
    assert meta["read"]["description"] == "The latest reading."


def test_every_other_function_has_side_effects():
    VrpcAdapter.register(Sensor)
    info = info_of("Sensor")
    assert "nosideeffects" not in info["meta"]["calibrate"]
    assert "status" not in info["meta"]
    assert nosideeffects(info, "read") is True
    for name in ["calibrate", "status"]:
        assert nosideeffects(info, name) is False


def test_meta_at_registration_merges_over_the_docstrings():
    VrpcAdapter.register(
        Sensor,
        meta={"status": {"nosideeffects": True}, "read": {"nosideeffects": False}},
    )
    meta = VrpcAdapter.get_meta_data("Sensor")
    assert meta["status"] == {"nosideeffects": True}
    # only a function that is declared free of side effects says so
    assert "nosideeffects" not in meta["read"]
    assert meta["read"]["description"] == "The latest reading."


def test_meta_that_says_nothing_is_not_published():
    VrpcAdapter.register(
        Sensor, meta={"status": {"nosideeffects": False}, "calibrate": {}}
    )
    meta = VrpcAdapter.get_meta_data("Sensor")
    assert "status" not in meta
    assert meta["calibrate"]["description"] == "Shifts every later reading."


def test_meta_declares_a_registered_instance_and_only_what_it_publishes():
    VrpcAdapter.register_instance(
        Sensor(),
        "Probe",
        "probe1",
        meta={"read": {"nosideeffects": True}, "_secret": {"nosideeffects": True}},
    )
    info = info_of("Probe")
    # with what the docstrings of its class say
    assert info["meta"]["read"]["nosideeffects"] is True
    assert info["meta"]["read"]["description"] == "The latest reading."
    assert "_secret" not in info["meta"]
    assert "__createShared__" not in info["meta"]
    assert nosideeffects(info, "read") is True
    assert nosideeffects(info, "calibrate") is False


def test_the_protocol_functions_answer_by_the_protocol():
    info = {
        "memberFunctions": ["read"],
        "staticFunctions": ["__createShared__"],
        "meta": {
            "read": {"nosideeffects": True},
            "__createShared__": {"nosideeffects": True},
        },
    }
    assert nosideeffects(info, "__registrations__") is True
    assert nosideeffects(info, "__unsubscribe__") is True
    for name in [
        "__createShared__",
        "__createIsolated__",
        "__delete__",
        "__end__",
        "__callAll__",
        "__callMatching__",
    ]:
        assert nosideeffects(info, name) is False


def test_an_unlisted_or_unknown_function_has_side_effects():
    info = {
        "memberFunctions": ["read"],
        "staticFunctions": [],
        "meta": {"hidden": {"nosideeffects": True}},
    }
    assert nosideeffects(info, "hidden") is False
    assert nosideeffects(None, "read") is False
    assert nosideeffects(info, None) is False


def test_overloads_of_a_name_count_together():
    cpp = {
        "memberFunctions": ["read-number", "read-string", "move-number", "move-"],
        "staticFunctions": [],
        "meta": {
            "read-number": {"nosideeffects": True},
            "read-string": {"nosideeffects": True},
            "move-number": {"nosideeffects": True},
            "move-": {},
        },
    }
    assert nosideeffects(cpp, "read") is True
    assert nosideeffects(cpp, "move") is False
    assert nosideeffects(cpp, "read-number") is False
