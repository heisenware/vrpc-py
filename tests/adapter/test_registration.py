"""What a program registers with the adapter, and what the adapter knows of it"""

import json
import os

import pytest

from tests.adapter.fixtures.documented import Google, Heir, Numpy, Rest, Silent
from tests.adapter.fixtures.sample_class_no_doc import SampleClassNoDoc
from vrpc import VrpcAdapter

pytestmark = pytest.mark.usefixtures("clean_adapter")

# (a path is meant from where the file is that names it)
FIXTURES = "fixtures"


class Counted:
    constructed = 0

    def __init__(self, value=0):
        Counted.constructed += 1
        self.value = value

    def read(self):
        return self.value


class Picky:
    def __init__(self, size):
        if size < 0:
            raise ValueError("size must not be negative")


def test_registered_classes_are_available_in_order():
    # that of their registration, as the class infos list them
    for klass in (Silent, Counted, Rest):
        VrpcAdapter.register(klass)
    assert VrpcAdapter.get_available_classes() == ["Silent", "Counted", "Rest"]


def test_instances_are_available_in_the_order_they_were_made():
    VrpcAdapter.register(Counted)
    for name in ("b", "a", "c"):
        VrpcAdapter.create("Counted", name)
    assert VrpcAdapter.get_available_instances("Counted") == ["b", "a", "c"]


def test_registering_a_class_twice_registers_it_once():
    VrpcAdapter.register(Counted)
    VrpcAdapter.register(Counted)
    assert VrpcAdapter.get_available_classes() == ["Counted"]


def test_a_path_registers_the_class_its_module_is_named_after():
    VrpcAdapter.register(f"{FIXTURES}/Gauge.py")
    assert VrpcAdapter.get_available_classes() == ["Gauge"]


def test_a_path_needs_no_extension():
    VrpcAdapter.register(f"{FIXTURES}/Gauge")
    assert VrpcAdapter.get_available_classes() == ["Gauge"]


def test_a_path_registers_the_class_of_a_module_of_another_name():
    VrpcAdapter.register(f"{FIXTURES}/sample_class_doc.py")
    assert VrpcAdapter.get_available_classes() == ["SampleClassDoc"]


def test_a_class_registered_by_path_is_created_and_called():
    VrpcAdapter.register(f"{FIXTURES}/Gauge.py")
    assert VrpcAdapter.create("Gauge", "gauge", [4]).read() == 4


def test_a_path_that_does_not_exist_is_an_error():
    with pytest.raises(Exception):
        VrpcAdapter.register(f"{FIXTURES}/DoesNotExist.py")
    assert VrpcAdapter.get_available_classes() == []


@pytest.mark.parametrize("what", [42, None, Counted(), ["Counted"]], ids=repr)
def test_what_is_neither_a_class_nor_a_path_is_refused(what):
    with pytest.raises(TypeError):
        VrpcAdapter.register(what)


def test_a_registered_instance_is_available_under_its_class():
    VrpcAdapter.register_instance(SampleClassNoDoc(42), "SampleClassNoDoc", "noDoc1")
    assert VrpcAdapter.get_available_classes() == ["SampleClassNoDoc"]
    assert VrpcAdapter.get_available_instances("SampleClassNoDoc") == ["noDoc1"]


def test_a_registered_instance_is_the_object_that_was_given():
    thing = Counted(5)
    VrpcAdapter.register_instance(thing, "Counted", "thing")
    assert VrpcAdapter.get_instance("thing") is thing


def test_an_instance_may_be_registered_under_a_class_name_of_its_own():
    VrpcAdapter.register_instance(Counted(5), "Meter", "meter")
    assert VrpcAdapter.get_available_classes() == ["Meter"]
    assert VrpcAdapter.get_available_instances("Meter") == ["meter"]


def test_instances_registered_after_each_other_share_their_class():
    VrpcAdapter.register_instance(Counted(1), "Counted", "one")
    VrpcAdapter.register_instance(Counted(2), "Counted", "two")
    assert VrpcAdapter.get_available_instances("Counted") == ["one", "two"]


def test_an_instance_is_registered_next_to_created_ones():
    VrpcAdapter.register(Counted)
    VrpcAdapter.create("Counted", "created")
    VrpcAdapter.register_instance(Counted(), "Counted", "registered")
    assert VrpcAdapter.get_available_instances("Counted") == ["created", "registered"]


def test_an_instance_that_does_not_exist_is_not_found():
    with pytest.raises(ValueError, match="nobody"):
        VrpcAdapter.get_instance("nobody")


def test_a_class_that_is_not_registered_has_no_instances():
    assert VrpcAdapter.get_available_instances("DoesNotExist") == []


def test_creating_returns_the_object_and_keeps_it():
    VrpcAdapter.register(Counted)
    made = VrpcAdapter.create("Counted", "mine", [7])
    assert made.value == 7
    assert VrpcAdapter.get_instance("mine") is made


def test_an_instance_without_a_name_gets_one():
    VrpcAdapter.register(Counted)
    VrpcAdapter.create("Counted")
    VrpcAdapter.create("Counted")
    names = VrpcAdapter.get_available_instances("Counted")
    assert len(set(names)) == 2
    assert all(len(name) == 8 for name in names)


def test_creating_an_instance_that_exists_constructs_nothing():
    # INST-4
    VrpcAdapter.register(Counted)
    before = Counted.constructed
    first = VrpcAdapter.create("Counted", "same", [1])
    second = VrpcAdapter.create("Counted", "same", [2])
    assert second is first
    assert Counted.constructed == before + 1
    assert first.value == 1


def test_creating_an_instance_of_an_unknown_class_is_an_error():
    with pytest.raises(ValueError, match='"DoesNotExist" is not a registered class'):
        VrpcAdapter.create("DoesNotExist")


def test_a_constructor_that_raises_is_an_error_and_leaves_no_instance():
    VrpcAdapter.register(Picky)
    with pytest.raises(ValueError, match="size must not be negative"):
        VrpcAdapter.create("Picky", "picky", [-1])
    assert VrpcAdapter.get_available_instances("Picky") == []
    with pytest.raises(ValueError):
        VrpcAdapter.get_instance("picky")


def test_an_isolated_instance_exists_but_is_not_available():
    VrpcAdapter.register(Counted)
    made = VrpcAdapter.create("Counted", "hidden", is_isolated=True)
    assert VrpcAdapter.get_available_instances("Counted") == []
    assert VrpcAdapter.get_instance("hidden") is made


def test_an_instance_is_deleted_by_its_name():
    VrpcAdapter.register(Counted)
    VrpcAdapter.create("Counted", "mine")
    assert VrpcAdapter.delete("mine") is True
    assert VrpcAdapter.get_available_instances("Counted") == []
    assert VrpcAdapter.delete("mine") is False


def test_an_instance_is_deleted_by_the_object_itself():
    VrpcAdapter.register(Counted)
    made = VrpcAdapter.create("Counted", "mine")
    other = VrpcAdapter.create("Counted", "other")
    assert VrpcAdapter.delete(made) is True
    assert VrpcAdapter.get_available_instances("Counted") == ["other"]
    assert VrpcAdapter.get_instance("other") is other
    assert VrpcAdapter.delete(made) is False


@pytest.mark.parametrize("name", ["a/b", "a+b", "a#b", "a*b", "__static__", 5])
def test_a_name_that_cannot_name_an_instance_is_refused(name):
    # TOP-4
    VrpcAdapter.register(Counted)
    with pytest.raises(ValueError, match="Invalid instance name"):
        VrpcAdapter.create("Counted", name)
    with pytest.raises(ValueError, match="Invalid instance name"):
        VrpcAdapter.register_instance(Counted(), "Counted", name)
    assert VrpcAdapter.get_available_instances("Counted") == []


def test_an_instance_is_not_named_like_a_class_nor_a_class_like_an_instance():
    # TOP-4: a request names its context by one topic level
    VrpcAdapter.register(Counted)
    with pytest.raises(ValueError, match='"Counted" is the name of a class'):
        VrpcAdapter.create("Counted", "Counted")
    VrpcAdapter.create("Counted", "Silent")
    with pytest.raises(ValueError, match="Silent"):
        VrpcAdapter.register(Silent)
    assert VrpcAdapter.get_available_classes() == ["Counted"]


def test_an_instance_that_is_deleted_gives_back_what_it_holds():
    class Held:
        closed = 0

        def close(self):
            Held.closed += 1

    VrpcAdapter.register(Held)
    VrpcAdapter.create("Held", "held")
    assert VrpcAdapter.delete("held") is True
    assert Held.closed == 1


EVENTS = ("register", "create", "instanceNew", "beforeDelete", "delete", "instanceGone")


def told_of(events=EVENTS):
    told = []
    for event in events:
        VrpcAdapter.on(event, lambda data, event=event: told.append((event, data)))
    return told


def test_the_program_is_told_what_it_creates_and_deletes():
    told = told_of()
    VrpcAdapter.register(Counted)
    VrpcAdapter.create("Counted", "mine", [4])
    VrpcAdapter.delete("mine")
    instance = {
        "className": "Counted",
        "instance": "mine",
        "isIsolated": False,
        "owner": None,
    }
    # (beforeDelete and delete are about requests)
    assert told == [
        ("register", {"className": "Counted"}),
        (
            "create",
            {
                "className": "Counted",
                "instance": "mine",
                "isIsolated": False,
                "args": [4],
            },
        ),
        ("instanceNew", instance),
        ("instanceGone", instance),
    ]


def test_the_program_is_told_what_requests_create_and_delete():
    VrpcAdapter.register(Counted)
    told = told_of()
    sender = "test/me/secret"
    VrpcAdapter._call(
        {"c": "Counted", "f": "__createIsolated__", "a": ["theirs"], "s": sender}
    )
    VrpcAdapter._call({"c": "Counted", "f": "__delete__", "a": ["theirs"], "s": sender})
    instance = {
        "className": "Counted",
        "instance": "theirs",
        "isIsolated": True,
        # who it belongs to
        "owner": sender,
    }
    named = {"instance": "theirs", "className": "Counted"}
    assert [event for event, _ in told] == [
        "create",
        "instanceNew",
        "beforeDelete",
        "instanceGone",
        "delete",
    ]
    assert told[1] == ("instanceNew", instance)
    assert told[2] == ("beforeDelete", named)
    assert told[3] == ("instanceGone", instance)
    assert told[4] == ("delete", named)


def test_a_request_to_delete_what_is_not_there_is_told_as_well():
    # as vrpc-js does: somebody asked for it
    VrpcAdapter.register(Counted)
    told = told_of()
    request = {"c": "Counted", "f": "__delete__", "a": ["ghost"], "s": "test/me/secret"}
    VrpcAdapter._call(request)
    assert request["r"] is False
    named = {"instance": "ghost", "className": "Counted"}
    assert told == [("beforeDelete", named), ("delete", named)]


def test_an_instance_a_listener_of_create_deletes_is_told_of_no_further():
    # a listener may refuse an instance: told is what stays
    VrpcAdapter.register(Counted)
    told = told_of()
    VrpcAdapter.once("create", lambda data: VrpcAdapter.delete(data["instance"]))
    request = {
        "c": "Counted",
        "f": "__createShared__",
        "a": ["refused"],
        "s": "test/me/s",
    }
    VrpcAdapter._call(request)
    assert request["r"] == "refused"
    assert [event for event, _ in told] == ["create"]
    assert VrpcAdapter.get_available_instances("Counted") == []


def test_the_adapter_takes_listeners_once_and_gives_them_all_back():
    VrpcAdapter.register(Counted)
    told = []
    VrpcAdapter.once("create", told.append)
    VrpcAdapter.on("instanceNew", told.append)
    VrpcAdapter.create("Counted", "one")
    VrpcAdapter.remove_all_listeners("instanceNew")
    VrpcAdapter.create("Counted", "two")
    assert [data["instance"] for data in told] == ["one", "one"]


def test_plugins_register_themselves_when_their_path_is_added():
    VrpcAdapter.add_plugin_path(f"{FIXTURES}/plugins")
    assert sorted(VrpcAdapter.get_available_classes()) == ["PluginOne", "PluginTwo"]
    assert VrpcAdapter.create("PluginTwo", "two").which() == "two"


def test_a_plugin_path_is_searched_as_deep_as_it_is_told():
    # as vrpc-js does: 0 is the directory alone
    VrpcAdapter.add_plugin_path(f"{FIXTURES}/plugins", max_level=0)
    assert VrpcAdapter.get_available_classes() == ["PluginOne"]


def test_a_plugin_path_may_be_absolute():
    here = os.path.dirname(os.path.abspath(__file__))
    VrpcAdapter.add_plugin_path(os.path.join(here, FIXTURES, "plugins"), max_level=0)
    assert VrpcAdapter.get_available_classes() == ["PluginOne"]


def test_a_plugin_path_that_does_not_exist_is_an_error():
    with pytest.raises(FileNotFoundError, match="doesNotExist"):
        VrpcAdapter.add_plugin_path(f"{FIXTURES}/doesNotExist")


def test_a_plugin_that_cannot_be_loaded_is_an_error():
    # as vrpc-js does: what it raises is whose who added the path
    with pytest.raises(RuntimeError, match="this plugin is broken"):
        VrpcAdapter.add_plugin_path(f"{FIXTURES}/unloadable")


def test_a_path_that_names_no_file_is_an_error():
    with pytest.raises(FileNotFoundError, match="Nothing.py"):
        VrpcAdapter.register(f"{FIXTURES}/Nothing")


def test_a_class_without_docstrings_has_no_meta_data():
    VrpcAdapter.register(Silent)
    assert VrpcAdapter.get_meta_data("Silent") == {}


def test_a_class_that_is_not_registered_has_no_meta_data():
    assert VrpcAdapter.get_meta_data("DoesNotExist") == {}


def test_only_documented_public_functions_have_meta_data():
    VrpcAdapter.register(Rest)
    assert sorted(VrpcAdapter.get_meta_data("Rest")) == [
        "__createShared__",
        "name",
        "plain",
        "resize",
        "version",
    ]


def test_the_meta_data_of_a_function_describes_it():
    VrpcAdapter.register(Rest)
    assert VrpcAdapter.get_meta_data("Rest")["resize"] == {
        "description": "Changes the size",
        "params": [
            {
                "name": "size",
                "optional": False,
                "description": "the new size",
                "type": "int",
            },
            {
                "name": "force",
                "optional": True,
                "description": "whether to shrink as well",
                "type": "bool",
                # as the code has it, and only where there is one (16.3)
                "defaultValue": "False",
            },
        ],
        "ret": {"description": "the size it had", "type": "int"},
    }


def test_a_function_that_documents_no_return_has_none():
    VrpcAdapter.register(Rest)
    assert VrpcAdapter.get_meta_data("Rest")["name"] == {
        "description": "What it is called",
        "params": [],
        "ret": None,
    }


def test_a_parameter_nobody_gave_a_type_has_none():
    VrpcAdapter.register(Rest)
    param = VrpcAdapter.get_meta_data("Rest")["plain"]["params"][0]
    assert param["name"] == "value"
    assert param["type"] == ""


def test_a_type_comes_from_the_docstring_where_no_annotation_gives_it():
    VrpcAdapter.register(Rest)
    params = VrpcAdapter.get_meta_data("Rest")["__createShared__"]["params"]
    assert [(param["name"], param["type"]) for param in params] == [
        ("instanceName", "string"),
        ("name", "str"),
        ("size", "int"),
    ]


def test_the_constructor_is_documented_as_the_creation_of_an_instance():
    VrpcAdapter.register(Rest)
    created = VrpcAdapter.get_meta_data("Rest")["__createShared__"]
    assert created["description"] == "Makes a thing"
    assert created["params"][0] == {
        "name": "instanceName",
        "optional": False,
        "description": "Name of the instance to be created",
        "type": "string",
    }
    assert [param["optional"] for param in created["params"]] == [False, False, True]
    assert "defaultValue" not in created["params"][1]
    assert created["params"][2]["defaultValue"] == "3"


def test_a_static_function_is_documented_as_well():
    VrpcAdapter.register(Rest)
    assert VrpcAdapter.get_meta_data("Rest")["version"] == {
        "description": "Which version this is",
        "params": [],
        "ret": {"description": "the version", "type": "str"},
    }


@pytest.mark.parametrize("klass", [Google, Numpy], ids=lambda klass: klass.__name__)
def test_docstrings_are_read_in_the_styles_python_knows(klass):
    VrpcAdapter.register(klass)
    meta = VrpcAdapter.get_meta_data(klass.__name__)["resize"]
    assert meta["description"] == "Changes the size"
    assert [
        (param["name"], param["type"], param["description"], param["optional"])
        for param in meta["params"]
    ] == [
        ("size", "int", "the new size", False),
        ("force", "bool", "whether to shrink as well", True),
    ]
    assert meta["ret"] == {"description": "the size it had", "type": "int"}


def test_inherited_functions_keep_their_documentation():
    VrpcAdapter.register(Heir)
    meta = VrpcAdapter.get_meta_data("Heir")
    assert meta["own"]["description"] == "Its own function"
    assert meta["resize"]["description"] == "Changes the size"
    assert meta["__createShared__"]["description"] == "Makes a thing"


@pytest.mark.parametrize(
    "klass", [Rest, Google, Numpy, Heir, Silent], ids=lambda klass: klass.__name__
)
def test_meta_data_is_what_json_can_carry(klass):
    VrpcAdapter.register(klass)
    meta = VrpcAdapter.get_meta_data(klass.__name__)
    assert json.loads(json.dumps(meta)) == meta


# --- a class offered in part (protocol, section 16.5) ---


class Part:
    def __init__(self, options=None):
        """Makes one"""
        self.options = options

    def read(self):
        """
        What it holds

        :nosideeffects:
        """

    def write(self, value):
        """Changes what it holds"""

    @staticmethod
    def unit():
        return "bar"


def published(class_name):
    entry = VrpcAdapter._function_registry[class_name]
    return entry["member_functions"], entry["static_functions"], sorted(entry["meta"])


def test_include_offers_what_it_names():
    VrpcAdapter.register(Part, include=["read", "unit"])
    assert published("Part") == (
        ["read"],
        ["unit", "__callAll__", "__callMatching__"],
        ["read"],
    )


def test_exclude_offers_all_else():
    VrpcAdapter.register(Part, exclude=["write", "@create", "@delete"])
    assert published("Part") == (
        ["read"],
        ["unit", "__callAll__", "__callMatching__"],
        ["read"],
    )


def test_what_stands_for_the_reserved_functions_is_read_out():
    VrpcAdapter.register(Part, include=["read", "@create", "@delete"])
    assert published("Part")[1] == [
        "__createIsolated__",
        "__createShared__",
        "__callAll__",
        "__callMatching__",
        "__delete__",
    ]
    assert "__createShared__" in published("Part")[2]
    VrpcAdapter.register(Part, include=["@createIsolated"])
    assert published("Part") == ([], ["__createIsolated__"], ["__createShared__"])


def test_what_is_declared_free_of_side_effects_is_named_at_once():
    VrpcAdapter.register(
        Part, include=["@nosideeffects"], meta={"unit": {"nosideeffects": True}}
    )
    assert published("Part")[:2] == (
        ["read"],
        ["unit", "__callAll__", "__callMatching__"],
    )


@pytest.mark.parametrize(
    "lists, message",
    [
        ({"include": ["read"], "exclude": ["write"]}, "are both given"),
        ({"include": "read"}, "takes a list of function names"),
        ({"exclude": ["read", 5]}, "takes a list of function names"),
        ({"include": ["raed"]}, 'names "raed", which is no function'),
        ({"exclude": ["_hidden"]}, 'names "_hidden", which is no function'),
    ],
)
def test_a_list_that_cannot_be_right_fails_the_registration(lists, message):
    # a list that is misread would publish or hide by accident
    with pytest.raises(ValueError, match=message):
        VrpcAdapter.register(Part, **lists)
    assert VrpcAdapter.get_available_classes() == []


def test_a_registered_instance_is_offered_in_part_as_well():
    VrpcAdapter.register_instance(Part(), "Part", "part", include=["read"])
    assert published("Part") == (["read"], [], ["read"])
    with pytest.raises(ValueError, match="no request makes or deletes"):
        VrpcAdapter.register_instance(Part(), "Other", "other", include=["@create"])


# --- validated construction (protocol, section 16.4) ---

SCHEMA = {
    "type": "object",
    "properties": {
        "name": {"type": "string"},
        "size": {"type": "integer", "minimum": 0, "default": 3},
    },
    "required": ["name"],
}


def test_a_schema_validates_what_a_constructor_is_given():
    pytest.importorskip("jsonschema")
    VrpcAdapter.register(Part, schema=SCHEMA)
    with pytest.raises(ValueError, match="'name' is a required property"):
        VrpcAdapter.create("Part", "part", [{}])
    with pytest.raises(ValueError, match="-1 is less than the minimum of 0"):
        VrpcAdapter.create("Part", "part", [{"name": "a", "size": -1}])
    with pytest.raises(ValueError):
        VrpcAdapter.create("Part", "part")
    assert VrpcAdapter.get_available_instances("Part") == []


def test_a_schema_fills_in_its_defaults():
    pytest.importorskip("jsonschema")
    VrpcAdapter.register(Part, schema=SCHEMA)
    made = VrpcAdapter.create("Part", "part", [{"name": "a"}])
    assert made.options == {"name": "a", "size": 3}
    made = VrpcAdapter.create("Part", "other", [{"name": "b", "size": 7}])
    assert made.options == {"name": "b", "size": 7}


def test_what_is_no_schema_fails_the_registration():
    pytest.importorskip("jsonschema")
    with pytest.raises(Exception):
        VrpcAdapter.register(Part, schema={"type": "nonsense"})
    assert VrpcAdapter.get_available_classes() == []


def test_a_default_value_is_given_as_the_code_has_it():
    class Defaults:
        def take(self, name="none", ratio=0.5, items=None, flag=True):
            """
            Takes things

            :param name: a name
            :param ratio: a ratio
            :param items: some items
            :param flag: a flag
            """

    VrpcAdapter.register(Defaults)
    params = VrpcAdapter.get_meta_data("Defaults")["take"]["params"]
    assert [param["defaultValue"] for param in params] == [
        "'none'",
        "0.5",
        "None",
        "True",
    ]


def test_with_new_is_no_option():
    # what JavaScript needs to tell a class from a function, Python does not
    with pytest.raises(TypeError):
        VrpcAdapter.register(Part, with_new=True)
