"""
A class offered in part: its class info lists what it offers and nothing
else, and nothing else is reached (protocol, section 16.5)
"""

import pytest

from tests.harness import RemoteError, error_message, unique

MANY = ["__callAll__", "__callMatching__"]


def offered(connection, agent, class_name):
    info = connection.class_info(agent, class_name)
    return info["memberFunctions"], info["staticFunctions"]


def test_a_list_of_what_to_include_offers_that_and_no_other(agent, connection):
    # making instances and deleting them are named for what they do
    assert offered(connection, agent, "Shown") == (
        ["read"],
        ["unit", "__createShared__", *MANY, "__delete__"],
    )


def test_a_list_of_what_to_exclude_offers_all_else(agent, connection):
    assert offered(connection, agent, "Kept") == (
        ["read", "write"],
        ["unit", "__createShared__", *MANY, "__delete__"],
    )


def test_what_changes_nothing_can_be_offered_alone(agent, connection):
    # no request makes or deletes instances of it: it has those of its program
    assert offered(connection, agent, "Watched") == (["read"], ["unit", *MANY])


def test_only_what_is_offered_is_documented(agent, connection):
    meta = connection.class_info(agent, "Shown", concise=False)["meta"]
    assert sorted(meta) == ["__createShared__", "read", "unit"]
    assert meta["read"]["nosideeffects"] is True
    # the constructor is, while a request can construct at all
    meta = connection.class_info(agent, "Watched", concise=False)["meta"]
    assert sorted(meta) == ["read", "unit"]


def test_a_function_that_is_not_offered_is_not_reached(agent, connection):
    # CALL-1
    name = connection.create(agent, "Shown", 5)
    assert connection.call(agent, f"Shown/{name}/read") == 5
    for function in ("write", "reset"):
        answer = connection.request(agent, f"Shown/{name}/{function}", [1])
        assert error_message(answer) == f"Could not find function: {function}"
    assert connection.call(agent, f"Shown/{name}/read") == 5
    assert connection.call(agent, "Shown/unit") == "bar"
    # CALL-3: no agent subscribes the topic of what a class does not list
    for target in (
        "Shown/calibrate",
        "Shown/__createIsolated__",
        "Kept/__createIsolated__",
    ):
        i = connection.send(agent, target, [unique("never")])
        assert connection.is_unanswered(i, agent)


def test_instances_are_made_and_deleted_where_that_is_offered(agent, connection):
    name = connection.create(agent, "Shown", 5)
    assert connection.call(agent, "Shown/__delete__", [name]) is True
    name = connection.create(agent, "Kept", 5)
    connection.call(agent, f"Kept/{name}/write", [6])
    assert connection.call(agent, f"Kept/{name}/read") == 6


def test_a_class_without_creates_has_the_instances_of_its_program(agent, connection):
    name = unique("watched")
    for kind in ("__createShared__", "__createIsolated__", "__delete__"):
        i = connection.send(agent, f"Watched/{kind}", [name])
        assert connection.is_unanswered(i, agent)
    connection.call(agent, "Program/make", ["Watched", name, 7])
    assert connection.call(agent, f"Watched/{name}/read") == 7
    assert error_message(connection.request(agent, f"Watched/{name}/write", [1]))


def test_many_instances_are_called_with_what_is_offered_alone(agent, connection):
    # ALL-1
    name = connection.create(agent, "Shown", 5)
    results = connection.call(agent, "Shown/__callAll__", ["read"])
    assert {"id": name, "val": 5} in results
    for function in ("write", "reset"):
        with pytest.raises(RemoteError, match=f"Could not find function: {function}"):
            connection.call(agent, "Shown/__callAll__", [function, 1])
    with pytest.raises(RemoteError, match="Could not find function: write"):
        connection.call(agent, "Shown/__callMatching__", ["*", "write", 1])
