"""Creating and deleting instances (protocol, section 10)"""

import json

import pytest

from tests.harness import PROTOCOL, error_message, unique, until


def compact(value):
    """A value as an error message quotes it, as JSON.stringify writes it"""
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)



def lists(name):
    return lambda info: name in info["instances"]


def test_a_create_is_answered_with_the_name_of_the_instance(agent, connection):
    # INST-1
    name = unique("calc")
    answer = connection.request(agent, "Calc/__createShared__", [name])
    assert answer["r"] == name
    assert answer.get("e") is None


def test_a_new_shared_instance_is_listed_in_both_class_infos(agent, connection):
    # INST-5, AG-7
    name = connection.create(agent, "Calc")
    for concise in (True, False):
        connection.class_info(agent, "Calc", lists(name), concise)


def test_the_arguments_of_a_create_go_to_the_constructor(agent, connection):
    name = connection.create(agent, "Calc", 5)
    assert connection.call(agent, f"Calc/{name}/value") == 5
    name = connection.create(agent, "Documented", "thing", 9)
    assert connection.call(agent, f"Documented/{name}/resize", [1]) == 9


def test_a_constructor_takes_its_defaults(agent, connection):
    name = connection.create(agent, "Calc")
    assert connection.call(agent, f"Calc/{name}/value") == 0


def test_instances_do_not_share_their_state(agent, connection):
    first = connection.create(agent, "Calc", 1)
    second = connection.create(agent, "Calc", 2)
    connection.call(agent, f"Calc/{first}/add", [10])
    assert connection.call(agent, f"Calc/{first}/value") == 11
    assert connection.call(agent, f"Calc/{second}/value") == 2


@pytest.mark.parametrize("name", ["with space", "a.b-c_d", "größe", "0", "Calculus"])
def test_an_instance_may_have_any_name_a_topic_level_can_be(agent, connection, name):
    name = f"{name}{unique('')}"
    connection.create(agent, "Calc", 3, name=name)
    assert connection.call(agent, f"Calc/{name}/value") == 3
    connection.class_info(agent, "Calc", lists(name))


def test_creating_an_instance_that_exists_constructs_nothing(agent, connection, other):
    # INST-4
    constructed = connection.call(agent, "Picky/count")
    name = connection.create(agent, "Picky", 1)
    assert other.call(agent, "Picky/__createShared__", [name, 2]) == name
    assert connection.call(agent, "Picky/count") == constructed + 1
    assert connection.call(agent, f"Picky/{name}/size") == 1


def test_a_constructor_that_raises_is_answered_with_its_error(agent, connection):
    name = unique("picky")
    answer = connection.request(agent, "Picky/__createShared__", [name, -1])
    assert error_message(answer) == "size must not be negative"
    assert answer.get("r") is None


def test_an_instance_that_could_not_be_constructed_does_not_exist(agent, connection):
    name = unique("picky")
    connection.request(agent, "Picky/__createShared__", [name, -1])
    later = connection.create(agent, "Picky", 1)
    info = connection.class_info(agent, "Picky", lists(later))
    assert name not in info["instances"]
    assert connection.is_gone(agent, f"Picky/{name}/size")
    # and its name is free
    assert connection.call(agent, "Picky/__createShared__", [name, 4]) == name
    assert connection.call(agent, f"Picky/{name}/size") == 4


def test_a_create_without_a_name_is_answered_with_an_error(agent, connection):
    answer = connection.request(agent, "Calc/__createShared__", [])
    assert error_message(answer)


@pytest.mark.parametrize(
    "name",
    ["a/b", "a+b", "a#b", "a*b", "", "__static__", 5, None, ["x"], {"a": 1}, True],
    ids=repr,
)
def test_a_name_that_cannot_name_an_instance_is_refused(agent, connection, name):
    # TOP-4, INST-2
    answer = connection.request(agent, "Calc/__createShared__", [name])
    assert error_message(answer) == f"Invalid instance name: {compact(name)}"
    answer = connection.request(agent, "Calc/__createIsolated__", [name])
    assert error_message(answer) == f"Invalid instance name: {compact(name)}"


@pytest.mark.parametrize("name", ["Calc", "Signal"])
def test_the_name_of_a_class_is_no_name_for_an_instance(agent, connection, name):
    # TOP-4: a request names its context by one topic level
    answer = connection.request(agent, "Calc/__createShared__", [name])
    assert error_message(answer) == (
        f'Invalid instance name: "{name}" is the name of a class'
    )
    assert connection.call(agent, "Calc/version") == "1.0"


def test_an_isolated_instance_refuses_every_connection_but_its_owner(
    agent, connection, other
):
    # INST-3
    name = connection.create(agent, "Calc", 4, is_isolated=True)
    refusal = f"Instance '{name}' is isolated to another connection"
    for target, args in (
        (f"Calc/{name}/value", []),
        (f"Calc/{name}/add", [1]),
        (f"Calc/{name}/doesNotExist", []),
        ("Calc/__delete__", [name]),
        ("Calc/__createIsolated__", [name]),
    ):
        assert error_message(other.request(agent, target, args)) == refusal
    assert connection.call(agent, f"Calc/{name}/value") == 4


def test_creating_its_isolated_instance_again_answers_the_owner_its_name(
    agent, connection
):
    # INST-4
    name = connection.create(agent, "Calc", 4, is_isolated=True)
    assert connection.call(agent, "Calc/__createIsolated__", [name, 9]) == name
    assert connection.call(agent, f"Calc/{name}/value") == 4


def test_a_create_of_the_other_kind_is_refused(agent, connection):
    # INST-4
    shared = connection.create(agent, "Calc")
    isolated = connection.create(agent, "Calc", is_isolated=True)
    answer = connection.request(agent, "Calc/__createIsolated__", [shared])
    assert error_message(answer) == f"Instance '{shared}' exists as a shared instance"
    answer = connection.request(agent, "Calc/__createShared__", [isolated])
    assert error_message(answer) == (
        f"Instance '{isolated}' exists as an isolated instance"
    )


def test_a_create_under_another_class_constructs_nothing(agent, connection):
    name = connection.create(agent, "Calc", 4)
    assert connection.call(agent, "Signal/__createShared__", [name]) == name
    assert connection.call(agent, f"Calc/{name}/value") == 4
    assert name not in connection.class_info(agent, "Signal")["instances"]


def test_a_delete_names_the_class_of_the_instance(agent, connection):
    # INST-6
    name = connection.create(agent, "Calc", 4)
    answer = connection.request(agent, "Signal/__delete__", [name])
    assert error_message(answer) == f"Instance '{name}' is not of class 'Signal'"
    assert connection.call(agent, f"Calc/{name}/value") == 4


@pytest.mark.parametrize("args", [[], [5], [None], [["x"]]], ids=repr)
def test_a_delete_that_names_no_instance_answers_false(agent, connection, args):
    assert connection.call(agent, "Calc/__delete__", args) is False


@pytest.mark.parametrize("class_name", ["Closed", "Exited"])
def test_a_deleted_instance_gives_back_what_it_holds(agent, connection, class_name):
    # INST-6: through close(), or as the end of a with statement would
    held, name = unique("held"), unique("closed")
    connection.create(agent, class_name, held, name=name)
    assert held not in connection.call(agent, "Program/closed")
    assert connection.request(agent, f"{class_name}/__delete__", [name])["r"] is True
    assert held in connection.call(agent, "Program/closed")


def test_a_delete_that_takes_time_is_answered_as_a_promise(agent, connection):
    # INST-6: aclose() is awaited
    held, name = unique("held"), unique("closed")
    connection.create(agent, "AsyncClosed", held, 0.2, name=name)
    first = connection.request(agent, "AsyncClosed/__delete__", [name])
    assert first["r"].startswith("__p__")
    assert held not in connection.call(agent, "Program/closed")
    assert connection.answer(first["r"], "the second answer")["r"] is True
    assert held in connection.call(agent, "Program/closed")


def test_the_name_of_a_deleted_instance_is_free_at_once(agent, connection):
    # INST-6: also while the old object still gives back what it holds
    name = unique("closed")
    connection.create(agent, "AsyncClosed", "old", 0.5, name=name)
    pending = connection.request(agent, "AsyncClosed/__delete__", [name])["r"]
    connection.create(agent, "AsyncClosed", "new", name=name)
    assert connection.call(agent, f"AsyncClosed/{name}/name") == "new"
    assert connection.answer(pending, "the second answer")["r"] is True
    assert connection.call(agent, f"AsyncClosed/{name}/name") == "new"


def test_a_delete_is_answered_with_true_also_when_closing_fails(agent, connection):
    # INST-6: the instance is gone either way
    name = connection.create(agent, "Broken")
    assert connection.call(agent, "Broken/__delete__", [name]) is True
    assert connection.is_gone(agent, f"Broken/{name}/close")
    assert agent.is_running


def test_a_delete_is_answered_with_true_also_when_closing_never_ends(
    start_agent, connection
):
    agent = start_agent(env={"TEST_DISPOSE_TIMEOUT": "0.3"})
    name = connection.create(agent, "AsyncClosed", "stuck", 60)
    assert connection.call(agent, "AsyncClosed/__delete__", [name], timeout=3) is True


def test_the_instances_of_a_connection_that_left_give_back_what_they_hold(
    agent, connect, connection
):
    # INST-7
    owner, held = connect(), unique("held")
    owner.create(agent, "Closed", held, is_isolated=True)
    owner.end()
    until(lambda: held in connection.call(agent, "Program/closed"), "it to close", 3)


def test_an_instance_the_program_makes_through_the_adapter_is_served(
    agent, connection
):
    # INST-5 holds for it as for one a request made
    name = unique("made")
    connection.call(agent, "Program/make", ["Calc", name, 9])
    connection.class_info(agent, "Calc", lists(name))
    assert connection.call(agent, f"Calc/{name}/value", timeout=2) == 9


def test_an_instance_the_program_registers_while_it_serves_is_served(
    agent, connection
):
    name = unique("registered")
    connection.call(agent, "Program/register_instance", [name, 7])
    connection.class_info(agent, "Calc", lists(name))
    assert connection.call(agent, f"Calc/{name}/add", [1], timeout=2) == 8


def test_an_instance_the_program_deletes_is_gone(agent, connection):
    # INST-6 holds for it as for one a request deleted
    held, name = unique("held"), unique("closed")
    connection.create(agent, "Closed", held, name=name)
    connection.class_info(agent, "Closed", lists(name))
    assert connection.call(agent, "Program/delete", [name]) is True
    connection.class_info(agent, "Closed", lambda info: name not in info["instances"])
    assert connection.is_gone(agent, f"Closed/{name}/close")
    assert held in connection.call(agent, "Program/closed")
    assert connection.call(agent, "Program/delete", [name]) is False


def test_a_class_the_program_registers_while_it_serves_is_offered(
    start_agent, connect
):
    # AG-16
    agent = start_agent()
    watcher = connect()
    watcher.subscribe(f"{agent.topic}/Late/__classInfoConcise__")
    watcher.call(agent, "Program/register_late")
    info = watcher.class_info(agent, "Late")
    assert info["memberFunctions"] == ["value"]
    assert "version" in info["staticFunctions"]
    assert watcher.call(agent, "Late/version", timeout=2) == "late"
    name = watcher.create(agent, "Late", 3)
    assert watcher.call(agent, f"Late/{name}/value") == 3


def test_an_instance_takes_requests_before_its_creation_is_answered(
    start_agent, start_fake_broker
):
    # INST-5: the creator calls it as soon as it has the answer
    broker = start_fake_broker()
    agent = start_agent(broker=broker, is_ready=False)
    until(lambda: broker.on(f"{agent.topic}/__agentInfo__"), "the agent to serve")
    sender = "test/somebody/secret"
    broker.deliver(
        f"{agent.topic}/Calc/__static__/__createShared__",
        {"a": ["mine"], "i": 1, "s": sender, "v": PROTOCOL},
    )
    until(lambda: broker.on(sender), "the answer")
    packets = broker.all()
    answered = next(i for i, p in enumerate(packets) if p.get("topic") == sender)
    subscribed = [
        topic
        for packet in packets[:answered]
        if packet["cmd"] == "subscribe"
        for topic in packet["topics"]
    ]
    assert f"{agent.topic}/Calc/mine/+" in subscribed


def test_an_isolated_instance_is_not_listed(agent, connection):
    # INST-3, AG-8
    hidden = connection.create(agent, "Calc", is_isolated=True)
    shown = connection.create(agent, "Calc")
    for concise in (True, False):
        info = connection.class_info(agent, "Calc", lists(shown), concise)
        assert hidden not in info["instances"]


def test_an_isolated_instance_serves_the_connection_that_created_it(
    agent, connection
):
    name = connection.create(agent, "Calc", 4, is_isolated=True)
    assert connection.call(agent, f"Calc/{name}/add", [1]) == 5


def test_a_delete_is_answered_with_true(agent, connection):
    # INST-6
    name = connection.create(agent, "Calc")
    assert connection.request(agent, "Calc/__delete__", [name])["r"] is True


def test_a_deleted_instance_is_no_longer_listed(agent, connection):
    keeps = connection.create(agent, "Calc")
    name = connection.create(agent, "Calc")
    connection.class_info(agent, "Calc", lists(name))
    connection.call(agent, "Calc/__delete__", [name])
    for concise in (True, False):
        info = connection.class_info(
            agent, "Calc", lambda info: name not in info["instances"], concise
        )
        assert keeps in info["instances"]


def test_no_request_reaches_a_deleted_instance(agent, connection):
    name = connection.create(agent, "Calc")
    connection.call(agent, "Calc/__delete__", [name])
    i = connection.send(agent, f"Calc/{name}/value")
    assert connection.is_unanswered(i, agent)


def test_deleting_an_instance_that_does_not_exist_answers_false(agent, connection):
    assert connection.call(agent, "Calc/__delete__", ["nobody"]) is False


def test_the_name_of_a_deleted_instance_is_free(agent, connection):
    name = connection.create(agent, "Calc", 5)
    connection.call(agent, "Calc/__delete__", [name])
    connection.create(agent, "Calc", 1, name=name)
    assert connection.call(agent, f"Calc/{name}/value") == 1


def test_an_isolated_instance_is_deleted_by_its_owner(agent, connection):
    name = connection.create(agent, "Calc", is_isolated=True)
    assert connection.call(agent, "Calc/__delete__", [name]) is True
    assert connection.is_gone(agent, f"Calc/{name}/value")


def test_deleting_one_instance_leaves_the_others(agent, connection):
    stays = connection.create(agent, "Calc", 7)
    goes = connection.create(agent, "Calc")
    connection.call(agent, "Calc/__delete__", [goes])
    assert connection.call(agent, f"Calc/{stays}/value") == 7


def test_an_instance_the_program_makes_while_it_serves_is_listed(agent, connection):
    name = unique("made")
    connection.call(agent, "Program/create", ["Calc", name, 9])
    for concise in (True, False):
        connection.class_info(agent, "Calc", lists(name), concise)


def test_an_instance_the_program_makes_while_it_serves_is_called(agent, connection):
    name = unique("made")
    connection.call(agent, "Program/create", ["Calc", name, 9])
    assert connection.call(agent, f"Calc/{name}/value", timeout=2) == 9


def test_many_instances_are_listed_and_called(start_agent, connection):
    agent = start_agent()
    names = [connection.create(agent, "Calc", n, name=f"calc-{n}") for n in range(20)]
    info = connection.class_info(agent, "Calc", lambda info: len(info["instances"]) == 20)
    assert sorted(info["instances"]) == sorted(names)
    assert [connection.call(agent, f"Calc/{n}/value") for n in names] == list(range(20))
