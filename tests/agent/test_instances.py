"""Creating and deleting instances (protocol, section 10)"""

import pytest

from tests.harness import PROTOCOL, error_message, unique, until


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
