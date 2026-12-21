"""
An info that is taken back: a zero-length message on the topic of an agent
info or a class info reaches every connected client, which forgets the agent
or the class and tells so (protocol, CL-13)
"""

import asyncio

import pytest

from tests.harness import Heard, eventually, in_thread


def told(client):
    """What a client tells of what comes and goes, in the order it tells it"""
    events = []
    client.on(
        "instanceGone",
        lambda names, where: events.append(
            ("instanceGone", where["agent"], where["className"], sorted(names))
        ),
    )
    client.on(
        "classGone",
        lambda where: events.append(("classGone", where["agent"], where["className"])),
    )
    client.on("agentGone", lambda where: events.append(("agentGone", where["agent"])))
    return events


# --- an agent info ---


async def test_an_agent_another_client_unregistered_is_forgotten_by_every_client(
    start_client, start_agent, connection
):
    agent = start_agent()
    one = await start_client(knows=agent)
    two = await start_client(knows=agent)
    classes = sorted(two.get_available_classes(agent.name))
    assert "Calc" in classes
    await in_thread(connection.call, agent, "Program/end")

    def is_offline(client):
        return client.get_system_information()[agent.name]["status"] == "offline"

    await eventually(
        lambda: is_offline(one) and is_offline(two), "the agent to be offline"
    )
    assert agent.name in two.get_available_agents(must_be_online=False)

    told_one, told_two = told(one), told(two)
    assert await one.unregister_agent(agent.name) is True
    # gone at once for the client that unregistered it
    assert agent.name not in one.get_system_information()
    await eventually(
        lambda: agent.name not in two.get_system_information(), "it to be gone"
    )
    assert agent.name not in two.get_available_agents(must_be_online=False)
    assert two.get_available_classes(agent.name, must_be_online=False) == []
    await asyncio.sleep(0.3)
    for events in (told_one, told_two):
        # each class of it, then the agent: once, though the cleared infos
        # reach the client that sent them as well
        assert events[-1] == ("agentGone", agent.name)
        assert [event[0] for event in events].count("agentGone") == 1
        assert (
            sorted(event[2] for event in events if event[0] == "classGone") == classes
        )

    # a client that connects afterwards sees what the older ones see
    three = await start_client()
    await asyncio.sleep(0.3)
    assert agent.name not in three.get_available_agents(must_be_online=False)


async def test_an_agent_that_is_unregistered_and_serves_again_is_a_new_one(
    start_client, start_scripted, connection
):
    scripted = start_scripted(instances=["thing-1"])
    client = await start_client(knows=scripted)
    events = told(client)
    scripted.end()
    await eventually(
        lambda: scripted.name not in client.get_system_information(), "it to go"
    )
    assert events == [
        ("instanceGone", scripted.name, "Thing", ["thing-1"]),
        ("classGone", scripted.name, "Thing"),
        ("agentGone", scripted.name),
    ]
    scripted.announce(["thing-2"])
    scripted.status("online")
    await eventually(
        lambda: scripted.name in client.get_available_agents(), "it to be back"
    )
    await eventually(
        lambda: client.get_available_instances("Thing", scripted.name) == ["thing-2"],
        "its class",
    )


# --- a class info ---


def clear(scripted, class_name="Thing"):
    """As an agent clears the class info of a class it no longer offers (AG-5, AG-12)"""
    for info in ("__classInfoConcise__", "__classInfo__"):
        scripted._connection.publish(
            f"{scripted.topic}/{class_name}/{info}", "", retain=True
        )


@pytest.fixture
async def offered(start_client, start_scripted):
    """
    A class with two instances, played by hand, and a client that subscribed
    on one of them and on all of them
    """
    scripted = start_scripted(
        instances=["thing-1", "thing-2"], functions=("on",), statics=("__callAll__",)
    )
    client = await start_client(knows=scripted, agent=scripted.name, timeout=1)
    thing = await client.get_instance("thing-1")
    each, every = Heard(), Heard()
    declaring = asyncio.ensure_future(thing.on("noon", each))
    scripted.answer(await scripted.request("thing-1/on"), r=True)
    assert await declaring is True
    declaring = asyncio.ensure_future(client.call_all("Thing", "on", ["dusk", every]))
    scripted.answer(await scripted.request("__static__/__callAll__"), r=[])
    await declaring
    assert len(client.get_subscriptions()) == 2
    return scripted, client, each, every


async def test_a_class_that_is_taken_back_leaves_the_lists_and_is_told(offered):
    scripted, client, _, _ = offered
    events = told(client)
    assert "Thing" in client.get_available_classes()
    clear(scripted)
    await eventually(
        lambda: ("classGone", scripted.name, "Thing") in events, "the class to go"
    )
    assert client.get_available_classes() == []
    assert client.get_available_instances("Thing") == []
    assert client.get_available_member_functions("Thing") == []
    assert "Thing" not in client.get_system_information()[scripted.name]["classes"]
    # its instances first, then the class; the agent stays
    assert events == [
        ("instanceGone", scripted.name, "Thing", ["thing-1", "thing-2"]),
        ("classGone", scripted.name, "Thing"),
    ]
    assert scripted.name in client.get_available_agents()


async def test_what_was_subscribed_on_a_class_that_is_taken_back_is_lost(offered):
    # CL-9
    scripted, client, each, every = offered
    lost = []
    client.on(
        "lost",
        lambda _, reason, info: lost.append(
            (reason, info["instance"], info["callAll"])
        ),
    )
    ids = {
        it["functionName"] + str(it["callAll"]): it["id"]
        for it in client.get_subscriptions()
    }
    clear(scripted)
    await eventually(lambda: len(lost) == 2, "the losses")
    assert sorted(lost, key=str) == [
        ("classGone", None, True),
        ("instanceGone", "thing-1", False),
    ]
    assert client.get_subscriptions() == []
    for subscription_id in ids.values():
        scripted.say(subscription_id[5:], {"i": subscription_id, "a": ["thing-1", 1]})
    await asyncio.sleep(0.2)
    assert each.calls == [] and every.calls == []


async def test_a_create_on_a_class_that_was_taken_back_says_that_it_is_not_offered(
    offered,
):
    scripted, client, _, _ = offered
    clear(scripted)
    await eventually(lambda: client.get_available_classes() == [], "the class to go")
    with pytest.raises(TimeoutError) as failure:
        await client.create("Thing", instance="thing-3")
    assert str(failure.value) == (
        f'Connection to class "Thing" on agent "{scripted.name}" and domain "test"'
        f' timed out (> 1 s): agent "{scripted.name}" is online and offers no class'
        ' "Thing" (it offers: none)'
    )


async def test_the_instances_of_a_class_that_was_taken_back_are_found_no_more(
    start_client, start_agent, connection
):
    # the client's own isolated one included
    agent = start_agent()
    client = await start_client(knows=agent, agent=agent.name)
    shared = await client.create("Calc", instance="shared-one")
    mine = await client.create("Calc", is_isolated=True)
    await eventually(
        lambda: "shared-one" in client.get_available_instances("Calc"), "it"
    )
    gone = []
    client.on("classGone", gone.append)
    for info in ("__classInfoConcise__", "__classInfo__"):
        connection.publish(f"{agent.topic}/Calc/{info}", "", retain=True)
    await eventually(lambda: gone, "the class to go")
    for name in (shared.vrpc_instance_id, mine.vrpc_instance_id):
        with pytest.raises(LookupError, match=f"Could not find instance: {name}"):
            await client.get_instance(name, no_wait=True)


async def test_nothing_is_said_twice_nor_of_a_class_that_was_never_listed(offered):
    scripted, client, _, _ = offered
    events = told(client)
    clear(scripted)
    await eventually(lambda: len(events) == 2, "the class to go")
    clear(scripted)
    clear(scripted, "NoSuchClass")
    scripted._connection.publish(
        f"test/{scripted.name}-unheard/__agentInfo__", "", retain=True
    )
    await asyncio.sleep(0.3)
    assert len(events) == 2


async def test_a_class_that_is_announced_again_is_listed_again(offered):
    scripted, client, _, _ = offered
    clear(scripted)
    await eventually(lambda: client.get_available_classes() == [], "the class to go")
    scripted.announce(["thing-1", "thing-2"])
    await eventually(lambda: client.get_available_classes() == ["Thing"], "the class")
    assert client.get_available_instances("Thing") == ["thing-1", "thing-2"]
