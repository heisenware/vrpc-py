"""Creating, finding and deleting instances through a client (protocol, section 10)"""

import asyncio

import pytest

from tests.harness import eventually, in_thread, unique


def error(entry):
    err = entry.get("err")
    return err["message"] if isinstance(err, dict) else err


async def test_a_created_instance_is_a_proxy_that_knows_its_name(client):
    calc = await client.create("Calc", instance=unique("mine"))
    assert calc.vrpc_instance_id.startswith("mine")
    assert await calc.value() == 0


async def test_an_instance_without_a_name_gets_one(client):
    first = await client.create("Calc")
    second = await client.create("Calc")
    assert first.vrpc_instance_id != second.vrpc_instance_id
    assert len(first.vrpc_instance_id) >= 8


async def test_the_arguments_of_a_create_go_to_the_constructor(client):
    calc = await client.create("Calc", args=[5])
    assert await calc.value() == 5


async def test_a_constructor_that_raises_raises_at_the_client(client):
    with pytest.raises(Exception, match="size must not be negative"):
        await client.create("Picky", args=[-1])


async def test_creating_an_instance_needs_an_agent(start_client, agent):
    client = await start_client(knows=agent)
    with pytest.raises(ValueError):
        await client.create("Calc")
    calc = await client.create("Calc", agent=agent.name)
    assert await calc.value() == 0


async def test_creating_an_instance_that_exists_gives_a_proxy_to_it(client):
    name = unique("same")
    first = await client.create("Calc", instance=name, args=[5])
    await first.add(1)
    second = await client.create("Calc", instance=name, args=[100])
    assert await second.value() == 6


async def test_an_isolated_instance_is_called_through_its_proxy(start_client, agent):
    client = await start_client(knows=agent, agent=agent.name, timeout=3)
    calc = await client.create("Calc", args=[4], is_isolated=True)
    assert await calc.add(1) == 5


async def test_an_isolated_instance_is_gone_when_its_client_ends(
    start_client, agent, connection
):
    client = await start_client(knows=agent, agent=agent.name)
    calc = await client.create("Calc", is_isolated=True)
    target = f"Calc/{calc.vrpc_instance_id}/value"
    assert await calc.value() == 0
    assert not await in_thread(connection.is_gone, agent, target)
    await client.end()
    for _ in range(100):
        if await in_thread(connection.is_gone, agent, target):
            return
        await asyncio.sleep(0.05)
    pytest.fail("The instance outlived its client")


async def test_an_instance_is_found_by_its_name(start_client, agent, connection):
    name = await in_thread(connection.create, agent, "Calc", 7)
    client = await start_client(knows=agent)
    calc = await client.get_instance(name)
    assert await calc.value() == 7


async def test_an_instance_is_found_with_agent_and_class_given(
    start_client, agent, connection
):
    name = await in_thread(connection.create, agent, "Calc", 7)
    client = await start_client(knows=agent)
    calc = await client.get_instance(name, agent=agent.name, class_name="Calc")
    assert await calc.value() == 7


async def test_an_instance_that_does_not_exist_is_not_found(start_client, agent):
    client = await start_client(knows=agent, timeout=1)
    with pytest.raises(LookupError) as failure:
        await client.get_instance("nobody")
    assert str(failure.value) == "Could not find instance: nobody (> 1 s)"


async def test_two_clients_reach_the_same_instance(start_client, agent):
    one = await start_client(knows=agent, agent=agent.name)
    two = await start_client(knows=agent, agent=agent.name)
    mine = await one.create("Calc", instance=unique("ours"), args=[1])
    theirs = await two.get_instance(mine.vrpc_instance_id)
    await mine.add(1)
    assert await theirs.add(1) == 3


async def test_a_cached_proxy_is_given_again(client):
    calc = await client.create("Calc", cache_proxy=True)
    assert await client.get_instance(calc.vrpc_instance_id) is calc
    other = await client.create("Calc")
    assert await client.get_instance(other.vrpc_instance_id) is not other


async def test_deleting_an_instance_returns_true(client):
    calc = await client.create("Calc")
    assert await client.delete(calc.vrpc_instance_id) is True


async def test_a_deleted_instance_is_no_longer_found(start_client, agent):
    client = await start_client(knows=agent, agent=agent.name, timeout=1)
    calc = await client.create("Calc")
    name = calc.vrpc_instance_id
    await calc.value()
    gone = []
    client.on("instanceGone", lambda names, where: gone.extend(names))
    await client.delete(name)
    # the class info tells it, a moment after the delete was answered
    await eventually(lambda: name in gone, "the instance to be gone")
    with pytest.raises(LookupError):
        await client.get_instance(name)


async def test_what_a_client_deleted_is_gone_for_it_at_once(start_client, agent):
    # the answer and the class info travel on different topics, and a broker
    # need not keep their order
    client = await start_client(knows=agent, agent=agent.name)
    calc = await client.create("Calc")
    name = calc.vrpc_instance_id
    await eventually(lambda: name in client.get_available_instances("Calc"), "it")
    gone = []
    client.on("instanceGone", lambda names, where: gone.append((names, where)))
    assert await client.delete(name) is True
    assert name not in client.get_available_instances("Calc")
    where = {"domain": "test", "agent": agent.name, "className": "Calc"}
    assert gone == [([name], where)]
    with pytest.raises(LookupError):
        await client.get_instance(name, no_wait=True)


async def test_deleting_an_instance_that_does_not_exist_fails(start_client, agent):
    client = await start_client(knows=agent, timeout=1)
    with pytest.raises(LookupError, match="Could not find instance: nobody"):
        await client.delete("nobody")
    # as vrpc-js does: also when it is told where to look
    with pytest.raises(LookupError, match="Could not find instance: nobody"):
        await client.delete("nobody", agent=agent.name, class_name="Calc")


async def test_an_instance_is_deleted_where_the_client_is_told_to(client, agent):
    calc = await client.create("Calc")
    deleted = await client.delete(
        calc.vrpc_instance_id, agent=agent.name, class_name="Calc"
    )
    assert deleted is True


async def test_an_instance_of_an_agent_that_is_offline_is_not_found(
    start_client, start_agent
):
    agent = start_agent()
    client = await start_client(knows=agent, agent=agent.name, timeout=1)
    calc = await client.create("Calc", instance=unique("left"))
    await eventually(
        lambda: calc.vrpc_instance_id in client.get_available_instances("Calc"), "it"
    )
    agent.kill()
    await eventually(lambda: not client.get_available_agents(), "it to go", 5)
    with pytest.raises(LookupError) as failure:
        await client.get_instance(calc.vrpc_instance_id)
    # and the client says why, as far as it can tell
    assert str(failure.value) == (
        f"Could not find instance: {calc.vrpc_instance_id} (> 1 s):"
        f' agent "{agent.name}" lists it and is offline'
    )


async def test_an_isolated_instance_is_found_by_the_client_that_created_it(
    start_client, agent
):
    # no class info lists it: its creator remembers it
    client = await start_client(knows=agent, agent=agent.name, timeout=1)
    other = await start_client(knows=agent, agent=agent.name, timeout=1)
    name = unique("own")
    await client.create("Calc", instance=name, args=[4], is_isolated=True)
    mine = await client.get_instance(name)
    assert await mine.value() == 4
    with pytest.raises(LookupError):
        await other.get_instance(name)
    assert await client.delete(name) is True
    with pytest.raises(LookupError):
        await client.get_instance(name)


async def test_a_kept_proxy_is_given_for_its_agent_and_class_only(client, agent):
    # instance names are unique per agent only
    calc = await client.create("Calc", cache_proxy=True)
    name = calc.vrpc_instance_id
    assert await client.get_instance(name) is calc
    assert await client.get_instance(name, agent=agent.name, class_name="Calc") is calc
    with pytest.raises(LookupError):
        await client.get_instance(name, class_name="Signal", no_wait=True)


async def test_call_all_gives_one_result_per_instance(start_client, start_agent):
    # an agent of its own: no other test makes instances there
    agent = start_agent()
    client = await start_client(knows=agent, agent=agent.name)
    for n in (1, 2, 3):
        await client.create("Calc", instance=f"calc-{n}", args=[n])
    await client.create("Calc", instance="hidden", args=[9], is_isolated=True)
    results = await client.call_all("Calc", "value")
    assert sorted((entry["id"], entry["val"]) for entry in results) == [
        ("calc-1", 1),
        ("calc-2", 2),
        ("calc-3", 3),
    ]
    assert [error(entry) for entry in results] == [None, None, None]


async def test_call_all_passes_its_arguments(start_client, start_agent):
    agent = start_agent()
    client = await start_client(knows=agent, agent=agent.name)
    for n in (1, 2):
        await client.create("Calc", instance=f"calc-{n}", args=[n])
    results = await client.call_all("Calc", "add", [10])
    assert sorted(entry["val"] for entry in results) == [11, 12]


async def test_call_all_tells_which_instance_failed(start_client, start_agent):
    agent = start_agent()
    client = await start_client(knows=agent, agent=agent.name)
    await client.create("Picky", instance="small", args=[1])
    await client.create("Picky", instance="big", args=[100])
    results = {
        entry["id"]: entry for entry in await client.call_all("Picky", "fits", [10])
    }
    assert results["small"]["val"] is True
    assert error(results["big"]) == "does not fit"


async def test_call_all_reaches_every_agent_of_the_domain(start_client, start_agent):
    agents = [start_agent(domain="two-agents") for _ in range(2)]
    client = await start_client(domain="two-agents")
    await eventually(
        lambda: len(client.get_available_agents()) == 2, "the client to know both"
    )
    for n, agent in enumerate(agents):
        await client.create("Calc", instance=f"calc-{n}", args=[n], agent=agent.name)
    results = await client.call_all("Calc", "value")
    assert sorted((entry["id"], entry["val"]) for entry in results) == [
        ("calc-0", 0),
        ("calc-1", 1),
    ]


async def test_an_instance_the_client_has_not_heard_of_fails_at_once_if_asked_so(
    start_client, agent
):
    client = await start_client(knows=agent, timeout=10)
    started = asyncio.get_running_loop().time()
    with pytest.raises(LookupError) as failure:
        await client.get_instance("nobody", no_wait=True)
    assert str(failure.value) == "Could not find instance: nobody"
    with pytest.raises(LookupError, match="Could not find instance: nobody"):
        await client.delete("nobody", no_wait=True)
    assert asyncio.get_running_loop().time() - started < 1


async def test_the_instances_a_selection_names_are_called(start_client, start_agent):
    # ALL-4: one request, however many instances
    agent = start_agent()
    client = await start_client(knows=agent, agent=agent.name)
    for number, name in enumerate(("line-1", "line-2", "press-1")):
        await client.create("Calc", instance=name, args=[number])
    selected = await client.call_all("Calc", "value", instances="line-*")
    assert sorted((entry["id"], entry["val"]) for entry in selected) == [
        ("line-1", 0),
        ("line-2", 1),
    ]
    several = await client.call_all(
        "Calc", "add", [10], instances=["press-1", "line-2"]
    )
    assert sorted((entry["id"], entry["val"]) for entry in several) == [
        ("line-2", 11),
        ("press-1", 12),
    ]


@pytest.mark.parametrize("selection", ["", [], ["a", ""], 5, ["a", 5]], ids=repr)
async def test_what_is_no_selection_is_refused(client, selection):
    with pytest.raises(ValueError, match="Invalid instances: .* \\(a name pattern"):
        await client.call_all("Calc", "value", instances=selection)


async def test_several_agents_are_asked_at_once_and_every_entry_names_its_agent(
    start_client, start_agent
):
    names = [f"edge-{n}" for n in (1, 2)] + ["core-1"]
    agents = [start_agent(domain="several", name=name) for name in names]
    client = await start_client(domain="several")
    await eventually(
        lambda: all(
            "Calc" in client.get_system_information().get(name, {}).get("classes", {})
            for name in names
        ),
        "the client to know all",
    )
    for number, agent in enumerate(agents):
        await client.create(
            "Calc", instance=f"calc-{number}", args=[number + 1], agent=agent.name
        )

    def told(results):
        return sorted((entry["agent"], entry["id"], entry["val"]) for entry in results)

    everywhere = [
        ("core-1", "calc-2", 3),
        ("edge-1", "calc-0", 1),
        ("edge-2", "calc-1", 2),
    ]
    assert told(await client.call_all("Calc", "value")) == everywhere
    assert told(await client.call_all("Calc", "value", agent="*")) == everywhere
    assert (
        told(await client.call_all("Calc", "value", agent="edge-*")) == everywhere[1:]
    )
    listed = await client.call_all("Calc", "value", agent=["core-1", "edge-2"])
    assert told(listed) == [everywhere[0], everywhere[2]]
    one = await client.call_all("Calc", "value", agent="edge-1")
    assert one == [{"id": "calc-0", "val": 1}]


async def test_an_agent_that_fails_as_a_whole_fails_for_its_instances(
    start_client, start_agent
):
    agents = [start_agent(domain="failing") for _ in range(2)]
    client = await start_client(domain="failing")
    await eventually(lambda: len(client.get_available_agents()) == 2, "both agents")
    for number, agent in enumerate(agents):
        await client.create("Calc", instance=f"calc-{number}", agent=agent.name)
        await client.create("Signal", instance=f"signal-{number}", agent=agent.name)
    await eventually(
        lambda: all(client.get_available_instances("Calc", a.name) for a in agents),
        "the instances to be listed",
    )
    results = await client.call_all("Calc", "doesNotExist", agent="*")
    assert sorted(entry["id"] for entry in results) == ["calc-0", "calc-1"]
    # in the words of the call that failed
    assert sorted(entry["err"]["message"] for entry in results) == sorted(
        f"[vrpc {agent.name}-Calc-doesNotExist]: Could not find function: doesNotExist"
        for agent in agents
    )
