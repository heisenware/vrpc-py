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
    with pytest.raises(ValueError, match="nobody"):
        await client.get_instance("nobody")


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
    with pytest.raises(ValueError):
        await client.get_instance(name)


async def test_deleting_an_instance_that_does_not_exist_fails(start_client, agent):
    client = await start_client(knows=agent, timeout=1)
    with pytest.raises(ValueError, match="nobody"):
        await client.delete("nobody")


async def test_deleting_with_agent_and_class_given_needs_no_search(client, agent):
    calc = await client.create("Calc")
    deleted = await client.delete(
        calc.vrpc_instance_id, agent=agent.name, class_name="Calc"
    )
    assert deleted is True
    assert await client.delete("nobody", agent=agent.name, class_name="Calc") is False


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
    results = {entry["id"]: entry for entry in await client.call_all("Picky", "fits", [10])}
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
