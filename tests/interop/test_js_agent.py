"""The Python client uses an agent of vrpc-js, the reference implementation"""

import asyncio

import pytest

from tests.harness import Heard, eventually, in_thread, unique


@pytest.fixture
async def client(start_client, js_agent):
    return await start_client(knows=js_agent, agent=js_agent.name, timeout=5)


async def test_the_client_hears_of_the_agent_and_what_it_offers(client, js_agent):
    await eventually(
        lambda: "Calc" in client.get_system_information()[js_agent.name]["classes"],
        "the class info",
    )
    information = client.get_system_information()[js_agent.name]
    assert information["status"] == "online"
    assert information["v"] == 4
    assert "add" in information["classes"]["Calc"]["memberFunctions"]
    assert "version" in information["classes"]["Calc"]["staticFunctions"]


async def test_an_instance_is_created_and_called(client):
    calc = await client.create("Calc", args=[5])
    assert await calc.add(1) == 6
    assert await calc.value() == 6


@pytest.mark.parametrize(
    "value",
    [None, True, 0, 1.5, "", "größer ✓ 日本", [], {}, [1, [2, {"a": None}]]],
    ids=repr,
)
async def test_a_value_comes_back_as_it_was_sent(client, value):
    calc = await client.create("Calc")
    assert await calc.echo(value) == value


async def test_a_function_that_returns_nothing_returns_none(client):
    calc = await client.create("Calc")
    assert await calc.nothing() is None


async def test_a_static_function_is_called(client):
    assert await client.call_static("Calc", "version") == "1.0"
    assert await client.call_static("Calc", "multiply", [6, 7]) == 42


async def test_an_exception_is_raised_with_its_message(client):
    calc = await client.create("Calc")
    with pytest.raises(Exception, match="out of range"):
        await calc.fail("out of range")
    assert await calc.add(1) == 1


async def test_a_promise_is_awaited(client):
    calc = await client.create("Calc")
    assert await calc.later("done") == "done"


async def test_a_promise_that_rejects_raises_with_its_message(client):
    calc = await client.create("Calc")
    with pytest.raises(Exception, match="too late"):
        await calc.failLater("too late")


async def test_a_function_passed_as_argument_is_called_back(client):
    calc = await client.create("Calc")
    heard = Heard()
    await calc.callBack(heard, 1, "two")
    assert await heard.times(1) == [[1, "two"]]


async def test_a_listener_hears_the_events_of_an_instance(client):
    signal = await client.create("Signal")
    heard = Heard()
    await signal.on("changed", heard)
    await signal.trigger("changed", 1, "two")
    await signal.trigger("changed", 3)
    assert await heard.times(2) == [[1, "two"], [3]]


async def test_a_removed_listener_hears_nothing_more(client):
    signal = await client.create("Signal")
    heard = Heard()
    await signal.on("changed", heard)
    await signal.trigger("changed", 1)
    await heard.times(1)
    await signal.off("changed", heard)
    assert await signal.count("changed") == 0
    await signal.trigger("changed", 2)
    await signal.count("changed")
    await asyncio.sleep(0.2)
    assert heard.calls == [[1]]


async def test_the_listeners_of_two_clients_share_what_the_agent_registered(
    start_client, js_agent
):
    # protocol 4, EV-4: the agent listens once, however many subscribe
    clients = [
        await start_client(knows=js_agent, agent=js_agent.name) for _ in range(2)
    ]
    signal = await clients[0].create("Signal", instance=unique("signal"))
    same = await clients[1].get_instance(signal.vrpc_instance_id)
    first, second = Heard(), Heard()
    await signal.on("changed", first)
    await same.on("changed", second)
    assert await signal.count("changed") == 1
    await signal.trigger("changed", "news")
    assert await first.times(1) == [["news"]]
    assert await second.times(1) == [["news"]]


async def test_every_instance_of_a_class_is_called_at_once(
    start_client, broker, javascript
):
    from tests.harness import Agent
    from tests.interop.conftest import HERE

    agent = Agent(broker, program=HERE / "agent.js", interpreter="node")
    try:
        client = await start_client(knows=agent, agent=agent.name, timeout=5)
        for n in (1, 2):
            await client.create("Calc", instance=f"calc-{n}", args=[n])
        await client.create("Calc", instance="hidden", args=[9], is_isolated=True)
        results = await client.call_all("Calc", "value")
        assert sorted((entry["id"], entry["val"]) for entry in results) == [
            ("calc-1", 1),
            ("calc-2", 2),
        ]
    finally:
        agent.end()


async def test_an_isolated_instance_is_called(start_client, js_agent):
    client = await start_client(knows=js_agent, agent=js_agent.name, timeout=3)
    calc = await client.create("Calc", args=[4], is_isolated=True)
    assert await calc.add(1) == 5


async def test_an_instance_is_deleted(client, js_agent, connection):
    calc = await client.create("Calc")
    name = calc.vrpc_instance_id
    await calc.value()
    assert await client.delete(name) is True
    await in_thread(
        connection.class_info,
        js_agent,
        "Calc",
        lambda info: name not in info["instances"],
    )


async def test_an_instance_somebody_else_created_is_found(client, js_agent, connection):
    name = await in_thread(connection.create, js_agent, "Calc", 7)
    calc = await client.get_instance(name)
    assert await calc.value() == 7


async def test_the_agent_notices_that_the_client_ended(
    start_client, js_agent, connection
):
    client = await start_client(knows=js_agent, agent=js_agent.name)
    signal = await client.create("Signal", instance=unique("signal"))
    await signal.on("changed", Heard())
    count = f"Signal/{signal.vrpc_instance_id}/count"
    assert await in_thread(connection.call, js_agent, count, ["changed"]) == 1
    await client.end()
    for _ in range(60):
        if await in_thread(connection.call, js_agent, count, ["changed"]) == 0:
            return
        await asyncio.sleep(0.05)
    pytest.fail("The listener outlived its client")
