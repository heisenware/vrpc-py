"""
A declaration that does not end in a subscription: what the agent answered
with an error, what never left the client, and what got no answer (protocol,
CL-6, EV-7). And add_listener, which is on (section 12.2).
"""

import asyncio

import pytest

import vrpc
from tests.harness import Heard, eventually


async def comes_back(client, scripted):
    """The agent goes offline and is back: a client declares again what it holds"""
    status = lambda: client.get_system_information()[scripted.name]["status"]  # noqa: E731
    scripted.status("offline")
    await eventually(lambda: status() == "offline", "the agent to be offline")
    scripted.status("online")
    await eventually(lambda: status() == "online", "the agent to be back")


@pytest.fixture
async def thing(start_client, start_scripted):
    """An instance of an agent played by hand, the agent and the client that knows it"""
    scripted = start_scripted(instances=["thing-1"], functions=("on",))
    client = await start_client(knows=scripted, timeout=1)
    return await client.get_instance("thing-1"), scripted, client


# --- one the agent answered with an error ---


async def test_a_declaration_the_agent_refused_leaves_no_subscription(thing):
    # CL-6, EV-7: the agent keeps nothing of a declaration that fails
    proxy, scripted, client = thing
    heard, lost = Heard(), []
    client.on("lost", lambda *told: lost.append(told))
    declaring = asyncio.ensure_future(proxy.on("reading", heard))
    request = await scripted.request("thing-1/on")
    scripted.answer(request, e={"message": "the meter is not ready"})
    with pytest.raises(vrpc.RemoteError, match="the meter is not ready"):
        await declaring
    assert client.get_subscriptions() == []
    # the agent is back and would take it now: nobody asks it again
    await comes_back(client, scripted)
    await asyncio.sleep(0.3)
    assert len(scripted.requests("thing-1/on")) == 1
    # an event under the id finds nobody
    scripted.say(request["a"][1][5:], {"i": request["a"][1], "a": [7]})
    await asyncio.sleep(0.2)
    assert heard.calls == []
    assert client.get_subscriptions() == []
    assert lost == []


async def test_the_same_call_made_again_and_answered_holds_one_subscription(thing):
    proxy, scripted, client = thing
    heard = Heard()
    declaring = asyncio.ensure_future(proxy.on("reading", heard))
    scripted.answer(await scripted.request("thing-1/on"), e={"message": "not ready"})
    with pytest.raises(vrpc.RemoteError):
        await declaring
    declaring = asyncio.ensure_future(proxy.on("reading", heard))
    request = await scripted.request("thing-1/on", count=2)
    scripted.answer(request, r=True)
    assert await declaring is True
    held = client.get_subscriptions()
    assert [(it["id"], it["confirmed"]) for it in held] == [(request["a"][1], True)]
    scripted.say(request["a"][1][5:], {"i": request["a"][1], "a": [8]})
    assert await heard.times(1) == [[8]]


async def test_a_subscription_an_earlier_answer_confirmed_survives_a_declaration_that_fails(
    thing,
):
    # as an agent before vrpc-js 3.22.0 answers add_listener after on: with an
    # error, while what the id holds stays as it is (EV-6)
    proxy, scripted, client = thing
    heard = Heard()
    declaring = asyncio.ensure_future(proxy.on("reading", heard))
    first = await scripted.request("thing-1/on")
    scripted.answer(first, r=True)
    await declaring
    declaring = asyncio.ensure_future(proxy.on("reading", heard))
    second = await scripted.request("thing-1/on", count=2)
    assert second["a"] == first["a"]
    scripted.answer(second, e={"message": "Subscription id already held here"})
    with pytest.raises(vrpc.RemoteError, match="already held here"):
        await declaring
    held = client.get_subscriptions()
    assert [(it["id"], it["confirmed"]) for it in held] == [(first["a"][1], True)]
    scripted.say(first["a"][1][5:], {"i": first["a"][1], "a": [9]})
    assert await heard.times(1) == [[9]]
    # and it is the client's still when its agent was away
    await comes_back(client, scripted)
    again = await scripted.request("thing-1/on", count=3)
    assert again["a"] == first["a"]
    scripted.answer(again, r=True)
    await eventually(
        lambda: client.get_subscriptions()[0]["confirmed"], "it to be held"
    )
    assert len(client.get_subscriptions()) == 1


# --- one that got no answer ---


async def test_a_declaration_without_an_answer_stays_and_is_declared_again(thing):
    # CL-6: the agent may hold it
    proxy, scripted, client = thing
    heard = Heard()
    with pytest.raises(TimeoutError, match=r"timed out \(> 1 s\)$"):
        await proxy.on("drift", heard)
    request = await scripted.request("thing-1/on")
    held = client.get_subscriptions(heard)
    assert [(it["id"], it["confirmed"]) for it in held] == [(request["a"][1], False)]
    # the agent holds it, as the client supposed
    scripted.say(request["a"][1][5:], {"i": request["a"][1], "a": [1]})
    assert await heard.times(1) == [[1]]
    await comes_back(client, scripted)
    again = await scripted.request("thing-1/on", count=2)
    assert again["a"] == request["a"]
    scripted.answer(again, r=True)
    await eventually(
        lambda: client.get_subscriptions(heard)[0]["confirmed"], "it to be held"
    )
    assert len(client.get_subscriptions(heard)) == 1


# --- one that never left the client ---


def offer(scripted, class_name, functions):
    """The agent announces a further class, for who is connected"""
    info = {
        "className": class_name,
        "instances": [],
        "memberFunctions": [],
        "staticFunctions": list(functions),
        "v": scripted.v,
    }
    scripted.say(f"{scripted.topic}/{class_name}/__classInfoConcise__", info)


async def test_a_declaration_whose_class_was_not_offered_in_time_leaves_no_subscription(
    start_client, start_scripted
):
    scripted = start_scripted()
    client = await start_client(knows=scripted, agent=scripted.name, timeout=1)
    heard = Heard()
    with pytest.raises(TimeoutError, match='offers no class "Tide"'):
        await client.call_static("Tide", "on_turn", [heard])
    assert client.get_subscriptions(heard) == []
    # the class is offered now, and the agent comes back: nobody declares
    # what its caller was told had failed
    offer(scripted, "Tide", ["on_turn"])
    await eventually(lambda: "Tide" in client.get_available_classes(), "the class")
    await comes_back(client, scripted)
    await asyncio.sleep(0.3)
    assert scripted.requests("__static__/on_turn") == []
    assert scripted._connection.on(f"{scripted.topic}/Tide/__static__/on_turn") == []
    assert client.get_subscriptions(heard) == []


async def test_a_declaration_that_waited_in_vain_for_its_inbox_leaves_no_subscription(
    start_client, start_fake_broker
):
    # connected, and not yet to be answered: the broker takes its time with
    # the subscriptions of the client
    broker = start_fake_broker()
    client = await start_client(broker=broker, agent="edge", timeout=1)
    client.on("error", lambda error: None)
    info = {"status": "online", "hostname": "elsewhere", "version": "", "v": 4}
    broker.deliver("test/edge/__agentInfo__", info)
    functions = {"memberFunctions": ["on"], "staticFunctions": ["__createShared__"]}
    broker.deliver(
        "test/edge/Thing/__classInfoConcise__",
        {"className": "Thing", "instances": ["thing-1"], **functions},
    )
    await eventually(
        lambda: "Thing" in client.get_available_classes("edge"), "the class"
    )
    proxy = await client.get_instance("thing-1")
    broker.is_patient = True
    broker.drop()
    await eventually(lambda: len(broker.connections) == 2, "it to connect again", 8)
    await eventually(lambda: client._is_connected, "the broker to take it")
    heard = Heard()
    with pytest.raises(
        TimeoutError, match=r'"thing-1::on\(\)" on agent "edge" timed out'
    ):
        await proxy.on("drift", heard)
    assert client.get_subscriptions(heard) == []
    assert broker.on("test/edge/Thing/thing-1/on") == []


async def test_a_subscription_another_call_on_its_way_declares_as_well_is_kept(
    start_client, start_scripted
):
    scripted = start_scripted()
    client = await start_client(knows=scripted, agent=scripted.name, timeout=1)
    heard = Heard()

    def call():
        return asyncio.ensure_future(client.call_static("Ebb", "on_turn", [heard]))

    # the first call gives up before the class is offered; the second, made
    # later with the same handler, sees it come
    first = call()
    await asyncio.sleep(0.7)
    second = call()
    with pytest.raises(TimeoutError, match='offers no class "Ebb"'):
        await first
    assert len(client.get_subscriptions(heard)) == 1
    await asyncio.sleep(0.1)
    offer(scripted, "Ebb", ["on_turn"])
    topic = f"{scripted.topic}/Ebb/__static__/on_turn"
    await eventually(lambda: scripted._connection.on(topic), "the request")
    request = scripted._connection.on(topic)[0]["json"]
    scripted.answer(request, r=True)
    assert await second is True
    held = client.get_subscriptions(heard)
    assert [(it["id"], it["confirmed"]) for it in held] == [(request["a"][0], True)]
    scripted.say(request["a"][0][5:], {"i": request["a"][0], "a": [4]})
    assert await heard.times(1) == [[4]]


# --- add_listener is on ---


@pytest.mark.parametrize(
    "first, second", [("on", "add_listener"), ("add_listener", "on")]
)
async def test_on_and_add_listener_with_one_handler_are_one_subscription(
    client, first, second
):
    # section 12.2: the client gives both one id, and the agent keeps one
    # registration for them (EV-5)
    emitter = await client.create("Emitter")
    name = emitter.vrpc_instance_id
    heard = Heard()
    assert await getattr(emitter, first)("changed", heard) is True
    assert await getattr(emitter, second)("changed", heard) is True
    assert len(client.get_subscriptions(heard)) == 1
    # one registration with one subscription, and one listener
    held = await client.get_registrations("Emitter", name)
    assert [len(it["subscriptions"]) for it in held] == [1]
    assert await emitter.count("changed") == 1
    await emitter.trigger("changed", 1)
    await asyncio.sleep(0.2)
    assert heard.calls == [[1]]
    assert await emitter.remove_listener("changed", heard) is True
    assert await emitter.count("changed") == 0
    assert client.get_subscriptions(heard) == []
    await emitter.trigger("changed", 2)
    await asyncio.sleep(0.2)
    assert heard.calls == [[1]]
