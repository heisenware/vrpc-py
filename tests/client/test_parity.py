"""
Where a client does as the one of vrpc-js does: what a proxy is, which of
its arguments are handlers, what takes them back, what it waits for and what
it says (protocol, sections 8, 9, 11, 12 and 13)
"""

import asyncio
import re

import pytest
from pyee import EventEmitter

import vrpc
from tests.harness import Broker, Heard, eventually, free_port, in_thread, unique
from vrpc import VrpcAdapter, VrpcAgent, VrpcClient
from vrpc.client import _base36


@pytest.fixture
async def signal(client):
    return await client.create("Signal")


def announce(broker, functions=("work",), instances=("thing-1",)):
    """Has a fake broker tell of an agent somebody that offers a class Thing"""
    info = {"status": "online", "hostname": "elsewhere", "version": "", "v": 4}
    broker.deliver("test/somebody/__agentInfo__", info, retain=True)
    offered = {
        "className": "Thing",
        "instances": list(instances),
        "memberFunctions": list(functions),
        "staticFunctions": ["count"],
        "v": 4,
    }
    broker.deliver("test/somebody/Thing/__classInfoConcise__", offered, retain=True)


# --- proxies ---


async def test_a_proxy_tells_what_it_is_of(client, agent):
    calc = await client.create("Calc", instance=unique("calc"))
    other = await client.get_instance(calc.vrpc_instance_id)
    assert calc.vrpc_client_id == client.get_client_id()
    assert calc.vrpc_connection_id == client.get_connection_id()
    assert re.fullmatch(rf"{client._instance}-\d+", calc.vrpc_proxy_id)
    assert other.vrpc_proxy_id != calc.vrpc_proxy_id
    assert other.vrpc_instance_id == calc.vrpc_instance_id


async def test_a_proxy_has_the_functions_its_class_lists(client, agent):
    # as vrpc-js does: what is not listed is not called
    calc = await client.create("Calc")
    assert await calc.add(2) == 2
    with pytest.raises(AttributeError) as failure:
        calc.ad
    assert str(failure.value) == (
        f'Class "Calc" of agent "{agent.name}" lists no member function "ad"'
    )
    assert not hasattr(calc, "version")


async def test_a_proxy_has_each_overload_once(start_client, start_scripted):
    scripted = start_scripted(
        functions=("read-number", "read-string", "stop"), instances=["thing-1"]
    )
    client = await start_client(knows=scripted)
    thing = await client.get_instance("thing-1")
    assert sorted(thing._functions) == ["read", "stop"]


async def test_vrpc_on_takes_a_function_the_class_lists(signal):
    with pytest.raises(ValueError, match="Bad magic"):
        await signal.vrpc_on("doesNotExist", Heard())


async def test_a_proxy_waits_for_the_connection_to_come_back(
    start_client, start_fake_broker
):
    # as vrpc-js does: a request sent before the inbox stands is never answered
    broker = start_fake_broker()
    client = await start_client(broker, timeout=5)
    announce(broker)
    await eventually(lambda: "Thing" in client.get_available_classes("somebody"), "it")
    thing = await client.get_instance("thing-1", agent="somebody")
    offline = asyncio.Event()
    client.on("offline", offline.set)
    broker.drop()
    await asyncio.wait_for(offline.wait(), 5)
    working = asyncio.ensure_future(thing.work(1))
    await asyncio.sleep(0.3)
    assert broker.on("test/somebody/Thing/thing-1/work") == []
    await eventually(
        lambda: broker.on("test/somebody/Thing/thing-1/work"), "the request", 5
    )
    # after the client subscribed its own topics again
    request = broker.on("test/somebody/Thing/thing-1/work")[0]
    inbox = [
        p for p in broker.all("subscribe") if client.get_connection_id() in p["topics"]
    ]
    assert len(inbox) == 2 and inbox[1]["at"] < request["at"]
    working.cancel()


async def test_a_proxy_of_a_client_that_ended_fails_at_once(start_client, agent):
    client = await start_client(knows=agent, agent=agent.name)
    calc = await client.create("Calc")
    await client.end()
    with pytest.raises(ConnectionError, match="Client is not connected"):
        await calc.add(1)


# --- which arguments are handlers ---


async def test_a_function_given_to_on_without_an_event_is_called_once(client, agent):
    # as vrpc-js does: on(<event>, <listener>) is what subscribes
    caller = await client.create("Caller")
    heard = Heard()
    await caller.call(heard, 1)
    assert await heard.times(1) == [[1]]
    assert client.get_subscriptions() == []


async def test_a_callback_is_named_after_the_proxy_it_was_given_to(
    start_client, start_scripted
):
    scripted = start_scripted(instances=["thing-1"])
    client = await start_client(knows=scripted)
    thing = await client.get_instance("thing-1")
    working = asyncio.ensure_future(thing.work("a", Heard()))
    request = await scripted.request("thing-1/work")
    assert re.fullmatch(
        rf"__f__{re.escape(thing.vrpc_proxy_id)}-work-1-\d+", request["a"][1]
    )
    scripted.answer(request, r=True)
    await working
    calling = asyncio.ensure_future(
        client.call_static("Thing", "work", [Heard()], agent=scripted.name)
    )
    request = await scripted.request("__static__/work")
    assert re.fullmatch(rf"__f__{scripted.name}-Thing-work-0-\d+", request["a"][0])
    scripted.answer(request, r=True)
    await calling


async def test_requests_and_subscriptions_are_counted_from_zero(
    start_client, start_scripted
):
    scripted = start_scripted(functions=("on_value",), instances=["thing-1"])
    client = await start_client(knows=scripted)
    thing = await client.get_instance("thing-1")
    subscribing = asyncio.ensure_future(thing.on_value(Heard()))
    request = await scripted.request("thing-1/on_value")
    assert request["i"] == f"{client._instance}-0"
    assert request["a"] == [f"__e__{client.get_connection_id()}/s0"]
    scripted.answer(request, r=True)
    await subscribing
    assert [_base36(n) for n in (0, 9, 10, 35, 36, 1295, 1296)] == [
        "0",
        "9",
        "a",
        "z",
        "10",
        "zz",
        "100",
    ]


async def test_add_listener_subscribes_as_on_does(client):
    emitter = await client.create("Emitter")
    heard = Heard()
    await emitter.add_listener("changed", heard)
    held = client.get_subscriptions()
    assert [(it["functionName"], it["event"]) for it in held] == [
        ("add_listener", "changed")
    ]
    await emitter.trigger("changed", 1)
    assert await heard.times(1) == [[1]]
    # the same handler through on is the same subscription, to the client
    # and to the agent (section 12.2)
    assert await emitter.on("changed", heard) is True
    assert len(client.get_subscriptions()) == 1
    assert await emitter.count("changed") == 1
    assert await emitter.remove_listener("changed", heard) is True
    assert await emitter.count("changed") == 0


async def test_a_function_that_is_to_be_awaited_is_run(signal):
    heard = []

    async def listener(value):
        await asyncio.sleep(0.01)
        heard.append(value)

    await signal.on("changed", listener)
    await signal.trigger("changed", 7)
    await eventually(lambda: heard == [7], "it to run")


async def test_events_are_emitted_where_a_contract_says(client, signal):
    # {emitter, event} in place of a function
    emitter, heard = EventEmitter(), Heard()
    emitter.on("it", heard)
    contract = {"emitter": emitter, "event": "it"}
    await signal.on("changed", contract)
    await signal.trigger("changed", 1, "two")
    assert await heard.times(1) == [[1, "two"]]
    # the same contract is the same subscription
    await signal.on("changed", {"emitter": emitter, "event": "it"})
    assert len(client.get_subscriptions()) == 1
    assert client.get_subscriptions(callback=contract) == client.get_subscriptions()
    assert (
        client.get_subscriptions(callback={"emitter": emitter, "event": "other"}) == []
    )
    client.set_subscriber_label(contract, "the panel")
    assert await client.unsubscribe(contract) is True
    assert client.get_subscriptions() == []
    assert await signal.count("changed") == 0


async def test_a_contract_is_taken_back_with_a_remover(client, signal):
    emitter = EventEmitter()
    contract = {"emitter": emitter, "event": "it"}
    await signal.on("changed", contract)
    assert await signal.off("changed", contract) is True
    assert client.get_subscriptions() == []
    # one that subscribed nothing takes nothing back, and no agent is asked
    assert await signal.off("changed", {"emitter": emitter, "event": "never"}) is True


# --- what takes handlers back ---


async def test_what_undoes_a_monitor_takes_its_handler_back(
    start_client, start_scripted
):
    functions = ("monitor_level", "unmonitor_level", "remove_item")
    scripted = start_scripted(functions=functions, instances=["thing-1"])
    client = await start_client(knows=scripted)
    thing = await client.get_instance("thing-1")
    heard = Heard()
    subscribing = asyncio.ensure_future(thing.monitor_level(heard))
    declared = await scripted.request("thing-1/monitor_level")
    scripted.answer(declared, r=True)
    await subscribing
    withdrawing = asyncio.ensure_future(thing.unmonitor_level(heard))
    told = await scripted.request("__static__/__unsubscribe__")
    assert told["a"] == declared["a"]
    scripted.answer(told, r=True)
    assert await withdrawing is True
    assert scripted.requests("thing-1/unmonitor_level") == []
    assert client.get_subscriptions() == []


async def test_a_function_given_to_what_removes_other_things_is_a_callback(
    start_client, start_scripted
):
    # remove_item(id, done): it subscribed nothing
    scripted = start_scripted(functions=("remove_item",), instances=["thing-1"])
    client = await start_client(knows=scripted)
    thing = await client.get_instance("thing-1")
    done = Heard()
    removing = asyncio.ensure_future(thing.remove_item("a", done))
    request = await scripted.request("thing-1/remove_item")
    assert request["a"][0] == "a" and request["a"][1].startswith("__f__")
    scripted.answer(request, r=True)
    scripted.say(request["s"], {"i": request["a"][1], "a": ["gone"]})
    assert await removing is True
    assert await done.times(1) == [["gone"]]


async def test_taking_all_listeners_back_needs_an_event(client):
    emitter = await client.create("Emitter")
    heard, other = Heard(), Heard()
    await emitter.on("changed", heard)
    await emitter.on("moved", other)
    with pytest.raises(
        ValueError, match="VRPC does not support removing all listeners"
    ):
        await emitter.remove_all_listeners()
    assert await emitter.remove_all_listeners("changed") is True
    assert [it["event"] for it in client.get_subscriptions()] == ["moved"]
    assert await emitter.count("changed") == 0
    assert await emitter.count("moved") == 1


async def test_a_remover_of_a_class_itself_that_was_dealt_with_here_returns_nothing(
    start_client, start_scripted
):
    scripted = start_scripted(statics=("on_value", "off_value"))
    client = await start_client(knows=scripted)
    await eventually(lambda: client.get_available_classes(scripted.name), "the class")
    heard = Heard()
    subscribing = asyncio.ensure_future(
        client.call_static("Thing", "on_value", [heard], agent=scripted.name)
    )
    declared = await scripted.request("__static__/on_value")
    scripted.answer(declared, r=True)
    await subscribing
    withdrawing = asyncio.ensure_future(
        client.call_static("Thing", "off_value", [heard], agent=scripted.name)
    )
    told = await scripted.request("__static__/__unsubscribe__")
    scripted.answer(told, r=True)
    assert await withdrawing is None
    assert scripted.requests("__static__/off_value") == []


# --- unsubscribe ---


async def test_subscriptions_are_withdrawn_by_ids_with_or_without_their_prefix(
    client, signal
):
    first, second, third = Heard(), Heard(), Heard()
    for heard in (first, second, third):
        await signal.on("changed", heard)
    ids = [it["id"] for it in client.get_subscriptions()]
    assert await client.unsubscribe([ids[0], ids[1][5:]]) is True
    assert [it["id"] for it in client.get_subscriptions()] == [ids[2]]
    assert await client.unsubscribe("__e__nobody/knows/this") is False
    assert await client.unsubscribe([]) is False
    assert await signal.count("changed") == 1


async def test_what_is_no_subscription_cannot_be_withdrawn(client):
    for target in (5, None, {"emitter": 1}):
        with pytest.raises(TypeError) as failure:
            await client.unsubscribe(target)
        assert str(failure.value) == (
            "unsubscribe expects a subscription id, a callback or an"
            " {emitter, event} contract"
        )


async def test_a_subscription_is_withdrawn_at_an_instance_only_where_it_is_held(
    client, signal
):
    heard = Heard()
    await signal.on("changed", heard)
    assert await client.unsubscribe(heard, instance="another") is False
    assert len(client.get_subscriptions()) == 1
    assert await client.unsubscribe(heard, instance=signal.vrpc_instance_id) is True
    assert client.get_subscriptions() == []


async def test_a_subscription_of_selected_instances_tells_which(
    start_client, start_agent
):
    agent = start_agent()
    client = await start_client(knows=agent, agent=agent.name)
    for name in ("line-1", "line-2", "press-1"):
        await client.create("Signal", instance=name)
    await eventually(
        lambda: len(client.get_available_instances("Signal")) == 3, "them to be listed"
    )
    heard = Heard()
    await client.call_all("Signal", "on_value", [heard], instances="line-*")
    assert client.get_subscriptions()[0]["instances"] == "line-*"
    assert client.get_subscriptions()[0]["callAll"] is True
    everywhere = Heard()
    await client.call_all("Signal", "on_value", [everywhere])
    assert "instances" not in client.get_subscriptions()[1]


# --- calling several instances ---


async def test_a_selection_of_everything_is_no_selection(start_client, start_scripted):
    # as vrpc-js does: `*`, or a list with it
    scripted = start_scripted(instances=["a"])
    client = await start_client(knows=scripted)
    for selection in ("*", ["line-*", "*"]):
        calling = asyncio.ensure_future(
            client.call_all(
                "Thing", "work", [1], agent=scripted.name, instances=selection
            )
        )
        count = len(scripted.requests("__static__/__callAll__")) + 1
        request = await scripted.request("__static__/__callAll__", count)
        # the function that is meant, also where the payload names it
        assert (request["f"], request["a"]) == ("work", ["work", 1])
        scripted.answer(request, r=[{"id": "a", "val": 1}])
        assert await calling == [{"id": "a", "val": 1}]
    assert scripted.requests("__static__/__callMatching__") == []


async def test_a_selection_names_the_function_that_is_meant(
    start_client, start_scripted
):
    scripted = start_scripted(
        instances=["a"], statics=("work", "__callAll__", "__callMatching__")
    )
    client = await start_client(knows=scripted)
    await eventually(lambda: client.get_available_classes(scripted.name), "the class")
    calling = asyncio.ensure_future(
        client.call_all("Thing", "work", [1], agent=scripted.name, instances="a*")
    )
    request = await scripted.request("__static__/__callMatching__")
    assert (request["c"], request["f"], request["a"]) == (
        "Thing",
        "work",
        ["a*", "work", 1],
    )
    scripted.answer(request, r=[{"id": "a"}])
    # as the agent sent it
    assert await calling == [{"id": "a"}]


async def test_every_agent_of_a_list_is_asked(start_client, start_scripted):
    # one that cannot answer fails for itself, the others stand
    scripted = start_scripted(instances=["a"])
    client = await start_client(knows=scripted, timeout=1)
    calling = asyncio.ensure_future(
        client.call_all("Thing", "work", agent=[scripted.name, "nobody"])
    )
    request = await scripted.request("__static__/__callAll__")
    scripted.answer(request, r=[{"id": "a", "val": 1}])
    results = await calling
    assert results[0] == {"agent": scripted.name, "id": "a", "val": 1}
    assert results[1]["agent"] == "nobody"
    assert 'no agent "nobody" is known' in results[1]["err"]["message"]
    assert "id" not in results[1]


async def test_one_call_per_instance_always_tells_a_value(start_client, start_scripted):
    scripted = start_scripted(v=3, instances=["line-1"])
    client = await start_client(knows=scripted)
    await eventually(
        lambda: client.get_available_instances("Thing", scripted.name), "the instance"
    )
    calling = asyncio.ensure_future(
        client.call_all("Thing", "work", agent=scripted.name, instances="line-*")
    )
    request = await scripted.request("line-1/work")
    scripted.answer(request)
    assert await calling == [{"id": "line-1", "val": None}]
    # a function among the arguments is refused, whatever it is for
    with pytest.raises(RuntimeError, match="does not select instances for callbacks"):
        await client.call_all(
            "Thing", "work", [Heard()], agent=scripted.name, instances="line-*"
        )


# --- what is checked before anything is sent ---


async def test_arguments_are_a_list_and_a_name_is_a_text(client):
    for call in (
        lambda: client.create("Calc", args="12"),
        lambda: client.call_static("Calc", "version", args=5),
        lambda: client.call_all("Calc", "value", args={"a": 1}),
    ):
        with pytest.raises(TypeError, match='^"args" lists the arguments in a list, '):
            await call()
    for name in (None, "", 5):
        with pytest.raises(TypeError) as failure:
            await client.get_instance(name)
        assert str(failure.value).startswith(
            "The instance's name comes first and is a string, get_instance("
        )
        with pytest.raises(TypeError, match="The instance's name comes first"):
            await client.delete(name)


async def test_a_number_json_does_not_know_is_sent_as_null(
    start_client, start_scripted
):
    scripted = start_scripted()
    client = await start_client(knows=scripted)
    calling = asyncio.ensure_future(
        client.call_static(
            "Thing", "work", [float("nan"), [float("inf")]], agent=scripted.name
        )
    )
    request = await scripted.request()
    assert request["a"] == [None, [None]]
    scripted.answer(request, r=True)
    await calling


async def test_a_client_that_only_observes_unregisters_nobody(start_client, agent):
    client = await start_client(knows=agent, observes=True)
    with pytest.raises(PermissionError) as failure:
        await client.unregister_agent(agent.name)
    assert str(failure.value) == (
        f'Unregistering agent "{agent.name}" removes what the broker retains:'
        " this client only observes"
    )


async def test_a_client_that_only_observes_listens_to_an_event_emitter(
    start_client, agent, connection
):
    # its functions are declared free of side effects (section 16.3)
    name = await in_thread(connection.create, agent, "Emitter")
    client = await start_client(knows=agent, agent=agent.name, observes=True)
    await eventually(lambda: name in client.get_available_instances("Emitter"), "it")
    emitter = await client.get_instance(name)
    heard = Heard()
    await emitter.on("changed", heard)
    await in_thread(connection.call, agent, f"Emitter/{name}/trigger", ["changed", 3])
    assert await heard.times(1) == [[3]]
    assert await emitter.remove_listener("changed", heard) is True
    with pytest.raises(PermissionError, match="this client only observes"):
        await emitter.trigger("changed", 4)


# --- ending and coming back ---


async def test_a_client_that_ended_has_no_subscriptions_and_no_listeners(
    client, signal
):
    heard, told = Heard(), []
    await signal.on("changed", heard)
    client.on("agent", told.append)
    client.on("end", lambda: told.append("end"))
    await client.end()
    assert told[-1] == "end"
    assert client.get_subscriptions() == []
    assert client.listeners("agent") == [] and client.listeners("end") == []
    # connected again it is as new
    await client.connect()
    assert client.get_subscriptions() == []
    await client.end()


async def test_a_client_comes_back_with_another_token_without_a_word(
    start_client, start_fake_broker
):
    # as vrpc-js does: the agents do not learn of it, what it holds stays
    broker = start_fake_broker()
    client = await start_client(broker, token="first")
    presence = f"{client.get_connection_id()}/__clientInfo__"
    await client.reconnect_with_token("second", agent="somebody")
    assert client.default_agent == "somebody"
    assert broker.on(presence) == []
    await client.end()
    await eventually(lambda: broker.on(presence), "its goodbye")
    assert broker.on(presence)[0]["json"]["status"] == "offline"


async def test_what_a_client_logs_in_with_can_be_taken_away(
    start_client, start_fake_broker
):
    broker = start_fake_broker()
    client = await start_client(broker, username="anna", password="old")
    client.update_credentials(username=None, password=None)
    client.update_credentials()
    broker.drop()
    await eventually(lambda: len(broker.all("connect")) == 2, "it to come back", 8)
    logins = [(c["username"], c["password"]) for c in broker.all("connect")]
    assert logins == [("anna", "old"), (None, None)]


async def test_every_failure_to_reach_the_broker_is_told():
    client = VrpcClient(
        domain="test", broker=f"mqtt://127.0.0.1:{free_port()}", timeout=2.5
    )
    errors = []
    client.on("error", errors.append)
    with pytest.raises(TimeoutError) as failure:
        await client.connect()
    assert len(errors) >= 2
    assert failure.value.__cause__ is errors[-1]


async def test_connect_is_told_when_the_broker_took_the_client(start_fake_broker):
    # as vrpc-js does: before the subscriptions, which connect() waits for
    broker = start_fake_broker(is_patient=True)
    client = VrpcClient(domain="test", broker=broker.url, timeout=5)
    connected = asyncio.Event()
    client.on("connect", connected.set)
    connecting = asyncio.ensure_future(client.connect())
    await asyncio.wait_for(connected.wait(), 3)
    assert not connecting.done()
    # one after the other, the client's own topics last
    for count in (1, 2, 3):
        await eventually(
            lambda: len(broker.all("subscribe")) == count, "a subscription"
        )
        assert not connecting.done()
        broker.grant()
    await asyncio.wait_for(connecting, 3)
    topics = [packet["topics"] for packet in broker.all("subscribe")]
    assert topics == [
        ["test/+/__agentInfo__"],
        ["test/+/+/__classInfoConcise__"],
        [client.get_connection_id(), f"{client.get_connection_id()}/+"],
    ]
    await client.end()


# --- brokers that are reached with TLS, or through websockets ---


class Hello:
    @staticmethod
    def greet(name):
        return f"Hello {name}"


@pytest.fixture(scope="module")
def secured():
    """A broker with a certificate it signed itself, and a websocket listener"""
    broker = Broker.start_new(tls=True, ws=True)
    yield broker
    broker.end()


@pytest.fixture
async def hello(secured, clean_adapter):
    """An agent at the secured broker that offers Hello, and its name"""
    VrpcAdapter.register(Hello)
    agent = VrpcAgent(broker=secured.url, domain="test", agent=unique("hello"))
    connected = asyncio.Event()
    agent.on("connect", connected.set)
    serving = asyncio.ensure_future(agent.serve())
    await asyncio.wait_for(connected.wait(), 5)
    yield agent.agent
    await agent.end()
    await asyncio.wait_for(serving, 5)


async def greeted(client, name):
    try:
        await client.connect()
        return await client.call_static("Hello", "greet", ["you"], agent=name)
    finally:
        await client.end()


async def test_a_client_reaches_its_broker_with_tls_and_checks_nobody_unless_told(
    secured, hello
):
    client = VrpcClient(domain="test", broker=secured.tls_url)
    assert await greeted(client, hello) == "Hello you"


async def test_a_client_that_verifies_its_broker_trusts_what_it_was_given(
    secured, hello
):
    strict = VrpcClient(
        domain="test", broker=secured.tls_url, verify_broker=True, timeout=2
    )
    with pytest.raises(TimeoutError) as failure:
        await strict.connect()
    assert "CERTIFICATE_VERIFY_FAILED" in str(failure.value.__cause__)
    trusting = VrpcClient(
        domain="test", broker=secured.tls_url, ca_file=secured.certificate
    )
    assert await greeted(trusting, hello) == "Hello you"
    # a certificate is good for the name it is made out for
    elsewhere = VrpcClient(
        domain="test",
        broker=secured.tls_url_by_address,
        ca_file=secured.certificate,
        timeout=2,
    )
    with pytest.raises(TimeoutError):
        await elsewhere.connect()


async def test_a_client_reaches_its_broker_through_websockets(secured, hello):
    client = VrpcClient(domain="test", broker=secured.ws_url)
    assert await greeted(client, hello) == "Hello you"


def test_remote_errors_are_part_of_the_package():
    assert issubclass(vrpc.RemoteError, RuntimeError)
    assert set(vrpc.__all__) >= {
        "VrpcAdapter",
        "VrpcAgent",
        "VrpcClient",
        "RemoteError",
    }
