"""What a client learns from what agents announce (protocol, CL-3)"""

import asyncio
import platform

import pytest

from tests.harness import PROTOCOL, eventually, in_thread, unique
from vrpc import VrpcClient


async def test_a_client_hears_of_the_agents_of_its_domain(start_client, agent):
    client = await start_client(knows=agent)
    assert agent.name in client.get_available_agents()


async def test_the_agent_event_carries_the_agent_info(start_client, start_agent):
    client = await start_client()
    heard = []
    client.on("agent", heard.append)
    agent = start_agent("-v", "1.2")
    await eventually(
        lambda: [info for info in heard if info["agent"] == agent.name], "it"
    )
    assert [info for info in heard if info["agent"] == agent.name][0] == {
        "domain": "test",
        "agent": agent.name,
        "status": "online",
        "hostname": platform.node(),
        "version": "1.2",
    }
    # the protocol it speaks is among what the client knows of it
    assert client.get_system_information()[agent.name]["v"] == PROTOCOL


async def test_an_agent_that_went_offline_is_no_longer_available(
    start_client, start_agent
):
    agent = start_agent()
    client = await start_client(knows=agent)
    agent.kill()
    await eventually(
        lambda: agent.name not in client.get_available_agents(), "it to go", 5
    )
    assert agent.name in client.get_available_agents(must_be_online=False)


async def test_a_client_does_not_hear_of_other_domains(start_client, start_agent):
    agent = start_agent(domain="elsewhere")
    client = await start_client(knows=start_agent())
    assert agent.name not in client.get_available_agents()


async def test_a_client_of_one_agent_hears_of_that_agent_alone(
    start_client, start_agent, agent
):
    mine = start_agent()
    client = await start_client(knows=mine, agent=mine.name)
    assert client.get_available_agents() == [mine.name]


async def test_the_class_event_carries_the_class_info(broker, agent):
    # what the broker retains has arrived when connect() returns
    client = VrpcClient(domain="test", broker=broker.url)
    heard = []
    client.on("class", heard.append)
    await client.connect()

    def of_calc():
        return [
            info
            for info in heard
            if info["agent"] == agent.name and info["className"] == "Calc"
        ]

    await eventually(of_calc, "the class info")
    info = of_calc()[0]
    assert info["domain"] == "test"
    assert "add" in info["memberFunctions"]
    assert "version" in info["staticFunctions"]
    assert isinstance(info["instances"], list)
    assert info["meta"] == {}
    assert sorted(info) == [
        "agent",
        "className",
        "domain",
        "instances",
        "memberFunctions",
        "meta",
        "staticFunctions",
    ]
    await client.end()


async def test_what_the_broker_retains_is_known_once_a_client_is_connected(
    broker, agent
):
    # as with vrpc-js and Mosquitto: no waiting for the agents that are there
    client = VrpcClient(domain="test", broker=broker.url)
    await client.connect()
    assert agent.name in client.get_available_agents()
    assert "Calc" in client.get_available_classes(agent.name)
    assert await client.call_static("Calc", "version", agent=agent.name) == "1.0"
    await client.end()


async def test_the_system_information_tells_what_every_agent_offers(
    start_client, agent
):
    client = await start_client(knows=agent)
    await eventually(
        lambda: "Calc" in client.get_system_information()[agent.name]["classes"],
        "the class info",
    )
    information = client.get_system_information()[agent.name]
    assert information["status"] == "online"
    assert information["hostname"] == platform.node()
    assert "add" in information["classes"]["Calc"]["memberFunctions"]
    assert "meta" not in information["classes"]["Calc"]


async def test_a_client_that_needs_meta_data_gets_it(start_client, agent):
    client = await start_client(knows=agent, requires_schema=True)
    await eventually(
        lambda: "Documented" in client.get_system_information()[agent.name]["classes"],
        "the class info",
    )
    meta = client.get_system_information()[agent.name]["classes"]["Documented"]["meta"]
    assert meta["resize"]["description"] == "Changes the size"


async def test_a_new_instance_is_told(start_client, agent, connection):
    client = await start_client(knows=agent)
    told = []
    client.on("instanceNew", lambda names, where: told.append((names, where)))
    name = await in_thread(connection.create, agent, "Calc")
    await eventually(lambda: [t for t in told if name in t[0]], "it to be told")
    names, where = [t for t in told if name in t[0]][0]
    assert names == [name]
    assert where == {"domain": "test", "agent": agent.name, "className": "Calc"}


async def test_a_deleted_instance_is_told(start_client, agent, connection):
    name = await in_thread(connection.create, agent, "Calc")
    client = await start_client(knows=agent)
    gone = []
    client.on("instanceGone", lambda names, where: gone.append((names, where)))
    await eventually(
        lambda: (
            name
            in client.get_system_information()[agent.name]["classes"]
            .get("Calc", {})
            .get("instances", [])
        ),
        "the client to know the instance",
    )
    await in_thread(connection.call, agent, "Calc/__delete__", [name])
    await eventually(lambda: gone, "it to be told")
    assert gone == [
        ([name], {"domain": "test", "agent": agent.name, "className": "Calc"})
    ]


async def test_an_isolated_instance_is_not_told(start_client, agent, connection):
    client = await start_client(knows=agent)
    told = []
    client.on("instanceNew", lambda names, where: told.extend(names))
    hidden = await in_thread(connection.create, agent, "Calc", is_isolated=True)
    shown = await in_thread(connection.create, agent, "Calc")
    await eventually(lambda: shown in told, "the shared one to be told")
    assert hidden not in told


async def test_an_agent_that_unregistered_is_forgotten_by_who_heard_of_it(
    start_client, start_agent, connection
):
    # AG-5, CL-13: it cleared what the broker retained of it, which reaches
    # every client that is connected. Who connects later never learns of it:
    # both see the same
    agent = start_agent()
    client = await start_client(knows=agent)
    statuses, gone = [], []
    client.on(
        "agent",
        lambda info: info["agent"] == agent.name and statuses.append(info["status"]),
    )
    client.on("agentGone", gone.append)
    await in_thread(connection.call, agent, "Program/end", [True])
    await eventually(lambda: gone, "the agent to be gone", 5)
    # it said offline before it took its info back
    assert statuses == ["offline"]
    assert gone == [{"domain": "test", "agent": agent.name}]
    assert agent.name not in client.get_system_information()
    assert agent.name not in client.get_available_agents(must_be_online=False)
    later = await start_client()
    assert agent.name not in later.get_available_agents(must_be_online=False)


@pytest.mark.parametrize("payload", ["no json", "5", "[1]", '"text"', "null"], ids=repr)
async def test_an_announcement_that_is_no_json_object_harms_nobody(
    start_client, agent, connection, payload
):
    # TR-5
    client = await start_client(knows=agent, timeout=3)
    client.on("error", lambda error: None)
    stranger = unique("stranger")
    connection.publish(f"test/{stranger}/__agentInfo__", payload)
    connection.publish(f"test/{stranger}/Thing/__classInfoConcise__", payload)
    await in_thread(connection.settle, agent)
    assert await client.call_static("Calc", "version", agent=agent.name) == "1.0"


async def test_what_an_agent_offers_can_be_asked_for(start_client, agent, connection):
    client = await start_client(knows=agent, agent=agent.name)
    name = await in_thread(connection.create, agent, "Calc")
    await eventually(
        lambda: name in client.get_available_instances("Calc"), "the instance"
    )
    assert {"Calc", "Signal", "Sensor"} <= set(client.get_available_classes())
    assert "add" in client.get_available_member_functions("Calc")
    statics = client.get_available_static_functions("Calc")
    assert {"version", "__createShared__", "__callMatching__"} <= set(statics)
    assert client.get_available_instances("DoesNotExist") == []
    assert client.get_available_classes(agent="nobody") == []


async def test_what_an_agent_offers_needs_an_agent_to_be_named(start_client, agent):
    client = await start_client(knows=agent)
    with pytest.raises(ValueError, match="Agent must be specified"):
        client.get_available_classes()
    await eventually(
        lambda: "Calc" in client.get_available_classes(agent=agent.name), "the class"
    )


async def test_an_agent_that_is_offline_offers_nothing_unless_asked_so(
    start_client, start_agent
):
    agent = start_agent()
    client = await start_client(knows=agent, agent=agent.name)
    await eventually(lambda: "Calc" in client.get_available_classes(), "the classes")
    agent.kill()
    await eventually(lambda: not client.get_available_agents(), "it to go", 5)
    assert client.get_available_classes() == []
    assert "Calc" in client.get_available_classes(must_be_online=False)
    assert "add" in client.get_available_member_functions("Calc", must_be_online=False)


async def test_functions_listed_with_their_signatures_are_named_once(
    start_client, start_scripted
):
    # section 16.2: an agent of a language with overloads lists each
    scripted = start_scripted(functions=("read-number", "read-string", "move-", "stop"))
    client = await start_client(knows=scripted)
    await eventually(
        lambda: client.get_available_classes(scripted.name) == ["Thing"], "the class"
    )
    # as vrpc-js does: once per overload the agent lists
    functions = client.get_available_member_functions("Thing", scripted.name)
    assert functions == ["read", "read", "move", "stop"]


async def test_an_agent_that_is_offline_is_unregistered(
    start_client, start_agent, connect
):
    agent = start_agent()
    client = await start_client(knows=agent)
    await eventually(
        lambda: "Slow" in client.get_available_classes(agent.name), "the classes"
    )
    # one that serves is nobody's to clear
    assert await client.unregister_agent(agent.name) is False
    agent.kill()
    await eventually(
        lambda: agent.name not in client.get_available_agents(), "it to go"
    )
    assert await client.unregister_agent(agent.name) is True
    assert agent.name not in client.get_available_agents(must_be_online=False)
    await asyncio.sleep(0.3)
    late = connect()
    await in_thread(late.subscribe, f"{agent.topic}/#")
    await asyncio.sleep(0.3)
    assert late.received == []
    assert await client.unregister_agent(agent.name) is False


async def test_a_client_that_only_observes_calls_what_changes_nothing(
    start_client, agent, connection
):
    # section 16.3, META-2
    name = await in_thread(connection.create, agent, "Gauge", 7)
    client = await start_client(knows=agent, agent=agent.name, observes=True)
    await eventually(lambda: "Slow" in client.get_available_classes(), "the classes")
    gauge = await client.get_instance(name)
    assert await gauge.read() == 7
    assert await client.call_static("Gauge", "unit") == "bar"
    refusal = "is not declared free of side effects: this client only observes"
    with pytest.raises(PermissionError, match=refusal):
        await gauge.reset()
    with pytest.raises(PermissionError, match=refusal):
        await client.create("Gauge")
    with pytest.raises(PermissionError, match=refusal):
        await client.delete(name)
    with pytest.raises(PermissionError, match=refusal):
        await client.call_all("Gauge", "read")
    with pytest.raises(PermissionError, match=refusal):
        await client.call_static("Calc", "version")
    assert await gauge.read() == 7
    assert name in client.get_available_instances("Gauge")
