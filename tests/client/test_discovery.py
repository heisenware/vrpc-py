"""What a client learns from what agents announce (protocol, CL-3)"""

import platform

import pytest

from tests.harness import PROTOCOL, eventually, in_thread, unique


async def test_a_client_hears_of_the_agents_of_its_domain(start_client, agent):
    client = await start_client(knows=agent)
    assert agent.name in client.get_available_agents()


async def test_the_agent_event_carries_the_agent_info(start_client, start_agent):
    client = await start_client()
    heard = []
    client.on("agent", heard.append)
    agent = start_agent("-v", "1.2")
    await eventually(lambda: [info for info in heard if info["agent"] == agent.name], "it")
    assert [info for info in heard if info["agent"] == agent.name][0] == {
        "domain": "test",
        "agent": agent.name,
        "status": "online",
        "hostname": platform.node(),
        "version": "1.2",
        "v": PROTOCOL,
    }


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


async def test_the_class_event_carries_the_class_info(start_client, agent):
    client = await start_client()
    heard = []
    client.on("class", heard.append)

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
        lambda: "Documented"
        in client.get_system_information()[agent.name]["classes"],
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
        lambda: name
        in client.get_system_information()[agent.name]["classes"]
        .get("Calc", {})
        .get("instances", []),
        "the client to know the instance",
    )
    await in_thread(connection.call, agent, "Calc/__delete__", [name])
    await eventually(lambda: gone, "it to be told")
    assert gone == [([name], {"domain": "test", "agent": agent.name, "className": "Calc"})]


async def test_an_isolated_instance_is_not_told(start_client, agent, connection):
    client = await start_client(knows=agent)
    told = []
    client.on("instanceNew", lambda names, where: told.extend(names))
    hidden = await in_thread(connection.create, agent, "Calc", is_isolated=True)
    shown = await in_thread(connection.create, agent, "Calc")
    await eventually(lambda: shown in told, "the shared one to be told")
    assert hidden not in told


async def test_an_agent_that_unregistered_is_forgotten(start_client, start_agent, connection):
    # AG-5: it cleared what the broker retained of it
    agent = start_agent()
    client = await start_client(knows=agent)
    await in_thread(connection.call, agent, "Program/end", [True])
    await eventually(
        lambda: agent.name not in client.get_available_agents(must_be_online=False),
        "it to be forgotten",
        3,
    )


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
