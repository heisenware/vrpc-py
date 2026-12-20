"""
What a client subscribes: one subscription per target, function, arguments
and function that listens. It lives until it is withdrawn or ended, and is
declared again after a loss (protocol, section 12, a client's duties)
"""

import pytest

import vrpc
from tests.harness import Heard, eventually, in_thread, unique


class Told:
    """What a client told about its subscriptions, by event"""

    def __init__(self, client):
        self.events = []
        for event in ("ended", "lost", "healed", "undelivered"):
            client.on(event, lambda *args, event=event: self.events.append((event, *args)))

    def of(self, event):
        return [told[1:] for told in self.events if told[0] == event]

    async def about(self, event, count=1):
        await eventually(lambda: len(self.of(event)) >= count, f"{event} to be told", 8)
        return self.of(event)


@pytest.fixture
async def sensor(client):
    return await client.create("Sensor", args=[5])


def stats(agent, connection, proxy):
    return in_thread(connection.call, agent, f"Sensor/{proxy.vrpc_instance_id}/stats")


# --- declaring ---


async def test_a_subscription_has_an_id_under_the_connection(client, sensor):
    # EV-1
    await sensor.on_reading(Heard())
    subscription = client.get_subscriptions()[0]
    assert subscription["id"].startswith(f"__e__{client.get_connection_id()}/")
    assert "/" not in subscription["id"][len(f"__e__{client.get_connection_id()}/") :]


async def test_a_subscription_tells_what_it_is(client, agent, sensor):
    heard = Heard()
    await sensor.on_reading(heard)
    assert client.get_subscriptions() == [
        {
            "id": client.get_subscriptions()[0]["id"],
            "agent": agent.name,
            "className": "Sensor",
            "instance": sensor.vrpc_instance_id,
            "functionName": "on_reading",
            # the first argument where that is a text, else the function
            "event": "on_reading",
            "callAll": False,
            "confirmed": True,
            "lost": False,
        }
    ]
    signal = await client.create("Signal")
    await signal.on("changed", Heard())
    assert client.get_subscriptions()[1]["event"] == "changed"
    assert client.get_subscriptions(callback=heard) == client.get_subscriptions()[:1]


async def test_a_new_subscriber_is_greeted_with_what_is_now(client, sensor):
    # EV-10: nobody has to wait for the next reading
    first, late = Heard(), Heard()
    await sensor.on_reading(first)
    await sensor.read(6)
    await sensor.on_reading(late)
    assert await first.times(2) == [[5], [6]]
    assert await late.times(1) == [[6]]


async def test_the_same_call_with_the_same_function_is_one_subscription(client, sensor):
    # EV-2, EV-5
    heard = Heard()
    for _ in range(3):
        await sensor.on_reading(heard)
    assert len(client.get_subscriptions()) == 1
    await sensor.read(6)
    await sensor.stats()
    assert await heard.times(2) == [[5], [6]]


async def test_what_differs_is_another_subscription(client, sensor):
    # EV-2: in function that listens, arguments, function called, or target
    other = await client.create("Sensor")
    one, two = Heard(), Heard()
    await sensor.on_reading(one)
    await sensor.on_reading(two)
    await sensor.on_above(10, one)
    await sensor.on_above(20, one)
    await other.on_reading(one)
    ids = [subscription["id"] for subscription in client.get_subscriptions()]
    assert len(set(ids)) == 5


async def test_a_method_that_listens_is_the_same_function_each_time(client, sensor):
    class Panel:
        def __init__(self):
            self.readings = []

        def show(self, reading):
            self.readings.append(reading)

    panel = Panel()
    await sensor.on_reading(panel.show)
    await sensor.on_reading(panel.show)
    assert len(client.get_subscriptions()) == 1
    assert await client.unsubscribe(panel.show) is True
    assert client.get_subscriptions() == []


async def test_a_declaration_that_fails_is_no_subscription_an_agent_holds(client, sensor):
    # as vrpc-js does: it stays what the client wants, and is not confirmed
    with pytest.raises(vrpc.RemoteError, match="no sensor"):
        await sensor.on_broken(Heard())
    held = client.get_subscriptions()
    assert [(it["functionName"], it["confirmed"]) for it in held] == [("on_broken", False)]
    assert await client.unsubscribe(held[0]["id"]) is True
    assert client.get_subscriptions() == []


async def test_a_function_that_returns_a_registration_takes_listeners(
    start_client, agent
):
    # CL-8: whatever its name, the class info says so
    client = await start_client(knows=agent, agent=agent.name, requires_schema=True)
    await eventually(
        lambda: "Program" in client.get_available_classes(), "the class infos"
    )
    assert client._is_event_function(agent.name, "Sensor", "on_reading")
    assert not client._is_event_function(agent.name, "Sensor", "read")
    assert not client._is_event_function(agent.name, "Calc", "once")


async def test_once_is_called_back_once(client):
    emitter = await client.create("Emitter")
    heard = Heard()
    await emitter.once("changed", heard)
    await emitter.trigger("changed", 1)
    await emitter.trigger("changed", 2)
    await emitter.count("changed")
    assert await heard.times(1) == [[1]]
    assert client.get_subscriptions() == []


# --- withdrawing ---


async def test_what_a_function_subscribed_is_withdrawn(client, agent, connection, sensor):
    # EV-14
    heard = Heard()
    await sensor.on_reading(heard)
    await sensor.on_above(10, heard)
    assert await client.unsubscribe(heard) is True
    assert client.get_subscriptions() == []
    assert (await stats(agent, connection, sensor))["handlers"] == 0
    await sensor.read(20)
    await sensor.stats()
    assert heard.calls == [[5]]
    assert await client.unsubscribe(heard) is False


async def test_a_subscription_is_withdrawn_by_its_id(client, agent, connection, sensor):
    one, two = Heard(), Heard()
    await sensor.on_reading(one)
    await sensor.on_above(10, two)
    ids = [subscription["id"] for subscription in client.get_subscriptions()]
    assert await client.unsubscribe(ids[0]) is True
    assert [s["id"] for s in client.get_subscriptions()] == ids[1:]
    assert await client.unsubscribe([ids[1], "__e__unknown"]) is True
    assert (await stats(agent, connection, sensor))["handlers"] == 0
    assert await client.unsubscribe(ids) is False


@pytest.mark.parametrize("remover", ["remove_listener"])
async def test_a_remover_withdraws_what_the_function_subscribed(client, remover):
    # EV-16: no agent is asked to call it
    emitter = await client.create("Emitter")
    heard = Heard()
    await emitter.on("changed", heard)
    assert await getattr(emitter, remover)("changed", heard) is True
    assert await emitter.count("changed") == 0
    assert client.get_subscriptions() == []


async def test_a_remover_withdraws_the_event_it_names(client):
    signal = await client.create("Signal")
    heard = Heard()
    await signal.on("one", heard)
    await signal.on("two", heard)
    await signal.off("one", heard)
    await signal.trigger("one", 1)
    await signal.trigger("two", 2)
    assert await heard.times(1) == [[2]]


async def test_the_twin_of_an_event_function_withdraws(client):
    signal = await client.create("Signal")
    heard = Heard()
    await signal.on_value(heard)
    assert await signal.off_value(heard) is True
    assert await signal.handlers() == 0
    assert client.get_subscriptions() == []


async def test_vrpc_off_withdraws_at_the_agent_as_well(client, agent, connection, sensor):
    heard = Heard()
    await sensor.vrpc_on("subscribe", heard)
    await sensor.on_reading(heard)
    assert await sensor.vrpc_off("subscribe") is True
    # what it subscribed of other functions stays
    assert [it["functionName"] for it in client.get_subscriptions()] == ["on_reading"]
    before = (await stats(agent, connection, sensor))["released"]
    assert await sensor.vrpc_off("on_reading") is True
    assert client.get_subscriptions() == []
    assert (await stats(agent, connection, sensor))["released"] == before + 1


async def test_remove_all_listeners_ends_what_the_client_subscribed(client):
    emitter = await client.create("Emitter")
    one, two = Heard(), Heard()
    await emitter.on("one", one)
    await emitter.on("two", two)
    assert await emitter.remove_all_listeners("one") is True
    assert [s["event"] for s in client.get_subscriptions()] == ["two"]
    assert await emitter.count("one") == 0
    assert await emitter.count("two") == 1


# --- ending, and what cannot travel ---


async def test_an_end_is_told_and_never_reaches_the_function(client, agent, sensor):
    # EV-17
    told, heard = Told(client), Heard()
    await sensor.on_reading(heard)
    subscription = client.get_subscriptions()[0]
    await sensor.end("worn out")
    assert await told.about("ended") == [
        (
            subscription["id"],
            "worn out",
            "source",
            {
                "agent": agent.name,
                "className": "Sensor",
                "instance": sensor.vrpc_instance_id,
                "functionName": "on_reading",
                "event": "on_reading",
                "callAll": False,
                "context": sensor.vrpc_instance_id,
                "failed": False,
            },
        )
    ]
    assert heard.calls == [[5]]
    assert client.get_subscriptions() == []


async def test_a_source_that_failed_is_told_as_such(client, sensor):
    told = Told(client)
    await sensor.on_reading(Heard())
    await sensor.fail("broke")
    ended = (await told.about("ended"))[0]
    assert (ended[1], ended[2], ended[3]["failed"]) == ("broke", "source", True)


async def test_a_subscription_that_ended_is_declared_anew(client, sensor):
    told, heard = Told(client), Heard()
    await sensor.on_reading(heard)
    first = client.get_subscriptions()[0]["id"]
    await sensor.end()
    await told.about("ended")
    await sensor.on_reading(heard)
    assert client.get_subscriptions()[0]["id"] != first
    await sensor.read(6)
    assert await heard.times(3) == [[5], [5], [6]]


async def test_a_registration_is_ended_for_everybody(start_client, agent):
    # EV-20
    clients = [await start_client(knows=agent, agent=agent.name) for _ in range(2)]
    told = [Told(client) for client in clients]
    sensor = await clients[0].create("Sensor", instance=unique("sensor"))
    same = await clients[1].get_instance(sensor.vrpc_instance_id)
    await sensor.on_above(10, Heard())
    await same.on_above(10, Heard())
    ended = await clients[0].end_registration(
        "Sensor", "on_above", [10], instance=sensor.vrpc_instance_id, by="anna"
    )
    assert ended is True
    for it in told:
        assert [(e[1], e[2]) for e in await it.about("ended")] == [("ended", "anna")]
    again = await clients[0].end_registration(
        "Sensor", "on_above", [10], instance=sensor.vrpc_instance_id
    )
    assert again is False


async def test_registrations_are_listed_with_the_labels_of_who_listens(client, sensor):
    # EV-19, CL-7
    labelled, plain = Heard(), Heard()
    client.set_subscriber_label(labelled, {"app": "panel"})
    await sensor.on_reading(labelled)
    await sensor.on_reading(plain)
    listed = await client.get_registrations("Sensor", instance=sensor.vrpc_instance_id)
    assert [(entry["function"], entry["state"]) for entry in listed] == [
        ("on_reading", "live")
    ]
    assert listed[0]["subscriptions"] == [
        {"label": {"app": "panel"}, "callAll": False},
        {"label": None, "callAll": False},
    ]
    assert await client.get_registrations("Sensor") == []


async def test_an_event_that_could_not_be_sent_is_told(client, sensor):
    # EV-22: the function is not called for it, and the subscription stays
    told, heard = Told(client), Heard()
    await sensor.on_reading(heard)
    await sensor.read_a_set()
    undelivered = (await told.about("undelivered"))[0]
    assert undelivered[0] == client.get_subscriptions()[0]["id"]
    assert "cannot be encoded as JSON" in undelivered[1]["message"]
    assert undelivered[2]["functionName"] == "on_reading"
    await sensor.read(6)
    assert await heard.times(2) == [[5], [6]]


async def test_a_callback_that_could_not_be_sent_is_told(client, agent):
    # CALL-10
    told, heard = Told(client), Heard()
    caller = await client.create("Caller")
    await caller.call_with_a_set(heard)
    undelivered = (await told.about("undelivered"))[0]
    assert undelivered[0].startswith("__f__")
    assert "cannot be encoded as JSON" in undelivered[1]["message"]
    assert undelivered[2] == {
        "agent": agent.name,
        "className": "Caller",
        "instance": caller.vrpc_instance_id,
        "functionName": "call_with_a_set",
    }
    assert heard.calls == []


# --- losses ---


async def test_a_subscription_is_lost_with_its_agent_and_heals_when_it_is_back(
    start_agent, start_client, connect
):
    # CL-9, CL-10
    made = {"TEST_CREATE": "Sensor:probe"}
    agent = start_agent(env=made)
    client = await start_client(knows=agent, agent=agent.name)
    told, heard = Told(client), Heard()
    await eventually(
        lambda: "probe" in client.get_available_instances("Sensor"), "the instance"
    )
    sensor = await client.get_instance("probe")
    await sensor.on_reading(heard)
    subscription = client.get_subscriptions()[0]
    agent.kill()
    lost = (await told.about("lost"))[0]
    assert (lost[0], lost[1]) == (subscription["id"], "agentOffline")
    assert client.get_subscriptions()[0]["lost"] is True
    assert client.get_subscriptions()[0]["confirmed"] is False

    again = start_agent(env=made, name=agent.name)
    healed = (await told.about("healed"))[0]
    assert healed[0] == subscription["id"]
    assert client.get_subscriptions() == [subscription]
    await in_thread(connect().call, again, "Sensor/probe/read", [7])
    assert await heard.times(3) == [[0], [0], [7]]


async def test_a_subscription_is_lost_with_its_instance(client, agent, connection, sensor):
    # CL-9: its consumer heals it, the instance has to exist again first
    told, heard = Told(client), Heard()
    await sensor.on_reading(heard)
    subscription = client.get_subscriptions()[0]
    name = sensor.vrpc_instance_id
    await in_thread(connection.call, agent, "Sensor/__delete__", [name])
    lost = (await told.about("lost"))[0]
    assert (lost[0], lost[1]) == (subscription["id"], "instanceGone")
    # as vrpc-js does: it is no longer listed
    assert client.get_subscriptions() == []
    # the same subscription, once its instance is there again
    again = await client.create("Sensor", instance=name, args=[9])
    await again.on_reading(heard)
    assert client.get_subscriptions() == [subscription]
    assert await heard.times(2) == [[5], [9]]


async def test_deleting_an_instance_loses_what_was_subscribed_there(client, sensor):
    told = Told(client)
    await sensor.on_reading(Heard())
    await client.delete(sensor.vrpc_instance_id)
    assert [lost[1] for lost in await told.about("lost")] == ["instanceGone"]


async def test_subscriptions_are_declared_again_after_the_client_came_back(
    start_agent, start_broker, connect
):
    # CL-6: an agent that saw the connection go has withdrawn them
    from vrpc import VrpcClient

    broker = start_broker()
    agent = start_agent(broker=broker)
    client = VrpcClient(domain="test", broker=broker.url, agent=agent.name)
    try:
        await client.connect()
        heard = Heard()
        sensor = await client.create("Sensor", instance="probe", args=[5])
        await sensor.on_reading(heard)
        await in_thread(broker.kill)
        await in_thread(broker.start)
        watcher = connect(broker)
        await in_thread(watcher.agent_info, agent, "online", 20)
        await eventually(
            lambda: client.get_subscriptions()[0]["confirmed"], "it to be declared", 20
        )
        await in_thread(watcher.call, agent, "Sensor/probe/read", [6])
        await eventually(lambda: [6] in heard.calls, "the event")
        assert heard.calls.count([6]) == 1
        assert len(client.get_subscriptions()) == 1
    finally:
        await client.end()


# --- all instances of a class ---


async def test_a_function_that_listens_to_all_instances_gets_the_instance_first(
    start_client, start_agent
):
    # ALL-3
    agent = start_agent()
    client = await start_client(knows=agent, agent=agent.name)
    sensors = [await client.create("Sensor", instance=f"s-{n}", args=[n]) for n in (1, 2)]
    heard = Heard()
    results = await client.call_all("Sensor", "on_reading", [heard])
    assert sorted(entry["id"] for entry in results) == ["s-1", "s-2"]
    await sensors[1].read(9)
    assert sorted(await heard.times(3)) == [["s-1", 1], ["s-2", 2], ["s-2", 9]]
    assert client.get_subscriptions()[0]["callAll"] is True


async def test_a_subscription_of_all_instances_stops_at_one_of_them(
    start_client, start_agent
):
    # EV-14: and goes on at the others
    agent = start_agent()
    client = await start_client(knows=agent, agent=agent.name)
    sensors = [await client.create("Sensor", instance=f"s-{n}", args=[n]) for n in (1, 2)]
    heard = Heard()
    await client.call_all("Sensor", "on_reading", [heard])
    await heard.times(2)
    assert await client.unsubscribe(heard, instance="s-1") is True
    assert (await sensors[0].stats())["handlers"] == 0
    for sensor in sensors:
        await sensor.read(9)
    await sensors[1].stats()
    assert sorted(heard.calls) == [["s-1", 1], ["s-2", 2], ["s-2", 9]]
    assert len(client.get_subscriptions()) == 1
    assert await client.unsubscribe(heard) is True
    assert (await sensors[1].stats())["handlers"] == 0
