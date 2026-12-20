"""Functions a client passes: called back once, or with every event (protocol, 9.3 and 12)"""

import asyncio

import pytest

from tests.harness import Heard, in_thread


@pytest.fixture
async def signal(client):
    return await client.create("Signal")


async def test_a_function_passed_as_argument_is_called_back(client):
    caller = await client.create("Caller")
    heard = Heard()
    await caller.call(heard, 1, "two")
    assert await heard.times(1) == [[1, "two"]]


async def test_two_functions_of_one_call_are_called_back(client):
    caller = await client.create("Caller")
    first, second = Heard(), Heard()
    await caller.call_both(first, second)
    assert await first.times(1) == [["first"]]
    assert await second.times(1) == [["second"]]


async def test_a_function_is_called_back_after_the_call_returned(client):
    caller = await client.create("Caller")
    heard = Heard()
    await caller.call_after(heard, "late", 0.2)
    assert heard.calls == []
    assert await heard.times(1) == [["late"]]


async def test_a_static_function_calls_back(client):
    heard = Heard()
    await client.call_static("Caller", "call_static", [heard, 5])
    assert await heard.times(1) == [[5]]


async def test_a_callback_that_raises_does_not_end_the_client(start_client, agent):
    client = await start_client(knows=agent, agent=agent.name, timeout=3)
    client.on("error", lambda error: None)
    caller = await client.create("Caller")

    def broken(*args):
        raise RuntimeError("the consumer's own fault")

    await caller.call(broken, 1)
    await asyncio.sleep(0.2)
    heard = Heard()
    await caller.call(heard, 2)
    assert await heard.times(1) == [[2]]


async def test_a_listener_hears_every_event(signal):
    heard = Heard()
    await signal.on("changed", heard)
    for n in range(5):
        await signal.trigger("changed", n, "x")
    assert await heard.times(5) == [[n, "x"] for n in range(5)]


async def test_a_listener_hears_its_event_alone(signal):
    changed, other = Heard(), Heard()
    await signal.on("changed", changed)
    await signal.on("other", other)
    await signal.trigger("other", 1)
    await signal.trigger("changed", 2)
    assert await changed.times(1) == [[2]]
    assert await other.times(1) == [[1]]


async def test_two_listeners_of_one_event_both_hear_it_once(signal):
    first, second = Heard(), Heard()
    await signal.on("changed", first)
    await signal.on("changed", second)
    await signal.trigger("changed", 1)
    await first.times(1)
    await second.times(1)
    await signal.trigger("changed", 2)
    assert await first.times(2) == [[1], [2]]
    assert await second.times(2) == [[1], [2]]


async def test_a_removed_listener_hears_nothing_more(signal):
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


async def test_removing_one_listener_leaves_the_other(signal):
    stays, goes = Heard(), Heard()
    await signal.on("changed", stays)
    await signal.on("changed", goes)
    await signal.off("changed", goes)
    await signal.trigger("changed", 1)
    assert await stays.times(1) == [[1]]
    await asyncio.sleep(0.2)
    assert goes.calls == []


async def test_the_listeners_of_two_clients_both_hear_an_event(start_client, agent):
    one = await start_client(knows=agent, agent=agent.name)
    two = await start_client(knows=agent, agent=agent.name)
    mine = await one.create("Signal")
    theirs = await two.get_instance(mine.vrpc_instance_id)
    first, second = Heard(), Heard()
    await mine.on("changed", first)
    await theirs.on("changed", second)
    await mine.trigger("changed", "news")
    assert await first.times(1) == [["news"]]
    assert await second.times(1) == [["news"]]


async def test_a_function_named_on_something_takes_a_listener(signal):
    heard = Heard()
    await signal.on_value(heard)
    await signal.set_value(5)
    await signal.set_value(6)
    assert await heard.times(2) == [[5], [6]]


async def test_vrpc_on_names_the_function_that_takes_the_listener(signal):
    heard = Heard()
    await signal.vrpc_on("on_value", heard)
    await signal.set_value(5)
    assert await heard.times(1) == [[5]]


async def test_vrpc_off_ends_what_a_listener_hears(signal):
    heard = Heard()
    await signal.vrpc_on("on_value", heard)
    await signal.set_value(5)
    await heard.times(1)
    # all this client subscribed of that function on the instance
    assert await signal.vrpc_off("on_value") is True
    assert await signal.vrpc_off("on_value") is False
    await signal.set_value(6)
    await signal.handlers()
    await asyncio.sleep(0.2)
    assert heard.calls == [[5]]


async def test_a_listener_of_an_event_emitter_hears_its_events(start_client, agent):
    # what a Python program has for events: an EventEmitter of pyee
    client = await start_client(knows=agent, agent=agent.name, timeout=3)
    emitter = await client.create("Emitter")
    heard = Heard()
    await emitter.on("changed", heard)
    await emitter.trigger("changed", 1)
    assert await heard.times(1) == [[1]]


async def test_an_event_emitter_is_used_under_the_names_pyee_gives(client):
    # add_listener and remove_listener, as on and off
    emitter = await client.create("Emitter")
    heard = Heard()
    await emitter.add_listener("changed", heard)
    await emitter.trigger("changed", 1)
    await emitter.trigger("changed", 2)
    assert await heard.times(2) == [[1], [2]]
    await emitter.remove_listener("changed", heard)
    assert await emitter.count("changed") == 0
    await emitter.trigger("changed", 3)
    await emitter.count("changed")
    await asyncio.sleep(0.2)
    assert heard.calls == [[1], [2]]


async def test_a_listener_of_an_event_emitter_is_removed(client):
    emitter = await client.create("Emitter")
    heard = Heard()
    await emitter.on("changed", heard)
    assert await emitter.count("changed") == 1
    # (an emitter of pyee has no off)
    await emitter.remove_listener("changed", heard)
    assert await emitter.count("changed") == 0


async def test_a_client_that_ended_is_sent_no_more_events(
    start_client, agent, connection
):
    client = await start_client(knows=agent, agent=agent.name, timeout=3)
    signal = await client.create("Signal")
    heard = Heard()
    await signal.on("changed", heard)
    await signal.trigger("changed", 1)
    await heard.times(1)
    # on a broker that lets anybody listen, somebody else sees what goes there
    await in_thread(connection.subscribe, f"{client.get_connection_id()}/+")
    await client.end()
    await in_thread(connection.settle, agent)
    target = f"Signal/{signal.vrpc_instance_id}/trigger"
    await in_thread(connection.call, agent, target, ["changed", 2])
    await in_thread(connection.settle, agent)
    sent = [
        message
        for message in connection.received
        if message["topic"].startswith(client.get_connection_id())
        and not message["topic"].endswith("__clientInfo__")
    ]
    assert sent == []
