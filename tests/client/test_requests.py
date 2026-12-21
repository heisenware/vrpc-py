"""
What a client of protocol 4 sends and how it deals with what it gets, shown
with agents played by hand (protocol, sections 6, 8, 9, 11 and 13)
"""

import asyncio

import pytest

import vrpc
from tests.harness import CLIENT_PROTOCOL, Heard, eventually, in_thread, unique


def call(client, scripted, function="work", args=None):
    return asyncio.ensure_future(
        client.call_static("Thing", function, args or [], agent=scripted.name)
    )


# --- requests ---


async def test_a_request_carries_what_protocol_4_asks_for(start_client, scripted):
    # section 6.1
    client = await start_client(knows=scripted)
    calling = call(client, scripted, args=[1, "two"])
    request = await scripted.request()
    assert request == {
        "c": "Thing",
        "f": "work",
        "a": [1, "two"],
        "i": request["i"],
        "s": client.get_connection_id(),
        "v": CLIENT_PROTOCOL,
        # it answers probes (CL-12)
        "p": client.get_client_id(),
    }
    scripted.answer(request, r=1)
    await calling


async def test_a_request_to_an_instance_names_it_as_its_context(
    start_client, start_scripted
):
    scripted = start_scripted(instances=["thing-1"])
    client = await start_client(knows=scripted)
    thing = await client.get_instance("thing-1")
    calling = asyncio.ensure_future(thing.work(1))
    request = await scripted.request("thing-1/work")
    assert (request["c"], request["f"]) == ("thing-1", "work")
    scripted.answer(request, r=1)
    await calling


# --- promises ---


async def test_a_promise_has_no_time_limit(start_client, scripted):
    # CALL-7: only the first answer has one
    client = await start_client(knows=scripted, timeout=1)
    calling = call(client, scripted)
    request = await scripted.request()
    scripted.answer(request, r="__p__work-1")
    await asyncio.sleep(1.5)
    assert not calling.done()
    scripted.answer({"s": request["s"], "i": "__p__work-1"}, r="late")
    assert await calling == "late"


async def test_a_promise_fails_when_its_agent_goes_offline(start_client, scripted):
    # its second answer can no longer arrive
    client = await start_client(knows=scripted)
    calling = call(client, scripted)
    scripted.answer(await scripted.request(), r="__p__work-1")
    await asyncio.sleep(0.1)
    scripted.status("offline")
    with pytest.raises(ConnectionError) as failure:
        await asyncio.wait_for(calling, 3)
    assert str(failure.value) == (
        f'Function call "Thing::work()" on agent "{scripted.name}" lost its answer:'
        " the agent went offline"
    )


async def test_a_call_without_an_answer_yet_outlasts_its_agent_going_offline(
    start_client, scripted
):
    # as vrpc-js does: only what an agent promised is lost with it, a first
    # answer runs into its timeout
    client = await start_client(knows=scripted, timeout=1.5)
    calling = call(client, scripted)
    await scripted.request()
    scripted.status("offline")
    await asyncio.sleep(0.5)
    assert not calling.done()
    with pytest.raises(TimeoutError) as failure:
        await calling
    assert str(failure.value) == (
        f'Function call "Thing::work()" on agent "{scripted.name}" timed out'
        f' (> 1.5 s): agent "{scripted.name}" is offline'
    )


async def test_a_promise_fails_when_its_agent_starts_anew(start_client, scripted):
    # a new connection of the agent knows nothing of it
    client = await start_client(knows=scripted)
    calling = call(client, scripted)
    scripted.answer(await scripted.request(), r="__p__work-1")
    await asyncio.sleep(0.1)
    scripted.status("online", retain=False)
    with pytest.raises(ConnectionError) as failure:
        await asyncio.wait_for(calling, 3)
    assert str(failure.value) == (
        f'Function call "Thing::work()" on agent "{scripted.name}" lost its answer:'
        " the agent connected anew"
    )


async def test_a_promise_fails_when_the_client_ends(start_client, scripted):
    client = await start_client(knows=scripted)
    calling = call(client, scripted)
    scripted.answer(await scripted.request(), r="__p__work-1")
    await asyncio.sleep(0.1)
    await client.end()
    with pytest.raises(Exception, match="ended"):
        await asyncio.wait_for(calling, 3)


async def test_the_promises_of_other_agents_stay(start_client, start_scripted):
    one, two = start_scripted(), start_scripted()
    client = await start_client(knows=two)
    calling = call(client, one)
    request = await one.request()
    one.answer(request, r="__p__work-1")
    await asyncio.sleep(0.1)
    two.status("offline")
    await asyncio.sleep(0.2)
    assert not calling.done()
    one.answer({"s": request["s"], "i": "__p__work-1"}, r="done")
    assert await calling == "done"


# --- presence ---


async def test_a_probe_is_answered_with_the_presence_of_the_connection(
    start_client, connection
):
    # CL-12
    client = await start_client()
    presence = f"{client.get_connection_id()}/__clientInfo__"
    await in_thread(connection.subscribe, presence)
    connection.publish(
        f"{client.get_connection_id()}/__probe__", {"agent": "press-7", "v": 4}
    )
    await eventually(lambda: connection.on(presence), "the answer", 3)
    assert connection.on(presence)[0]["json"] == {
        "status": "online",
        "clientId": client.get_client_id(),
        "v": CLIENT_PROTOCOL,
    }
    assert connection.on(presence)[0]["retain"] is False


async def test_probes_that_arrive_together_are_answered_once(start_client, connection):
    client = await start_client()
    presence = f"{client.get_connection_id()}/__clientInfo__"
    await in_thread(connection.subscribe, presence)
    for agent in ("press-1", "press-2", "press-3"):
        connection.publish(
            f"{client.get_connection_id()}/__probe__", {"agent": agent, "v": 4}
        )
    await eventually(lambda: connection.on(presence), "the answer", 3)
    await asyncio.sleep(0.4)
    assert len(connection.on(presence)) == 1
    # and a later one again
    connection.publish(
        f"{client.get_connection_id()}/__probe__", {"agent": "press-1", "v": 4}
    )
    await eventually(lambda: len(connection.on(presence)) == 2, "the next answer", 3)


@pytest.mark.parametrize("agent", ["a/b", "", "a+b", "#", 5, None], ids=repr)
async def test_a_probe_of_what_is_no_agent_is_ignored(start_client, connection, agent):
    # CL-12
    client = await start_client()
    presence = f"{client.get_connection_id()}/__clientInfo__"
    await in_thread(connection.subscribe, presence)
    connection.publish(
        f"{client.get_connection_id()}/__probe__", {"agent": agent, "v": 4}
    )
    await asyncio.sleep(0.4)
    assert connection.on(presence) == []


# --- agents before protocol 4 ---


async def test_a_listener_is_taken_back_with_a_remover_from_an_older_agent(
    start_client, start_scripted
):
    # VER-2: it knows no ids to withdraw by
    functions = ("on", "off", "off_value", "on_value")
    scripted = start_scripted(v=3, instances=["thing-1"], functions=functions)
    client = await start_client(knows=scripted)
    thing = await client.get_instance("thing-1")
    heard = Heard()
    subscribing = asyncio.ensure_future(thing.on("changed", heard))
    declared = await scripted.request("thing-1/on")
    scripted.answer(declared, r=True)
    await subscribing
    subscription = client.get_subscriptions()[0]
    assert declared["a"] == ["changed", subscription["id"]]
    assert subscription["confirmed"] is False

    # as vrpc-js does: the call of the remover itself, which carries the id
    withdrawing = asyncio.ensure_future(thing.off("changed", heard))
    removed = await scripted.request("thing-1/off")
    assert removed["a"] == ["changed", subscription["id"]]
    scripted.answer(removed, r=True)
    assert await withdrawing is True
    assert scripted.requests("__static__/__unsubscribe__") == []
    assert client.get_subscriptions() == []


async def test_the_twin_an_older_agent_lists_takes_a_listener_back(
    start_client, start_scripted
):
    scripted = start_scripted(
        v=3, instances=["thing-1"], functions=("on_value", "off_value")
    )
    client = await start_client(knows=scripted)
    thing = await client.get_instance("thing-1")
    heard = Heard()
    subscribing = asyncio.ensure_future(thing.on_value(5, heard))
    declared = await scripted.request("thing-1/on_value")
    scripted.answer(declared, r=True)
    await subscribing
    withdrawing = asyncio.ensure_future(client.unsubscribe(heard))
    removed = await scripted.request("thing-1/off_value")
    assert removed["a"] == [5, client.get_connection_id() and declared["a"][1]]
    scripted.answer(removed, r=True)
    assert await withdrawing is True


async def test_what_an_older_agent_has_no_twin_for_ends_here(
    start_client, start_scripted
):
    scripted = start_scripted(v=3, instances=["thing-1"], functions=("on_value",))
    client = await start_client(knows=scripted)
    thing = await client.get_instance("thing-1")
    heard = Heard()
    subscribing = asyncio.ensure_future(thing.on_value(heard))
    scripted.answer(await scripted.request("thing-1/on_value"), r=True)
    await subscribing
    assert await client.unsubscribe(heard) is True
    assert client.get_subscriptions() == []
    await asyncio.sleep(0.2)
    assert len(scripted._connection.on(f"{scripted.topic}/Thing/thing-1/on_value")) == 1


async def test_a_subscription_lost_with_an_older_agent_is_not_declared_again(
    start_client, start_scripted
):
    # CL-10: such an agent would register its handler a second time
    scripted = start_scripted(v=3, instances=["thing-1"], functions=("on",))
    client = await start_client(knows=scripted)
    lost = []
    client.on("lost", lambda *args: lost.append(args))
    thing = await client.get_instance("thing-1")
    subscribing = asyncio.ensure_future(thing.on("changed", Heard()))
    scripted.answer(await scripted.request("thing-1/on"), r=True)
    await subscribing
    scripted.status("offline")
    await eventually(lambda: lost, "the loss")
    assert lost[0][1] == "agentOffline"
    assert client.get_subscriptions() == []
    scripted.status("online")
    await asyncio.sleep(0.4)
    assert len(scripted.requests("thing-1/on")) == 1


async def test_the_selected_instances_of_an_older_agent_are_called_each(
    start_client, start_scripted
):
    # ALL-6, VER-2: it lists no __callMatching__, and never all of them
    names = ["line-1", "line-2", "press-1"]
    scripted = start_scripted(v=3, instances=names)
    client = await start_client(knows=scripted)
    await eventually(
        lambda: client.get_available_instances("Thing", scripted.name) == names, "them"
    )
    calling = asyncio.ensure_future(
        client.call_all("Thing", "work", [7], agent=scripted.name, instances="line-*")
    )
    for name in ("line-1", "line-2"):
        request = await scripted.request(f"{name}/work")
        assert request["a"] == [7]
        if name == "line-1":
            scripted.answer(request, r=name.upper())
        else:
            scripted.answer(request, e="stuck")
    assert await calling == [
        {"id": "line-1", "val": "LINE-1"},
        {
            "id": "line-2",
            "err": {"message": f"[vrpc {scripted.name}-line-2-work]: stuck"},
        },
    ]
    assert scripted.requests("press-1/work") == []
    assert scripted.requests("__static__/__callAll__") == []
    assert scripted.requests("__static__/__callMatching__") == []


async def test_selected_instances_of_an_older_agent_are_not_subscribed_at_once(
    start_client, start_scripted
):
    # their events would not name their instance (ALL-3)
    scripted = start_scripted(v=3, instances=["line-1"], functions=("on_value",))
    client = await start_client(knows=scripted)
    with pytest.raises(RuntimeError, match="does not select instances for callbacks"):
        await client.call_all(
            "Thing", "on_value", [Heard()], agent=scripted.name, instances="line-*"
        )


async def test_the_entries_of_an_older_agent_read_as_those_of_protocol_4(
    start_client, start_scripted
):
    scripted = start_scripted(v=3, instances=["a", "b", "c"])
    client = await start_client(knows=scripted)
    calling = asyncio.ensure_future(
        client.call_all("Thing", "work", agent=scripted.name)
    )
    request = await scripted.request("__static__/__callAll__")
    assert request["a"] == ["work"]
    entries = [
        {"id": "a", "val": 1, "err": None},
        {"id": "b", "val": None, "err": "stuck"},
        {"id": "c", "val": None, "err": None},
    ]
    scripted.answer(request, r=entries)
    # as vrpc-js does: as the agent sent them
    assert await calling == entries


async def test_an_agent_of_protocol_4_is_told_by_id_what_is_withdrawn(
    start_client, start_scripted
):
    scripted = start_scripted(instances=["thing-1"], functions=("on", "off"))
    client = await start_client(knows=scripted)
    thing = await client.get_instance("thing-1")
    heard = Heard()
    subscribing = asyncio.ensure_future(thing.on("changed", heard))
    declared = await scripted.request("thing-1/on")
    scripted.answer(declared, r=True)
    await subscribing
    withdrawing = asyncio.ensure_future(thing.off("changed", heard))
    told = await scripted.request("__static__/__unsubscribe__")
    assert told["a"] == [declared["a"][1]]
    scripted.answer(told, r=True)
    await withdrawing
    assert scripted.requests("thing-1/off") == []


async def test_a_withdrawal_an_agent_could_not_be_told_is_told_when_it_is_back(
    start_client, start_scripted
):
    # CL-11
    scripted = start_scripted(instances=["thing-1"], functions=("on",))
    client = await start_client(knows=scripted)
    thing = await client.get_instance("thing-1")
    heard = Heard()
    subscribing = asyncio.ensure_future(thing.on("changed", heard))
    declared = await scripted.request("thing-1/on")
    scripted.answer(declared, r=True)
    await subscribing
    scripted.status("offline")
    await eventually(lambda: client.get_subscriptions()[0]["lost"], "the loss")
    assert await client.unsubscribe(heard) is True
    await asyncio.sleep(0.2)
    assert scripted.requests("__static__/__unsubscribe__") == []
    scripted.status("online")
    told = await scripted.request("__static__/__unsubscribe__")
    assert told["a"] == [declared["a"][1]]
    scripted.answer(told, r=True)
    # and what was withdrawn is not declared again
    await asyncio.sleep(0.2)
    assert len(scripted.requests("thing-1/on")) == 1


async def test_a_reserved_function_a_class_does_not_list_is_not_offered(
    start_client, start_scripted
):
    # section 16.5: a class offered in part
    scripted = start_scripted(instances=["thing-1"], statics=["work"])
    client = await start_client(knows=scripted)
    await eventually(
        lambda: client.get_available_classes(scripted.name) == ["Thing"], "the class"
    )
    # as vrpc-js does: an agent subscribes what its class info lists, so the
    # request reaches nobody, and the timeout says why
    client.timeout = 1
    with pytest.raises(TimeoutError) as failure:
        await client.create("Thing", agent=scripted.name)
    assert str(failure.value) == (
        f'Proxy creation for class "Thing" on agent "{scripted.name}" and domain'
        f' "test" timed out (> 1 s): class "Thing" of agent "{scripted.name}" does'
        " not offer __createShared__: its class info does not list it"
    )
    with pytest.raises(TimeoutError, match="does not offer __delete__: its class"):
        await client.delete("thing-1")


# --- what a call says that got no answer ---


async def test_an_answered_error_names_the_call_and_holds_what_the_agent_said(
    start_client, scripted
):
    client = await start_client(knows=scripted)
    calling = call(client, scripted)
    scripted.answer(
        await scripted.request(), e={"message": "stuck", "cause": {"code": 7}}
    )
    with pytest.raises(vrpc.RemoteError) as failure:
        await calling
    assert str(failure.value) == f"[vrpc {scripted.name}-Thing-work]: stuck"
    assert failure.value.vrpc == {
        "agent": scripted.name,
        "context": "Thing",
        "function": "work",
        "message": "stuck",
    }
    assert failure.value.cause == {"code": 7}
    # an error of the program that was called, for whoever catches those
    assert isinstance(failure.value, RuntimeError)


async def test_the_error_of_an_agent_that_sends_plain_text_reads_the_same(
    start_client, scripted
):
    # MSG-7
    client = await start_client(knows=scripted)
    calling = call(client, scripted)
    scripted.answer(await scripted.request(), e="stuck")
    with pytest.raises(vrpc.RemoteError) as failure:
        await calling
    assert failure.value.vrpc["message"] == "stuck"
    assert failure.value.cause is None


async def test_a_call_to_an_agent_nobody_knows_says_so(start_client, scripted):
    client = await start_client(knows=scripted, timeout=1)
    with pytest.raises(TimeoutError) as failure:
        await client.call_static("Thing", "work", agent="nobody")
    assert str(failure.value) == (
        'Connection to class "Thing" on agent "nobody" and domain "test" timed out'
        f' (> 1 s): no agent "nobody" is known in domain "test" (online: {scripted.name})'
    )


async def test_a_call_of_a_function_the_class_does_not_list_says_so(
    start_client, start_scripted
):
    scripted = start_scripted(
        functions=("work", "rest"), statics=("count", "reset"), instances=["gone"]
    )
    client = await start_client(knows=scripted, timeout=1)
    await eventually(
        lambda: client.get_available_classes(scripted.name) == ["Thing"], "the class"
    )
    with pytest.raises(TimeoutError) as failure:
        await client.call_static("Thing", "missing", agent=scripted.name)
    assert str(failure.value) == (
        f'Function call "Thing::missing()" on agent "{scripted.name}" timed out'
        f' (> 1 s): class "Thing" of agent "{scripted.name}" lists no static'
        ' function "missing" (it lists: count, reset)'
    )
    with pytest.raises(TimeoutError) as failure:
        await client.call_static("Thing", "rest", agent=scripted.name)
    assert str(failure.value).endswith(
        '"rest" is a member function of class "Thing" - call it on an instance'
    )
    gone = await client.get_instance("gone")
    scripted.announce([])
    await eventually(
        lambda: client.get_available_instances("Thing", scripted.name) == [], "it"
    )
    with pytest.raises(TimeoutError) as failure:
        await gone.work()
    assert str(failure.value).endswith(
        f'agent "{scripted.name}" lists no instance "gone" - it was deleted, or'
        " never existed"
    )


async def test_a_call_that_just_got_no_answer_gives_no_reason(start_client, scripted):
    client = await start_client(knows=scripted, timeout=1)
    with pytest.raises(TimeoutError) as failure:
        await client.call_static("Thing", "work", agent=scripted.name)
    assert str(failure.value) == (
        f'Function call "Thing::work()" on agent "{scripted.name}" timed out (> 1 s)'
    )


async def test_creating_waits_for_a_class_that_is_not_there_yet(
    start_client, start_agent, connection
):
    # as vrpc-js does: an agent that is still starting is waited for
    client = await start_client(timeout=20)
    name = unique("late")
    creating = asyncio.ensure_future(client.create("Calc", args=[3], agent=name))
    await asyncio.sleep(0.5)
    assert not creating.done()
    start_agent(name=name)
    calc = await creating
    assert await calc.value() == 3


async def test_creating_fails_when_the_class_does_not_come(start_client, agent):
    client = await start_client(knows=agent, timeout=1)
    with pytest.raises(TimeoutError) as failure:
        await client.create("Nothing", agent=agent.name)
    assert str(failure.value).startswith(
        f'Connection to class "Nothing" on agent "{agent.name}" and domain "test"'
        f' timed out (> 1 s): agent "{agent.name}" is online and offers no class'
        ' "Nothing" (it offers: '
    )
    with pytest.raises(TimeoutError) as failure:
        await client.create("Calc", agent="nobody")
    assert 'no agent "nobody" is known in domain "test"' in str(failure.value)


async def test_many_names_are_listed_in_part(start_client, agent):
    from vrpc.client import _listed

    assert _listed([]) == "none"
    assert _listed(["a", "b"]) == "a, b"
    assert _listed("abcdefghij") == "a, b, c, d, e, f, g, h, ... (10)"


# --- why an answer is missing: judged by the topic the request went to ---


async def test_no_reason_is_made_up_for_a_call_all_whose_answer_was_lost(
    start_client, start_scripted
):
    # it goes to __callAll__ and only names a member function
    scripted = start_scripted(instances=["thing-1"], statics=("__callAll__",))
    client = await start_client(knows=scripted, timeout=0.5)
    with pytest.raises(TimeoutError) as failure:
        await client.call_all("Thing", "work", agent=scripted.name)
    assert str(failure.value) == (
        f'Function call "Thing::work()" on agent "{scripted.name}" timed out (> 0.5 s)'
    )


async def test_a_call_all_on_a_class_without_it_says_that_the_class_does_not_offer_it(
    start_client, start_scripted
):
    scripted = start_scripted(instances=["thing-1"], statics=("now",))
    client = await start_client(knows=scripted, timeout=0.5)
    for function in ("now", "work"):
        with pytest.raises(TimeoutError) as failure:
            await client.call_all("Thing", function, agent=scripted.name)
        assert str(failure.value) == (
            f'Function call "Thing::{function}()" on agent "{scripted.name}" timed out'
            f' (> 0.5 s): class "Thing" of agent "{scripted.name}" does not offer'
            " __callAll__: its class info does not list it"
        )


async def test_a_request_to_an_instance_is_judged_by_the_instances_of_its_class(
    start_client, start_scripted
):
    scripted = start_scripted(instances=["thing-1"])
    client = await start_client(knows=scripted)
    name = scripted.name
    assert client._why_unanswered(name, f"test/{name}/Thing/thing-1/work") == ""
    assert client._why_unanswered(name, f"test/{name}/Thing/thing-2/work") == (
        f'agent "{name}" lists no instance "thing-2" - it was deleted, or never existed'
    )
    assert client._why_unanswered(name, f"test/{name}/Other/__static__/work") == (
        f'agent "{name}" is online and offers no class "Other" (it offers: Thing)'
    )
    # where it was not told the topic it gives no reason, and does not raise
    assert client._why_unanswered(name, None) == ""
    assert client._why_unanswered(name, "test/short") == ""
