"""Calling functions through a client (protocol, sections 6 and 9)"""

import asyncio

import pytest

from tests.harness import CLIENT_PROTOCOL, in_thread


@pytest.fixture
async def calc(client):
    return await client.create("Calc")


async def test_a_function_of_an_instance_is_called_like_a_local_one(calc):
    assert await calc.add(5) == 5
    assert await calc.add(2) == 7
    assert await calc.value() == 7


async def test_arguments_arrive_in_order(calc):
    args = [1, "two", [3], {"four": 4}, None, True, 2.5]
    assert await calc.collect(*args) == args


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        0,
        -1.5,
        "",
        "größer ✓ 日本",
        [],
        {},
        [1, [2, {"a": None}]],
        "x" * 100_000,
    ],
    ids=lambda value: repr(value)[:20],
)
async def test_a_value_comes_back_as_it_was_sent(calc, value):
    assert await calc.echo(value) == value


async def test_a_function_that_returns_nothing_returns_none(calc):
    assert await calc.nothing() is None


async def test_an_exception_of_the_remote_function_is_raised(calc):
    with pytest.raises(Exception, match="out of range"):
        await calc.fail("out of range")
    # and the instance is as usable as before
    assert await calc.add(1) == 1


async def test_a_function_that_does_not_exist_raises(calc):
    with pytest.raises(Exception, match="doesNotExist"):
        await calc.doesNotExist()


async def test_a_coroutine_is_awaited_remotely(calc):
    # CALL-7
    assert await asyncio.wait_for(calc.later("done"), 3) == "done"


async def test_a_coroutine_that_raises_remotely_raises(calc):
    with pytest.raises(Exception, match="too late"):
        await asyncio.wait_for(calc.fail_later("too late"), 3)


async def test_a_static_function_is_called_on_the_class(client):
    assert await client.call_static("Calc", "version") == "1.0"
    assert await client.call_static("Calc", "multiply", [6, 7]) == 42


async def test_a_static_function_needs_an_agent(start_client, agent):
    # as vrpc-js does: it waits for the class of nobody, and says so
    client = await start_client(knows=agent, timeout=1)
    with pytest.raises(TimeoutError) as failure:
        await client.call_static("Calc", "version")
    assert str(failure.value) == (
        'Connection to class "Calc" on agent "*" and domain "test" timed out'
        ' (> 1 s): no agent was named - pass "agent" with the call, or a default'
        " agent to the client"
    )
    assert await client.call_static("Calc", "version", agent=agent.name) == "1.0"


async def test_calls_made_together_get_their_own_answers(calc):
    results = await asyncio.gather(*(calc.echo(n) for n in range(100)))
    assert results == list(range(100))


async def test_two_clients_do_not_get_each_others_answers(start_client, agent):
    clients = [await start_client(knows=agent, agent=agent.name) for _ in range(2)]
    proxies = [await c.create("Calc", args=[n * 100]) for n, c in enumerate(clients)]
    results = await asyncio.gather(*(p.add(1) for p in proxies for _ in range(20)))
    assert results == list(range(1, 21)) + list(range(101, 121))


async def test_a_call_nobody_answers_times_out(start_client, agent):
    client = await start_client(knows=agent, timeout=1)
    started = asyncio.get_running_loop().time()
    with pytest.raises(TimeoutError):
        await client.call_static("Calc", "version", agent="nobody")
    assert 0.9 < asyncio.get_running_loop().time() - started < 3


async def test_a_request_names_context_function_sender_and_version(
    start_client, scripted
):
    # section 6.1
    client = await start_client(knows=scripted)
    call = asyncio.ensure_future(
        client.call_static("Thing", "work", [1, "two"], agent=scripted.name)
    )
    request = await scripted.request()
    assert request["a"] == [1, "two"]
    assert request["s"] == client.get_connection_id()
    assert request["v"] == CLIENT_PROTOCOL
    assert request["i"]
    scripted.answer(request, r="done")
    assert await call == "done"


async def test_every_request_has_an_id_of_its_own(start_client, scripted):
    # MSG-4
    client = await start_client(knows=scripted)
    calls = [
        asyncio.ensure_future(client.call_static("Thing", "work", agent=scripted.name))
        for _ in range(10)
    ]
    await scripted.request(count=10)
    assert len({request["i"] for request in scripted.requests()}) == 10
    for request in scripted.requests():
        scripted.answer(request, r=request["i"])
    assert len(set(await asyncio.gather(*calls))) == 10


async def test_an_error_object_is_raised_with_its_message(start_client, scripted):
    # MSG-7
    client = await start_client(knows=scripted)
    call = asyncio.ensure_future(
        client.call_static("Thing", "work", agent=scripted.name)
    )
    scripted.answer(await scripted.request(), e={"message": "no way", "cause": None})
    with pytest.raises(Exception, match="no way"):
        await call


async def test_an_error_that_is_a_plain_string_is_raised_as_well(
    start_client, scripted
):
    # MSG-7: agents of other languages and older ones send one
    client = await start_client(knows=scripted, timeout=2)
    client.on("error", lambda error: None)
    call = asyncio.ensure_future(
        client.call_static("Thing", "work", agent=scripted.name)
    )
    scripted.answer(await scripted.request(), e="plainly no")
    with pytest.raises(Exception, match="plainly no"):
        await call


async def test_a_promise_is_awaited_until_its_second_answer(start_client, scripted):
    # CALL-7
    client = await start_client(knows=scripted)
    call = asyncio.ensure_future(
        client.call_static("Thing", "work", agent=scripted.name)
    )
    request = await scripted.request()
    scripted.answer(request, r="__p__work-1")
    await asyncio.sleep(0.2)
    assert not call.done()
    scripted.answer({"s": request["s"], "i": "__p__work-1"}, r=42)
    assert await call == 42


async def test_a_promise_that_fails_raises(start_client, scripted):
    client = await start_client(knows=scripted)
    call = asyncio.ensure_future(
        client.call_static("Thing", "work", agent=scripted.name)
    )
    request = await scripted.request()
    scripted.answer(request, r="__p__work-2")
    scripted.answer({"s": request["s"], "i": "__p__work-2"}, e={"message": "later no"})
    with pytest.raises(Exception, match="later no"):
        await call


async def test_an_answer_nobody_waits_for_harms_nobody(start_client, scripted):
    client = await start_client(knows=scripted)
    scripted.answer({"s": client.get_connection_id(), "i": "unknown"}, r=1)
    call = asyncio.ensure_future(
        client.call_static("Thing", "work", agent=scripted.name)
    )
    scripted.answer(await scripted.request(), r="fine")
    assert await call == "fine"


@pytest.mark.parametrize(
    "payload", ["no json", "5", "[1]", '"text"', "null", "{}"], ids=repr
)
async def test_a_message_that_is_no_answer_harms_nobody(
    start_client, scripted, payload
):
    # TR-5
    client = await start_client(knows=scripted, timeout=2)
    client.on("error", lambda error: None)
    scripted.say(client.get_connection_id(), payload)
    scripted.say(f"{client.get_connection_id()}/s1", payload)
    call = asyncio.ensure_future(
        client.call_static("Thing", "work", agent=scripted.name)
    )
    scripted.answer(await scripted.request(), r="fine")
    assert await call == "fine"


async def test_a_client_serves_while_a_call_fails(calc):
    results = await asyncio.gather(
        calc.fail("one"),
        calc.echo(1),
        calc.fail("two"),
        calc.echo(2),
        return_exceptions=True,
    )
    assert [isinstance(result, Exception) for result in results] == [
        True,
        False,
        True,
        False,
    ]


async def test_a_client_of_another_program_is_served_as_well(client, connection, agent):
    # the same instance, called by a client and by hand
    calc = await client.create("Calc", instance="shared-by-two", args=[1])
    assert await calc.value() == 1
    assert await in_thread(connection.call, agent, "Calc/shared-by-two/add", [1]) == 2
    assert await calc.value() == 2
