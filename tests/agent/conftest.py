import asyncio
from contextlib import suppress

import aiomqtt
import pytest

from tests.harness import Elsewhere, unique
from vrpc import VrpcAgent


@pytest.fixture
async def serve(broker, start_fake_broker):
    """
    Serves agents in the loop of the test: serve(broker=<the shared one>,
    **options) returns the agent, the task that serves it and where it is
    for the harness. What needs an answer from it registers a class with
    the static function `sync` names first, one that answers at once.
    """
    tasks = []

    async def start(broker=broker, sync="Foo/version", **options):
        options.setdefault("agent", unique("embedded"))
        url = broker if isinstance(broker, str) else broker.url
        agent = VrpcAgent(broker=url, domain="test", **options)
        connected = asyncio.Event()
        agent.on("connect", connected.set)
        tasks.append(asyncio.create_task(agent.serve()))
        await asyncio.wait_for(connected.wait(), 5)
        return agent, tasks[-1], Elsewhere(agent.agent, sync=sync)

    yield start
    for task in tasks:
        task.cancel()
        with suppress(asyncio.CancelledError, aiomqtt.MqttError):
            await task
