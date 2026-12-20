import asyncio
from contextlib import suppress

import pytest

from tests import harness
from tests.harness import Agent, Broker, Connection, FakeBroker, eventually
from vrpc import VrpcAdapter, VrpcClient


@pytest.fixture(scope="session", autouse=True)
def nothing_left_running():
    yield
    harness.end_all()


@pytest.fixture(scope="session")
def broker():
    """A broker for all tests that do not harm it; anybody may in"""
    broker = Broker.start_new()
    yield broker
    broker.end()


@pytest.fixture
def start_broker():
    """Starts brokers of the test's own: start_broker(users=None)"""
    started = []

    def start(**options):
        started.append(Broker.start_new(**options))
        return started[-1]

    yield start
    for it in started:
        it.end()


@pytest.fixture
def start_fake_broker():
    """Starts fake brokers: start_fake_broker(is_patient=False, is_mute=False, code=0)"""
    started = []

    def start(**options):
        started.append(FakeBroker(**options))
        return started[-1]

    yield start
    for it in started:
        it.end()


def _connect(broker, started, **options):
    started.append(Connection(broker, **options))
    return started[-1]


@pytest.fixture
def connect(broker):
    """Opens connections: connect(broker=<the shared one>, **options)"""
    started = []
    yield lambda other=None, **options: _connect(other or broker, started, **options)
    for it in started:
        it.end()


@pytest.fixture
def connection(connect):
    return connect()


@pytest.fixture
def other(connect):
    """A second connection, which is somebody else"""
    return connect()


@pytest.fixture(scope="module")
def agent(broker):
    """An agent all tests of a module share: they use names of their own"""
    agent = Agent(broker)
    watcher = Connection(broker)
    try:
        watcher.ready(agent)
    finally:
        watcher.end()
    yield agent
    agent.end()


@pytest.fixture
def start_agent(broker, connect):
    """
    Starts agents of the test's own: start_agent(*args, broker=<the shared
    one>, is_ready=True, **options), see harness.Agent
    """
    started = []

    def start(*args, broker=broker, is_ready=True, **options):
        started.append(Agent(broker, args, **options))
        if is_ready:
            connect(broker).ready(started[-1])
        return started[-1]

    yield start
    for it in started:
        it.end()


@pytest.fixture
def clean_adapter():
    """For tests that use the library in their own process: nothing is registered"""

    def clean():
        VrpcAdapter._function_registry.clear()
        VrpcAdapter._instances.clear()
        VrpcAdapter._registrations.clear()
        VrpcAdapter._callback = None
        VrpcAdapter._emitter.remove_all_listeners()

    clean()
    yield
    clean()


@pytest.fixture
async def start_client(broker, start_fake_broker):
    """
    Connects clients of the library: start_client(broker=<the shared one>,
    knows=None, **options). It returns once the broker took the client's
    subscriptions, and the client has heard of the agent it is to know.
    """
    # (start_fake_broker: a fake broker outlives the clients that say goodbye
    # to it)
    started = []

    async def start(broker=broker, knows=None, **options):
        options.setdefault("domain", "test")
        client = VrpcClient(broker=broker.url, **options)
        started.append(client)
        connected = asyncio.Event()
        client.on("connect", connected.set)
        await client.connect()
        await asyncio.wait_for(connected.wait(), 5)
        if knows:
            await eventually(
                lambda: knows.name in client.get_available_agents(),
                f"the client to hear of {knows.name}",
            )
        return client

    yield start
    for client in started:
        # a client that failed its test may fail to end as well
        with suppress(Exception):
            await client.end()
