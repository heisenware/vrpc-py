import pytest

from tests.harness import PROTOCOL, eventually, unique


@pytest.fixture
async def client(start_client, agent):
    """A client that knows the agent of the module, and is its default"""
    return await start_client(knows=agent, agent=agent.name)


class Scripted:
    """
    An agent played by hand in plain MQTT: it announces a class, and answers
    what and how the test says
    """

    def __init__(
        self, connection, functions=("work",), v=PROTOCOL, instances=(), statics=None
    ):
        """
        :param functions: what its class Thing lists, for instances and, if
            not said otherwise, for the class
        :param v: the protocol version it claims to speak
        """
        self.name = unique("scripted")
        self.topic = f"{connection.domain}/{self.name}"
        self.v = v
        self._connection = connection
        self._functions = (
            list(functions),
            list(functions if statics is None else statics),
        )
        self._retained = [
            f"{self.topic}/__agentInfo__",
            f"{self.topic}/Thing/__classInfoConcise__",
        ]
        connection.subscribe(f"{self.topic}/#")
        self.announce(list(instances))
        self.status("online")

    def status(self, status, retain=True):
        info = {"status": status, "hostname": "elsewhere", "version": "", "v": self.v}
        self._connection.publish(self._retained[0], info, retain=retain)

    def announce(self, instances):
        info = {
            "className": "Thing",
            "instances": instances,
            "memberFunctions": self._functions[0],
            "staticFunctions": self._functions[1],
            "v": self.v,
        }
        self._connection.publish(self._retained[1], info, retain=True)

    def requests(self, target="__static__/work"):
        """The requests that arrived for <instance>/<function>, oldest first"""
        topic = f"{self.topic}/Thing/{target}"
        return [message["json"] for message in self._connection.on(topic)]

    async def request(self, target="__static__/work", count=1):
        """The latest request once that many arrived"""
        await eventually(lambda: len(self.requests(target)) >= count, "a request")
        return self.requests(target)[count - 1]

    def answer(self, request, **fields):
        self._connection.publish(request["s"], {"i": request["i"], **fields})

    def say(self, topic, payload):
        self._connection.publish(topic, payload)

    def end(self):
        for topic in self._retained:
            self._connection.publish(topic, "", retain=True)


@pytest.fixture
def scripted(connection):
    agent = Scripted(connection)
    yield agent
    agent.end()


@pytest.fixture
def start_scripted(connection):
    """Plays agents by hand: start_scripted(**options), see Scripted"""
    started = []

    def start(**options):
        started.append(Scripted(connection, **options))
        return started[-1]

    yield start
    for agent in started:
        agent.end()
