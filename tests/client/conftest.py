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

    def __init__(self, connection, functions=("work",), v=PROTOCOL):
        self.name = unique("scripted")
        self.topic = f"{connection.domain}/{self.name}"
        self._connection = connection
        self._retained = [
            f"{self.topic}/__agentInfo__",
            f"{self.topic}/Thing/__classInfoConcise__",
        ]
        connection.subscribe(f"{self.topic}/#")
        info = {"status": "online", "hostname": "elsewhere", "version": "", "v": v}
        connection.publish(self._retained[0], info, retain=True)
        self.announce([], functions, v)

    def announce(self, instances, functions=("work",), v=PROTOCOL):
        info = {
            "className": "Thing",
            "instances": instances,
            "memberFunctions": list(functions),
            "staticFunctions": list(functions),
            "v": v,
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
