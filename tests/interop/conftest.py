"""
The other side of these tests is vrpc-js, the reference implementation: its
agent (agent.js) for the Python client, its client (client.js) for the Python
agent. They need Node.js, and npm the first time.
"""

import itertools
import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from tests.harness import Agent, Connection, Process, until

HERE = Path(__file__).resolve().parent


class JavaScriptError(Exception):
    """What the JavaScript client rejected with"""


class JavaScriptClient:
    """The client of vrpc-js, told what to do line by line, see client.js"""

    def __init__(self, broker, **options):
        self._process = Process(["node", HERE / "client.js"], cwd=HERE)
        self._ids = itertools.count(1)
        options = {"domain": "test", "broker": broker.url, "timeout": 3000, **options}
        self.do("connect", options=options)

    def _said(self):
        said = []
        for line in self._process.log.splitlines():
            if line.startswith("{"):
                try:
                    said.append(json.loads(line))
                except ValueError:
                    pass
        return said

    def do(self, op, timeout=10.0, **fields):
        """Has the client do something, and returns what came of it"""
        id = next(self._ids)
        self._process.tell(json.dumps({"id": id, "op": op, **fields}))

        def answered():
            if not self._process.is_running:
                raise AssertionError(f"The client ended:\n{self._process.log}")
            return next((said for said in self._said() if said.get("id") == id), None)

        answer = until(answered, f"the JavaScript client to {op}", timeout)
        if "error" in answer:
            raise JavaScriptError(answer["error"])
        return answer["result"]

    def call(self, instance, function, *args):
        return self.do("call", instance=instance, function=function, args=list(args))

    def called(self, name):
        """What the function of that name was called with, oldest first"""
        return [said["args"] for said in self._said() if said.get("called") == name]

    def end(self):
        if self._process.is_running:
            try:
                self.do("end", timeout=5)
            except AssertionError:
                pass
        self._process.end()


@pytest.fixture(scope="session")
def javascript():
    """Node.js, and vrpc-js as package-lock.json names it"""
    if not shutil.which("node") or not shutil.which("npm"):
        if os.environ.get("CI"):
            pytest.fail("These tests need Node.js and npm")
        pytest.skip("These tests need Node.js and npm")
    installed = HERE / "node_modules" / ".package-lock.json"
    wanted = HERE / "package-lock.json"
    if not installed.exists() or installed.stat().st_mtime < wanted.stat().st_mtime:
        done = subprocess.run(
            ["npm", "ci", "--no-audit", "--no-fund"],
            cwd=HERE,
            capture_output=True,
            text=True,
        )
        if done.returncode:
            pytest.fail(f"npm ci failed:\n{done.stdout}{done.stderr}")


@pytest.fixture(scope="module")
def js_agent(broker, javascript):
    """An agent of vrpc-js all tests of a module share"""
    agent = Agent(broker, program=HERE / "agent.js", interpreter="node")
    watcher = Connection(broker)
    try:
        watcher.ready(agent)
    finally:
        watcher.end()
    yield agent
    agent.end()


@pytest.fixture
def start_js_client(broker, javascript):
    """Starts clients of vrpc-js: start_js_client(**options)"""
    started = []

    def start(**options):
        started.append(JavaScriptClient(broker, **options))
        return started[-1]

    yield start
    for client in started:
        client.end()


@pytest.fixture(scope="module")
def js(broker, javascript):
    """A client of vrpc-js all tests of a module share"""
    client = JavaScriptClient(broker)
    yield client
    client.end()
