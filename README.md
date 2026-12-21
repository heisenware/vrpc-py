# VRPC Python

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![PyPI version](https://img.shields.io/pypi/v/vrpc.svg)](https://pypi.org/project/vrpc/)
[![CI](https://github.com/heisenware/vrpc-py/actions/workflows/ci.yml/badge.svg)](https://github.com/heisenware/vrpc-py/actions/workflows/ci.yml)

**Stop writing API boilerplate.** VRPC (Variadic Remote Procedure Calls) allows you to call Python, Node.js, C++, and Arduino classes across any network as if they were local objects. Perfect for microservices, exposing machine learning models, and directly driving React frontends—without the need for REST, GraphQL, or WebSocket boilerplate.

This repository provides both the **Agent** (to expose your Python code) and the **Client** (to seamlessly control remote code from your Python scripts or Jupyter notebooks).

---

## Why VRPC for Python?

- **Zero Boilerplate:** No Flask routers, no Pydantic schemas, and no payload parsing. Just register your standard Python class, and VRPC instantly makes its methods remotely callable.
- **Native Event Proxies:** Don't just fetch data—stream it. VRPC transparently proxies Python callbacks across the network. When your data-science script completes a batch or emits a progress update, your React UI updates instantly.
- **MQTT-Powered NAT Traversal:** Built on top of robust MQTT, agents make outbound connections to your broker. No CORS headaches, no complex reverse proxies, and perfect resilience on unstable networks.
- **Perfect for AI & Data Science:** Expose heavy Pandas processing or PyTorch inference models running on a GPU cluster, and control them directly from a lightweight web server or frontend.

## Installation

Install VRPC via pip, with Python 3.11 or newer:

```bash
pip install vrpc
```

## Quick Start

With VRPC, making a Python class remotely accessible requires almost zero API code.

### 1. Write and Expose your Python Class (Agent)

```python
# backend.py
import asyncio

from vrpc import VrpcAdapter, VrpcAgent


class DataProcessor:
    def __init__(self, dataset_name):
        self.dataset_name = dataset_name
        self._listeners = []

    def on_progress(self, listener):
        # VRPC seamlessly proxies this listener over the network!
        self._listeners.append(listener)

    async def process_data(self, factor):
        print(f"Processing {self.dataset_name} with factor {factor}...")
        for percent in range(20, 101, 20):
            await asyncio.sleep(0.5)  # Simulate heavy work
            for listener in self._listeners:
                listener(percent)
        return [x * factor for x in range(5)]


# 1. Register the class
VrpcAdapter.register(DataProcessor)


# 2. Start the Agent
async def main():
    agent = VrpcAgent(
        domain="my_domain",
        agent="python_backend",
        broker="mqtts://broker.hivemq.com:8883",
    )
    agent.on("connect", lambda: print("Python Backend is online!"))
    await agent.serve()


if __name__ == "__main__":
    asyncio.run(main())
```

The agent runs your code in its `asyncio` event loop, one call next to the
other. A function that takes time is a coroutine and awaits what it waits
for - `await asyncio.sleep(0.5)`, never `time.sleep(0.5)`, which would keep
the whole agent waiting. Work that really blocks, like a heavy computation or
a library that knows no `asyncio`, goes to a thread:
`await asyncio.to_thread(crunch, data)`. Whatever a function returns to be
awaited - a coroutine, a task, a future - reaches the caller once it is done.

### 2. Control it from Anywhere (e.g., Python / Node.js / React)

Once your Python agent is running, you can interact with it transparently from any VRPC client. Here is how you would call it from another Python script:

```python
# client.py
import asyncio

from vrpc import VrpcClient


async def main():
    client = VrpcClient(
        domain="my_domain",
        broker="mqtts://broker.hivemq.com:8883",
    )
    await client.connect()

    # Create a remote instance of your Python class
    processor = await client.create(
        agent="python_backend",
        class_name="DataProcessor",
        args=["sales_data_2026"],
    )

    # Listen to remote callbacks across the network!
    def handle_progress(percent):
        print(f"Remote progress: {percent}%")

    await processor.on_progress(handle_progress)

    # Call functions natively
    result = await processor.process_data(42)
    print(f"Processing complete. Result: {result}")

    await client.end()


if __name__ == "__main__":
    asyncio.run(main())
```

## Writing the Code You Offer

Any class works as it is. A few conventions make it work better.

### Functions that call back again and again

A function that takes a handler and calls it with every event is an *event
function*. However many clients subscribe to it with the same arguments, the
agent calls it once and hands each event to all of them. Return a
`Registration` to say how the call is undone when the last one left, and what
a newcomer should get at once:

```python
from vrpc import Registration


class Sensor:
    def on_reading(self, handler) -> Registration:
        """Calls back with every reading, beginning with the current one"""
        self._emitter.on("reading", handler)
        return Registration(
            lambda: self._emitter.remove_listener("reading", handler),
            greet=lambda greeting: greeting(self._reading),
        )
```

Anything that can be closed is a registration as well: an object with
`close()` or `aclose()`, an `ExitStack`. A class that is a
[pyee](https://pyee.readthedocs.io) `EventEmitter` needs none of this: its
`on(event, handler)` is an event function, and the agent takes its listeners
back itself. Without a registration the agent looks for the twin of an
`on_<name>` function, `off_<name>`, and calls it with the same arguments.

Clients take a function for an event function when it is declared to return
a `Registration`, when its name begins with `on_`, `notify`, `monitor` or
`signal`, and when it is the `on` of an event emitter.

A registration can do more: `ended` is something to await whose result ends
the registration for everybody, with a reason, and `value` is what
subscribing answers instead of `True`.

A function passed to any other function is called back once.

### Giving back what an instance holds

When an instance is deleted, by a request or because the client it was
isolated to is gone, the agent closes it: `aclose()` is awaited, else
`close()` is called, else the instance ends as a `with` statement would end
it.

### Declaring what changes nothing

A function whose call changes nothing another caller, a device or storage
could observe - no instance state, no stored record, no device output, no
message to others - says so with a `:nosideeffects:` field in its
docstring (JSDoc's `@nosideeffects` in vrpc-js):

```python
def read_progress(self):
    """
    How far the processing is.

    :nosideeffects:
    :returns: percent done
    """
    return self.progress
```

The class info then carries `"nosideeffects": true` for the function, and a
broker that reads it can let a connection call such functions and nothing
else. A function without the field counts as having side effects. For code
whose docstrings you cannot change, declare at registration:
`VrpcAdapter.register(Vendor, meta={"read": {"nosideeffects": True}})`.
`nosideeffects(class_info, function_name)`, exported by `vrpc`, answers the
question for any function of a class info.

### Offering a class in part

```python
# these functions, and nothing else - not even making instances by request
VrpcAdapter.register(Vendor, include=["read", "unit"])
# everything that is declared free of side effects
VrpcAdapter.register(Vendor, include=["@nosideeffects"])
# all but these; "@create" and "@delete" stand for making and deleting instances
VrpcAdapter.register(Vendor, exclude=["reset", "@delete"])
```

What a class does not offer cannot be reached, whatever the object behind it
has. Functions whose name begins with an underscore are not offered, nor is
one whose docstring has a `:private:` field.

`schema` takes a JSON Schema that the first argument of the constructor is
validated against, and whose defaults it gets (`pip install vrpc[schema]`).

### What the docstrings tell

Clients that ask for it get the documentation of a class: description,
parameters (with types and defaults from the signature) and what is
returned, from docstrings in reST, Google or NumPy style. Three fields say
more:

```python
def read(self, handler: Callable[[float], None], unit="bar"):
    """
    Reads the pressure

    :param handler: is called with the reading
    :param unit: what to read it in
    :nosideeffects:
    :deprecated: use on_reading() instead
    """
```

`:private:` keeps a function to the program.

### Registering by path, and what a program made itself

```python
VrpcAdapter.register("drivers/Pump")  # the class Pump of drivers/Pump.py
VrpcAdapter.add_plugin_path("plugins")  # every file there registers itself
VrpcAdapter.register_instance(pump, "Pump", "main-pump")  # an object you made
```

A path is meant from where the file is that names it. No request makes or
deletes instances of a class that is known only through
`register_instance()`.

## The Agent

```python
agent = VrpcAgent(
    domain="my_domain",
    agent="python_backend",
    broker="mqtts://broker.hivemq.com:8883",  # mqtt, mqtts, ws or wss
    username=None,  # with a password, or
    token=None,  # a token to log in with
    version="",  # of your program, as clients see it
    best_effort=True,  # MQTT QoS 0; False for QoS 1
    verify_broker=False,  # True: the broker needs a trusted certificate
    ca_file=None,  # trust the certificates of this file (PEM) instead
)
await agent.serve()
```

`serve()` returns when `end()` is called. A broker that is not there, or goes
away, is tried again and again; instances and subscriptions stay meanwhile,
and what the agent has to send follows once the broker is back. An agent
that ends says that it is offline, and so does one whose program is
interrupted.

With `mqtts` and `wss` the connection is encrypted, but nobody checks who it
goes to unless `verify_broker` or `ca_file` say so - as in vrpc-js and
vrpc-hpp.

| Event | Meaning |
| --- | --- |
| `connect` | the agent serves |
| `offline` | the broker is away; once for an outage |
| `close`, `reconnect` | a connection ended or could not be made; the agent tries again |
| `error` (exception) | what kept the agent from its broker; subscriptions the broker refused |
| `clientGone` (connection id, info) | a client left that held something here; `info["clientId"]` names whose connection it was |
| `end` | the agent was ended |

What happens is logged under the name `vrpc` with Python's `logging`.

Classes and instances your program registers, makes or deletes while the
agent serves are offered and announced at once: `VrpcAdapter.register()`,
`register_instance()`, `create()`, `delete()`. Work that makes many instances
step by step announces them once:

```python
with agent.batch():
    async for record in records:
        agent.create("Sensor", record.name, record.args)
```

`VrpcAgent.from_commandline()` reads the options from the command line, which
are those of vrpc-js (`--help` lists them). And without a program of your
own, `vrpc-agent-py` serves what a file registers:

```bash
vrpc-agent-py -d my_domain -a python_backend -f adapter.py
```

## The Client

```python
client = VrpcClient(domain="my_domain", broker="mqtts://broker.hivemq.com:8883")
await client.connect()

# instances: shared with everybody, or the client's alone and gone with it
shared = await client.create("Sensor", instance="kitchen", agent="python_backend")
mine = await client.create("Sensor", agent="python_backend", is_isolated=True)
again = await client.get_instance("kitchen")
await client.delete("kitchen")

# functions of the class itself, and of many instances at once
unit = await client.call_static("Sensor", "unit", agent="python_backend")
readings = await client.call_all("Sensor", "read", agent="python_backend")
lines = await client.call_all("Sensor", "read", agent="edge-*", instances="line-*")
```

`call_all` returns one entry per instance, `{"id": ..., "val": ...}` or
`{"id": ..., "err": {"message": ...}}`. `instances` selects by name, `*`
standing for any run of characters; `agent` may be a pattern or a list as
well, and every entry names its agent then.

A proxy has the functions its class lists, each to be awaited. A call that
its agent answers with an error raises a `vrpc.RemoteError`, whose `vrpc`
holds the agent's own words; one that gets no answer raises a `TimeoutError`
that says what the client waited for, and a `ConnectionError` when the answer
can no longer arrive.

A function passed to an event function is a subscription. It stays until it
is withdrawn, survives the loss of the connection, and is declared again when
its agent comes back:

```python
await sensor.on_reading(show)  # subscribes
await client.unsubscribe(show)  # withdraws all that show subscribed, as does:
await sensor.vrpc_off("on_reading")  # all of that function on this instance
client.get_subscriptions()  # what is subscribed, and whether it is lost
```

The remover of a class, where it has one (`off_reading`, an emitter's
`remove_listener`), withdraws as well. Instead of a function, an
`{"emitter": my_emitter, "event": "reading"}` contract has the events
emitted on an event emitter of yours. A handler may be a coroutine function.

| Event | Meaning |
| --- | --- |
| `agent`, `class` (info) | an agent announced itself, or what a class offers |
| `agentGone`, `classGone` (where) | an agent was unregistered, or a class is no longer offered |
| `instanceNew`, `instanceGone` (names, where) | shared instances came or went |
| `ended` (id, reason, by, info) | what a subscription listened to ended |
| `lost` (id, reason, info) | a subscription is lost with its agent, its class or its instance |
| `healed` (id, info) | a lost subscription is back |
| `undelivered` (id, error, info) | an event or a callback could not be sent |
| `connect`, `offline`, `close`, `reconnect`, `error`, `end` | the connection |

`connect()` returns once requests can be sent; what the broker retains of the
agents that are there has arrived by then. A broker that is not there is
tried until `timeout` (12 seconds), then `connect()` raises a `TimeoutError`;
with `connect(keep_trying=True)` the client goes on trying after that.
`end()` ends the client: its subscriptions are over, `close` and `end` are
its last events, and the listeners of its events are removed.

`get_available_agents()`, `get_available_classes()`,
`get_available_instances()`, `get_available_member_functions()` and
`get_available_static_functions()` tell what the client has heard of.
A client created with `observes=True` only observes: it sends no request
for a function that is not declared free of side effects.

## The Protocol

This library speaks version 4 of the VRPC protocol, which
[vrpc-js](https://github.com/heisenware/vrpc-js), the reference
implementation, specifies in
[docs/spec/protocol.md](https://github.com/heisenware/vrpc-js/blob/master/docs/spec/protocol.md).
Agents and clients of version 3 are served as before.

Where Python allows, this library behaves as vrpc-js 3.22.0 does: the same
options, events, ids, error texts and command line, under the names Python
gives them (`call_static` for `callStatic`, seconds for milliseconds, `with`
for `using`). An agent of either language takes over from one of the other
under the same name.

## The VRPC Ecosystem

Write your performance-critical code in **C++**, your data-science scripts in **Python**, your business logic in **Node.js**, and your IoT firmware on **Arduino**. Call them all identically.

- [vrpc-js](https://github.com/heisenware/vrpc-js) - Node.js and the browser, the reference implementation
- [vrpc-hpp](https://github.com/heisenware/vrpc-hpp) - C++
- [vrpc-arduino](https://github.com/heisenware/vrpc-arduino) - Arduino and ESP32
- [vrpc-react](https://github.com/heisenware/vrpc-react) - React hooks

## Documentation

This README is the documentation of the Python library, and every public
class and function says what it does: `help(vrpc.VrpcClient)`. The package
is typed, so editors and type checkers know its signatures.

How VRPC works as a whole - concepts, securing a deployment, the protocol -
is described at **[vrpc.io/docs](https://vrpc.io/docs)**, with the examples
in JavaScript. For AI assistants, [llms.txt](https://vrpc.io/llms.txt) is the
index of those pages, and [AGENTS.md](AGENTS.md) describes this repository.

## Contributing and security

Bug reports and small fixes are welcome; see [CONTRIBUTING.md](CONTRIBUTING.md)
and the [code of conduct](CODE_OF_CONDUCT.md). Report security issues
privately, as described in [SECURITY.md](SECURITY.md).

To run the tests you need Docker or mosquitto for the broker, and Node.js for
the tests against vrpc-js:

```bash
pip install -e ".[test]"
pytest
```

## License

[MIT](LICENSE)
