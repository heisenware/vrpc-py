# VRPC Python

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![PyPI version](https://img.shields.io/pypi/v/vrpc.svg)](https://pypi.org/project/vrpc/)

**Stop writing API boilerplate.** VRPC (Virtual Remote Procedure Call) allows you to call Python, Node.js, C++, and Arduino classes across any network as if they were local objects. Perfect for microservices, exposing machine learning models, and directly driving React frontends—without the need for REST, GraphQL, or WebSocket boilerplate.

This repository provides both the **Agent** (to expose your Python code) and the **Client** (to seamlessly control remote code from your Python scripts or Jupyter notebooks).

---

## Why VRPC for Python?

- **Zero Boilerplate:** No Flask routers, no Pydantic schemas, and no payload parsing. Just register your standard Python class, and VRPC instantly makes its methods remotely callable.
- **Native Event Proxies:** Don't just fetch data—stream it. VRPC transparently proxies Python callbacks across the network. When your data-science script completes a batch or emits a progress update, your React UI updates instantly.
- **MQTT-Powered NAT Traversal:** Built on top of robust MQTT, agents make outbound connections to your broker. No CORS headaches, no complex reverse proxies, and perfect resilience on unstable networks.
- **Perfect for AI & Data Science:** Expose heavy Pandas processing or PyTorch inference models running on a GPU cluster, and control them directly from a lightweight web server or frontend.

## Installation

Install VRPC via pip:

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
`await asyncio.to_thread(crunch, data)` (before Python 3.9
`loop.run_in_executor(None, crunch, data)`). Whatever a function returns to
be awaited - a coroutine, a task, a future - reaches the caller once it is
done.

### Declare what changes nothing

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

## The VRPC Ecosystem

Write your performance-critical code in **C++**, your data-science scripts in **Python**, your business logic in **Node.js**, and your IoT firmware on **Arduino**. Call them all identically.

- [VRPC for Node.js / Browser](https://github.com/heisenware/vrpc-js)
- [VRPC for C++](https://github.com/heisenware/vrpc-cpp)
- [VRPC for Arduino / ESP32](https://github.com/heisenware/vrpc-arduino)
- [VRPC for React](https://github.com/heisenware/vrpc-react)

## Documentation

For detailed API references, advanced schema validation, and architecture overviews, please visit our official documentation at **[vrpc.io/docs](https://vrpc.io/docs)**.

## Contributing

Contributions are welcome! Whether it's reporting a bug, proposing a new feature, or submitting a pull request, we'd love your help to make VRPC even better. Please read our [Contributing Guidelines](CONTRIBUTING.md) to get started.

## License

VRPC is released under the [MIT License](LICENSE).
