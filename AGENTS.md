# vrpc-py

Python library on `asyncio` that makes existing Python code callable over MQTT
(the agent) and calls such code wherever it runs (the client). Public
repository: no customer names, hosts or internals in code, docs or commit
messages.

- `vrpc/adapter.py`: `VrpcAdapter`, which keeps what a program registers and
  calls it
- `vrpc/registrations.py`: the book of who listens to which event, and
  `Registration`, what an event function may return
- `vrpc/agent.py`: `VrpcAgent`, the MQTT side of the adapter
- `vrpc/client.py`: `VrpcClient` and the proxies it hands out
- `vrpc/_mqtt.py`: what agent and client share towards the broker - URLs, TLS,
  back-off, subscriptions
- `vrpc/_function_list.py`, `_pattern.py`, `_json.py`, `nosideeffects.py`,
  `errors.py`: the functions a class publishes, name patterns, what travels as
  JSON, what changes nothing, `RemoteError`
- `vrpc/__main__.py`: the program `vrpc-agent-py`

How the library is used is described in `README.md`. Start there when you want
to write an agent or a client rather than change the library.

## The protocol

vrpc-js is the reference implementation, its
[docs/spec/protocol.md](https://github.com/heisenware/vrpc-js/blob/master/docs/spec/protocol.md)
is the specification. This library speaks version 4 (`VRPC_PROTOCOL_VERSION` in
`agent.py` and `client.py`). Comments name the rules they follow (`AG-7`,
`CL-6`, `EV-5`): look them up there.

In doubt vrpc-js decides. Check every change of topics, messages, options,
events and error texts against its source (`vrpc/*.js`) and its tests, and
port its tests with its behavior. What differs is what Python gives another
name or another shape:

| vrpc-js | here |
| --- | --- |
| `callStatic`, `bestEffort` | `call_static`, `best_effort` |
| milliseconds | seconds |
| a promise | what can be awaited: a coroutine, a task, a future |
| `Symbol.dispose`, `using` | `close()`, `aclose()`, `with` |
| Node's `EventEmitter` | pyee's |
| the `log` option | the logger `vrpc` of `logging` |
| an `Error` with `vrpc` | `RemoteError`, `TimeoutError`, `ConnectionError`, `LookupError` |

A difference beyond that needs a reason Python itself gives, and a line in
`CHANGELOG.md`. Where vrpc-js itself looks wrong, do as it does and report it
there.

## asyncio

- The agent runs registered code in its event loop, one call next to the
  other. What a function returns to be awaited is answered once it is done.
- Nothing in the library blocks the loop: no `time.sleep`, no waiting on a
  thread.
- Callbacks and event handlers may be called from any thread; the adapter
  hands them to the loop.
- `serve()` and `connect()` keep their connection in one task. A broker that
  is away is tried again; nothing is sent before it took the subscriptions.
- The code runs on Python 3.11 and newer (`requires-python`).

## Tests

| Command | What it covers |
| --- | --- |
| `pytest` | every test below |
| `pytest tests/adapter` | registering, docstrings, calls: no broker, a second |
| `pytest tests/agent` | what an agent does on the wire, as a process and inside a program |
| `pytest tests/client` | the client with a real agent, an agent played by hand, a fake broker |
| `pytest tests/interop` | with the client and the agent of vrpc-js |
| `pytest tests/examples` | the Quick Start of the README runs as it is written |
| `mypy` | the type annotations of the package |
| `ruff format --check . && ruff check .` | the layout of the code, and mistakes a linter finds |

They need Docker or mosquitto for the broker, `openssl`, and Node.js for
`tests/interop` (its packages install themselves). `pip install -e ".[test]"`
brings the rest. CI runs the oldest and the newest supported Python.

`tests/harness.py` starts brokers and agents as processes and speaks plain
MQTT: tests check what is on the wire, and nothing in the harness imports the
library. `FakeBroker` shows what a peer sends to the broker itself, the
`Scripted` agent of `tests/client/conftest.py` answers what a test says.

- A test is named by the sentence it proves.
- A new feature needs a test that fails without it.
- Wait for what is to happen (`until`, `eventually`), not for time to pass.

## Style

- `ruff format .` lays the code out, and `ruff check .` looks for mistakes,
  not for opinions (`pyproject.toml` names the rules). CI checks both.
  Comments say why, not what.
- Every public class and function has a docstring and type annotations: the
  package is typed (`vrpc/py.typed`), and `mypy` stays clean. The shapes of
  what travels are in `vrpc/types.py`, named as vrpc-js names them in its
  `index.d.ts`.
- Errors say what was asked for and why it failed; their texts are those of
  vrpc-js.

## Releasing

1. The version in `pyproject.toml` and in `vrpc/_version.py`
2. `CHANGELOG.md`: what a user of the library notices, with the date
3. `pytest`, `mypy` and `ruff`, and CI green on master
4. `./release.sh` on master, from the activated virtual environment: it
   builds, uploads to PyPI, tags `v<version>` and pushes. The maintainer runs
   it.

Work happens on master. Commit only when the maintainer says so; pushing is
theirs.
