# Changelog

What a user of the library notices. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.0.0/).

## [3.1.0] - Dec 21 2026

This version speaks protocol 4, as
[vrpc-js](https://github.com/heisenware/vrpc-js) from 3.15.0 and vrpc-hpp
from 3.2.0 do, and behaves as vrpc-js 3.22.0 does wherever Python allows: the
same options, events, ids, error texts and command line. Agents and clients of
protocol 3 are served as before. Programs written for 3.0 need the changes
listed under "Changed" and "Removed".

### Added

- Events are shared: an event function is called once for all clients that
  subscribe to it with the same arguments, and each of them gets every event
  once. An event function may return a `Registration` that says how to undo
  the call, greets every new subscriber, tells when its source ended, and
  what subscribing answers
- Subscriptions are withdrawn by id (`client.unsubscribe`), listed and ended
  (`get_registrations`, `end_registration`), labelled
  (`set_subscriber_label`), and survive losses: a client declares them again
  when its agent or its own connection is back. New client events: `ended`,
  `lost`, `healed`, `undelivered`. A subscription whose declaration the
  agent answered with an error is none: nothing of it stays with the client
- A client tells when an agent or a class is taken back: `agentGone` for an
  agent that was unregistered, `classGone` for a class that is no longer
  offered, after `instanceGone` for its instances. Every connected client
  forgets what was taken back, as a client that connects later never hears
  of it
- An `{"emitter": ..., "event": ...}` contract in place of a handler: events
  are emitted on an event emitter of your own
- What a function returns to be awaited is answered once it is done: a
  coroutine, a task, a future, the future of a pool of threads. Callbacks and
  event handlers may be called from any thread, and a handler of a client
  may be a coroutine function
- `client.call_all(..., instances="line-*", agent="edge-*")` calls the
  instances a pattern or a list selects, on one agent or on several at once
- A class is offered in part: `register(..., include=[...])` or
  `exclude=[...]`, with `@nosideeffects`, `@create` and `@delete` standing
  for what they name
- A function declares that calling it changes nothing: `:nosideeffects:` in
  its docstring, or `meta` at registration. `VrpcClient(observes=True)` only
  observes. The functions of a pyee `EventEmitter` are declared so
- Docstrings say more: `:deprecated: <what to use>` (or `.. deprecated::`),
  `:private:` keeps a function inside, and a parameter typed as `Callable`
  or as a class with `__call__` tells how it is called
- `schema` at registration validates the first argument of a constructor
  against a JSON Schema and fills in its defaults (`pip install vrpc[schema]`)
- An instance that is deleted gives back what it holds: `aclose()`,
  `close()`, or as a `with` statement would end it
- Classes and instances a program registers, makes or deletes while its agent
  serves are offered and announced at once; `with agent.batch():` announces
  once what is made step by step
- Agents and clients come back when the broker was away, with a growing delay
  when it refuses them, and try subscriptions again that it refused. What an
  agent has to send while its broker is away follows once it is back
- An agent that was away asks the clients it watches whether they are still
  there (`presence_window`), and clears the class infos an earlier run left
  behind
- Brokers are reached with `mqtt`, `mqtts`, `ws` and `wss` URLs, which may
  name a login. `verify_broker=True` checks the certificate of a broker,
  `ca_file` trusts the certificates of a file (`--verify-broker`,
  `--ca-file` on the command line)
- `vrpc-agent-py -d <domain> -a <agent> -f adapter.py` serves what a file
  registers, as `vrpc-agent-js` does
- `vrpc.RemoteError`, raised by a call its agent answered with an error:
  `vrpc` holds agent, context, function and the agent's message, `cause` what
  the agent named as the cause
- Client: `get_connection_id`, `get_available_classes`,
  `get_available_instances`, `get_available_member_functions`,
  `get_available_static_functions`, `unregister_agent`,
  `update_credentials`, `reconnect_with_token`, `connect(keep_trying=True)`,
  the options `mqtt_client_id`, `observes`, `keepalive`, `verify_broker` and
  `ca_file`; proxies carry `vrpc_client_id`, `vrpc_connection_id` and
  `vrpc_proxy_id`
- Agent: the events `offline`, `reconnect` and `close`; `clientGone` tells
  the client id next to the connection id
- Adapter: the events `register`, `instanceNew`, `instanceGone` and
  `disposeFailed`, `once()` and `remove_all_listeners()`
- `vrpc.__version__`
- The package is typed: every public function is annotated, `vrpc.types`
  names the shapes of what the library takes and returns (`ClassInfo`,
  `Subscription`, `CallAllEntry`, `VrpcProxy` and others), and editors and
  type checkers use both

### Changed

- Python 3.11 or newer is needed, the versions Python itself still supports.
  On an older Python pip keeps installing 3.0.3. aiomqtt 2.5 or newer is
  needed as well: before, a client whose broker was gone could not be ended
- `agent.serve()` no longer raises when the broker cannot be reached: it
  keeps trying, and `offline`, `close`, `reconnect` and `error` tell.
  `end()` makes it return
- `client.connect()` returns once requests can be sent and what the broker
  retains of the agents has arrived. A broker that is not there is tried
  until `timeout`, then a `TimeoutError` is raised
- `client.get_client_id()` is the id of who uses the client, the same for all
  clients of one `identity`. The id of the connection, under which answers
  and events arrive, is `get_connection_id()`
- A proxy has the functions its class lists, and no other: a function that
  is not listed raises an `AttributeError` instead of being sent
- `proxy.vrpc_off(function_name)` takes the name of a function and withdraws
  what the client subscribed of it on the instance, at the agent as well
- A call fails with a `vrpc.RemoteError` when its agent answered an error,
  with a `TimeoutError` that says for what it waited, with a
  `ConnectionError` when its answer can no longer arrive, and with a
  `LookupError` for an instance that is not found. `create()`,
  `call_static()` and `call_all()` wait for a class that is not there yet
- `client.end()` ends the subscriptions of the client and removes the
  listeners of its events
- Only the functions a class info lists can be called, whatever the object
  behind an instance has; what an `EventEmitter` does to its own listeners
  (`emit`) is not among them
- An isolated instance serves the connection that created it and no other
- Instance names that are no topic level (`/`, `+`, `#`, `*`) or the name of
  a class are refused
- `call_all` answers `{"id", "val"}` or `{"id", "err": {"message"}}` per
  instance
- The class info lists static methods and class methods as static functions,
  the functions of instances as member functions, and the functions that make
  and delete instances, each in the order it was registered or made. The
  class info is published before a request to create or delete is answered
- The meta data names the default of a parameter `defaultValue`, and only
  where there is one
- A path given to `register()` or `add_plugin_path()` is meant from where
  the file is that names it; one that does not exist, or a plugin that
  cannot be loaded, raises
- An agent nobody named is called
  `<user>-<installation>@<host>-<platform>-py`, logs in as
  `<domain>/<agent>`, and has the MQTT client id an agent of vrpc-js of the
  same name has
- The command line takes the options of vrpc-js: `--bestEffort` and
  `--no-bestEffort`, `-v`/`--userVersion` for the version of your program,
  `--version` for that of the library. Messages are sent with QoS 0 by
  default, as by agents constructed in a program
- `VrpcAgent.from_commandline(domain=..., agent=...)` takes its defaults by
  name
- The default broker is `mqtts://broker.hivemq.com:8883`. TLS encrypts, and
  checks who the broker is only when told (`verify_broker`, `ca_file`)

### Fixed

- Coroutine functions were never answered
- A number JSON has no word for (NaN, infinity) is sent as `null`; any other
  result JSON cannot carry left the caller waiting, and is answered as an
  error
- An agent stopped with Ctrl-C stayed announced as online, and `end()` did
  not disconnect
- A client that left kept its listeners on the agent and was sent their
  events
- A message a client did not expect ended it: a payload that is no JSON
  object, an error that is a plain string, an exception in a callback of its
  user
- The will and the goodbye of a client were retained
- A token was ignored by the agent
- The meta data named `_empty` for types nobody gave, and documented a
  constructor without docstring with Python's own text
- A function of a class named `off` or `remove_listener` was not called

### Removed

- The decorator `Vrpc.public`, which nothing read
- The option `with_new` of `register()`, which meant nothing in Python
