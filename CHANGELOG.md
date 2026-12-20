# Changelog

What a user of the library notices. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.0.0/).

## [3.1.0] - Dec 18 2026

This version speaks protocol 4, as
[vrpc-js](https://github.com/heisenware/vrpc-js) from 3.15.0 and vrpc-hpp
from 3.2.0 do. Agents and clients of protocol 3 are served as before.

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
  `lost`, `healed`, `undelivered`
- What a function returns to be awaited is answered once it is done: a
  coroutine, a task, a future, the future of a pool of threads. Callbacks and
  event handlers may be called from any thread
- `client.call_all(..., instances="line-*", agent="edge-*")` calls the
  instances a pattern or a list selects, on one agent or on several at once
- A class is offered in part: `register(..., include=[...])` or
  `exclude=[...]`, with `@nosideeffects`, `@create` and `@delete` standing
  for what they name
- A function declares that calling it changes nothing: `:nosideeffects:` in
  its docstring, or `meta` at registration. `VrpcClient(nosideeffects=True)`
  only observes
- `schema` at registration validates the first argument of a constructor
  against a JSON Schema and fills in its defaults (`pip install vrpc[schema]`)
- An instance that is deleted gives back what it holds: `aclose()`,
  `close()`, or as a `with` statement would end it
- Classes and instances a program registers, makes or deletes while its agent
  serves are offered and announced at once
- Agents and clients come back when the broker was away, with a growing delay
  when it refuses them, and try subscriptions again that it refused
- An agent that was away asks the clients it watches whether they are still
  there (`presence_window`), and clears the class infos an earlier run left
  behind
- Client: `get_connection_id`, `get_available_classes`,
  `get_available_instances`, `get_available_member_functions`,
  `get_available_static_functions`, `unregister_agent`,
  `update_credentials`, `reconnect_with_token`, `connect(keep_trying=True)`,
  the options `mqtt_client_id` and `nosideeffects`
- Agent: the events `offline` and `reconnect`, the command line option
  `--no-best-effort`

### Changed

- `agent.serve()` no longer raises when the broker cannot be reached: it
  keeps trying, and `offline`, `reconnect` and `error` tell. `end()` makes it
  return
- `client.connect()` returns once requests can be sent, and raises what kept
  it from connecting
- `client.get_client_id()` is the id of who uses the client, the same for all
  clients of one `identity`. The id of the connection, under which answers
  and events arrive, is `get_connection_id()`
- `proxy.vrpc_off()` withdraws at the agent as well, and returns something to
  await
- Only the functions a class info lists can be called, whatever the object
  behind an instance has; what an `EventEmitter` does to its own listeners
  (`emit`) is not among them
- An isolated instance serves the connection that created it and no other
- Instance names that are no topic level (`/`, `+`, `#`, `*`) or the name of
  a class are refused
- `call_all` answers `{"id", "val"}` or `{"id", "err": {"message"}}` per
  instance, without the fields that are not there
- The class info lists static methods and class methods as static functions,
  the functions of instances as member functions, and the functions that make
  and delete instances
- Agents started from the command line send with QoS 0 by default, as those
  constructed in a program do
- The default broker is `mqtts://broker.hivemq.com:8883`

### Fixed

- Coroutine functions were never answered
- A result JSON cannot carry left the caller waiting; it is answered as an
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

### Removed

- The decorator `Vrpc.public`, which nothing read
