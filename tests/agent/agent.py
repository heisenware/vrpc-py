"""
The agent the tests talk to: classes that show one thing each, served from the
command line as the program of a user would be.

Environment:
  TEST_CREATE           instances the program makes before it serves:
                        <class>:<instance>[,<class>:<instance>...]
  TEST_DISPOSE_TIMEOUT  how long an instance gets to give back what it holds
  TEST_PRESENCE_WINDOW  how long a connection gets to show that it is there
  TEST_LOG              the level to log at, to see what an agent does: DEBUG
"""

import asyncio
import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from pyee import EventEmitter

from vrpc import Registration, VrpcAdapter, VrpcAgent


class Calc:
    """Keeps a value. Its functions take and return what a call can carry."""

    def __init__(self, value=0):
        self._value = value

    def add(self, x):
        self._value += x
        return self._value

    def value(self):
        return self._value

    def echo(self, value):
        return value

    def collect(self, *values):
        return list(values)

    def defaults(self, a, b=2, c="three"):
        return [a, b, c]

    def nothing(self):
        pass

    def fail(self, message="broken"):
        raise RuntimeError(message)

    def unserializable(self):
        return {1, 2, 3}

    async def later(self, value, seconds=0.01):
        await asyncio.sleep(seconds)
        return value

    async def fail_later(self, message="broken later"):
        await asyncio.sleep(0.01)
        raise RuntimeError(message)

    def _hidden(self):
        return "hidden"

    @staticmethod
    def version():
        return "1.0"

    @staticmethod
    def multiply(a, b):
        return a * b

    @staticmethod
    async def multiply_later(a, b):
        await asyncio.sleep(0.01)
        return a * b

    @classmethod
    def name(cls):
        return cls.__name__


class Picky:
    """A class whose constructor does not take everything"""

    constructed = 0

    def __init__(self, size):
        if not isinstance(size, int) or size < 0:
            raise ValueError("size must not be negative")
        Picky.constructed += 1
        self._size = size

    def size(self):
        return self._size

    def fits(self, limit):
        if self._size > limit:
            raise ValueError("does not fit")
        return True

    @staticmethod
    def count():
        return Picky.constructed


class Caller:
    """Calls the functions it is given"""

    def call(self, callback, *args):
        callback(*args)

    def call_twice(self, callback):
        callback(1)
        callback(2)

    def call_both(self, first, second):
        first("first")
        second("second")

    def call_with_a_set(self, callback):
        callback({1, 2})

    def call_after(self, callback, value, seconds=0.05):
        asyncio.get_running_loop().call_later(seconds, callback, value)

    @staticmethod
    def call_static(callback, value):
        callback(value)


class Emitter(EventEmitter):
    """What a Python program has for events: an EventEmitter of pyee"""

    def __init__(self):
        super().__init__()

    def trigger(self, event, *args):
        self.emit(event, *args)

    def count(self, event):
        return len(self.listeners(event))


class Signal:
    """Keeps its listeners itself, under the names JavaScript uses"""

    def __init__(self):
        self._listeners = {}
        self._handlers = []

    def on(self, event, listener):
        self._listeners.setdefault(event, []).append(listener)

    def off(self, event, listener):
        if listener in self._listeners.get(event, []):
            self._listeners[event].remove(listener)

    def trigger(self, event, *args):
        for listener in list(self._listeners.get(event, [])):
            listener(*args)

    def count(self, event):
        return len(self._listeners.get(event, []))

    def on_value(self, handler):
        self._handlers.append(handler)

    def off_value(self, handler):
        if handler in self._handlers:
            self._handlers.remove(handler)

    def set_value(self, value):
        for handler in list(self._handlers):
            handler(value)

    def set_a_set(self):
        self.set_value({1, 2})

    def handlers(self):
        return len(self._handlers)


class Sensor:
    """
    Tells its readings to who registers for them, and says how to undo each
    registration: what an event function of protocol 4 does
    """

    listeners = []

    def __init__(self, reading=0):
        self._reading = reading
        self._handlers = []
        self._endings = []
        self._calls = 0
        self._released = 0

    def _register(self, handler, **more):
        self._calls += 1
        self._handlers.append(handler)

        def close():
            self._handlers.remove(handler)
            self._released += 1

        return Registration(close, **more)

    def on_reading(self, handler) -> Registration:
        """
        Calls back with every reading, beginning with the current one

        :param handler: called with the reading
        """
        ending = asyncio.get_running_loop().create_future()
        self._endings.append(ending)
        return self._register(
            handler, greet=lambda greeting: greeting(self._reading), ended=ending
        )

    def on_above(self, limit, handler) -> Registration:
        """Calls back with the readings above a limit, and answers what it does"""
        return self._register(
            lambda reading: reading > limit and handler(reading),
            value=f"above {limit}",
        )

    async def on_slow(self, handler, seconds=0.3) -> Registration:
        """Takes its time to register"""
        await asyncio.sleep(seconds)
        return self._register(handler, greet=lambda greeting: greeting(self._reading))

    async def on_broken(self, handler, message="no sensor"):
        await asyncio.sleep(0.2)
        raise RuntimeError(message)

    def on_grumpy(self, handler) -> Registration:
        """Fails to greet"""

        def greet(greeting):
            raise RuntimeError("no greeting today")

        return self._register(handler, greet=greet)

    def on_sticky(self, handler) -> Registration:
        """Fails to release"""
        self._calls += 1
        self._handlers.append(handler)

        def close():
            raise RuntimeError("cannot let go")

        return Registration(close)

    def on_both(self, on_reading, on_twice) -> Registration:
        """Takes two handlers: one for the reading, one for twice the reading"""
        self._calls += 1
        both = lambda reading: (on_reading(reading), on_twice(2 * reading))  # noqa: E731
        self._handlers.append(both)

        def greet(greet_reading, greet_twice):
            greet_reading(self._reading)
            greet_twice(2 * self._reading)

        return Registration(lambda: self._handlers.remove(both), greet=greet)

    def subscribe(self, handler):
        """Knows no way to take a handler back"""
        self._calls += 1
        self._handlers.append(handler)

    def read(self, reading):
        self._reading = reading
        for handler in list(self._handlers):
            handler(reading)

    def read_a_set(self):
        self.read({1, 2})

    def stats(self):
        return {
            "handlers": len(self._handlers),
            "calls": self._calls,
            "released": self._released,
        }

    def end(self, reason=None):
        for ending in self._endings:
            if not ending.done():
                ending.set_result(reason)

    def fail(self, message):
        for ending in self._endings:
            if not ending.done():
                ending.set_exception(RuntimeError(message))

    @staticmethod
    def on_any(handler) -> Registration:
        """An event function of the class itself"""
        Sensor.listeners.append(handler)
        return Registration(lambda: Sensor.listeners.remove(handler))

    @staticmethod
    def tell_all(value):
        for listener in list(Sensor.listeners):
            listener(value)
        return len(Sensor.listeners)


class Base:
    def inherited(self):
        return "base"

    def overridden(self):
        return "base"

    @staticmethod
    def inherited_static():
        return "base static"


class Derived(Base):
    def overridden(self):
        return "derived"

    def own(self):
        return "own"


class Documented:
    """A class whose docstrings describe it"""

    def __init__(self, name: str, size: int = 3):
        """
        Makes a thing

        :param name: what it is called
        :param size: how big it is
        """
        self._name = name
        self._size = size

    def resize(self, size: int) -> int:
        """
        Changes the size

        :param size: the new size
        :returns: the size it had
        """
        old, self._size = self._size, size
        return old

    def undocumented(self):
        return self._name


class Promises:
    """Returns what Python has for a promise: what is awaited for its result"""

    pool = ThreadPoolExecutor(max_workers=2)

    async def coroutine(self, value):
        await asyncio.sleep(0.01)
        return value

    def future(self, value):
        loop = asyncio.get_running_loop()
        future = loop.create_future()
        loop.call_later(0.01, future.set_result, value)
        return future

    def task(self, value):
        return asyncio.ensure_future(self.coroutine(value))

    def failing_future(self, message):
        loop = asyncio.get_running_loop()
        future = loop.create_future()
        loop.call_later(0.01, future.set_exception, RuntimeError(message))
        return future

    def cancelled_task(self):
        task = asyncio.ensure_future(asyncio.sleep(60))
        asyncio.get_running_loop().call_later(0.01, task.cancel)
        return task

    def thread(self, value):
        """What a pool of threads gives for work that would block"""
        return Promises.pool.submit(lambda: (time.sleep(0.01), value)[1])

    async def to_thread(self, seconds):
        """Work that blocks, done so that the agent serves meanwhile"""
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, time.sleep, seconds)
        return "done"

    def call_from_thread(self, callback, value):
        threading.Thread(target=callback, args=(value,)).start()

    def emit_from_thread(self, handler, value):
        threading.Thread(target=lambda: [handler(value), handler(value)]).start()


CLOSED = []


class Closed:
    """Holds something it gives back when it is closed"""

    def __init__(self, name):
        self._name = name

    def close(self):
        CLOSED.append(self._name)


class AsyncClosed:
    """Gives back what it holds, which takes a while"""

    def __init__(self, name, seconds=0.01):
        self._name = name
        self._seconds = seconds

    def name(self):
        return self._name

    async def aclose(self):
        await asyncio.sleep(self._seconds)
        CLOSED.append(self._name)


class Exited:
    """Something to use in a with statement"""

    def __init__(self, name):
        self._name = name

    def __enter__(self):
        return self

    def __exit__(self, *error):
        CLOSED.append(self._name)


class Broken:
    """Fails to give back what it holds"""

    def close(self):
        raise RuntimeError("cannot close")


class Late:
    """A class the program registers while its agent serves"""

    def __init__(self, value=0):
        self._value = value

    def value(self):
        return self._value

    @staticmethod
    def version():
        return "late"


class Gauge:
    """Says which of its functions change nothing"""

    def __init__(self, value=0):
        self._value = value

    def read(self):
        """
        The value

        :nosideeffects:
        """
        return self._value

    def reset(self):
        """Sets the value back"""
        self._value = 0

    @staticmethod
    def unit():
        """
        What the value is measured in

        :nosideeffects:
        """
        return "bar"


class Part:
    """A class of which a program offers a part"""

    def __init__(self, value=0):
        """
        Makes one

        :param value: what it holds
        """
        self._value = value

    def read(self):
        """
        What it holds

        :nosideeffects:
        """
        return self._value

    def write(self, value):
        """Changes what it holds"""
        self._value = value

    def reset(self):
        self._value = 0

    @staticmethod
    def unit():
        """
        What it is measured in

        :nosideeffects:
        """
        return "bar"

    @staticmethod
    def calibrate():
        return True


class Shown(Part):
    """Offers what a list names"""


class Kept(Part):
    """Offers all but what a list names"""


class Watched(Part):
    """Offers what changes nothing"""


class Slow:
    """Keeps the program busy"""

    def block(self, seconds):
        time.sleep(seconds)
        return "done"


class Program:
    """What the program of the agent does while the agent serves"""

    agent = None

    @staticmethod
    def create(class_name, instance, *args):
        Program.agent.create(class_name, instance, list(args))
        return True

    @staticmethod
    def make(class_name, instance, *args):
        """Makes an instance as a program does that knows no agent"""
        VrpcAdapter.create(class_name, instance, list(args))
        return True

    @staticmethod
    def register_instance(instance, value):
        VrpcAdapter.register_instance(Calc(value), "Calc", instance)
        return True

    @staticmethod
    def delete(instance):
        return VrpcAdapter.delete(instance)

    @staticmethod
    def register_late():
        VrpcAdapter.register(Late)
        return True

    @staticmethod
    def closed():
        return CLOSED

    @staticmethod
    def end(unregister=False):
        asyncio.ensure_future(Program.agent.end(unregister))
        return True


for klass in (
    Calc,
    Picky,
    Caller,
    Emitter,
    Signal,
    Sensor,
    Derived,
    Documented,
    Promises,
    Closed,
    AsyncClosed,
    Exited,
    Broken,
    Gauge,
    Slow,
    Program,
):
    VrpcAdapter.register(klass)

# classes offered in part (protocol, section 16.5)
VrpcAdapter.register(Shown, include=["read", "unit", "@createShared", "@delete"])
VrpcAdapter.register(Kept, exclude=["reset", "calibrate", "@createIsolated"])
VrpcAdapter.register(Watched, include=["@nosideeffects"])


if __name__ == "__main__":
    for entry in filter(None, os.environ.get("TEST_CREATE", "").split(",")):
        VrpcAdapter.create(*entry.split(":"))
    if "TEST_DISPOSE_TIMEOUT" in os.environ:
        VrpcAdapter.dispose_timeout = float(os.environ["TEST_DISPOSE_TIMEOUT"])
    if "TEST_LOG" in os.environ:
        logging.basicConfig(
            level=os.environ["TEST_LOG"],
            format="%(relativeCreated)d %(name)s %(message)s",
        )
    Program.agent = VrpcAgent.from_commandline()
    if "TEST_PRESENCE_WINDOW" in os.environ:
        Program.agent.presence_window = float(os.environ["TEST_PRESENCE_WINDOW"])
    asyncio.run(Program.agent.serve())
