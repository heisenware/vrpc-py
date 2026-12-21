# vrpc/__init__.py

"""
VRPC, Variadic Remote Procedure Calls: classes of a program are called from
other programs as if they were local, over MQTT.

    VrpcAdapter   registers the classes a program offers
    VrpcAgent     serves what is registered
    VrpcClient    calls what agents serve, wherever they run
    Registration  what an event function returns to say how it is undone
    RemoteError   what a call raises when its agent answered a failure

The shapes of what travels are in vrpc.types. The README has the examples.
"""

from ._version import __version__
from .adapter import VrpcAdapter
from .agent import VrpcAgent
from .client import VrpcClient
from .errors import RemoteError
from .nosideeffects import nosideeffects
from .registrations import Registration

# Explicitly define what is exposed when someone imports * from vrpc
__all__ = [
    "VrpcAdapter",
    "VrpcAgent",
    "VrpcClient",
    "Registration",
    "RemoteError",
    "nosideeffects",
    "__version__",
]
