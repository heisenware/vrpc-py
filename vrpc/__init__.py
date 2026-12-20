# vrpc/__init__.py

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
