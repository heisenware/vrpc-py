# vrpc/types.py

"""
The shapes of what the library takes and returns, for editors and type
checkers: `from vrpc.types import ClassInfo`. They are named as vrpc-js names
them in its type declarations. What they describe travels as JSON, so the
keys are spelled as the protocol spells them (`className`, not `class_name`).
"""

from __future__ import annotations

from typing import (
    Any,
    Awaitable,
    Callable,
    Literal,
    NotRequired,
    Protocol,
    TypedDict,
    Union,
)

# --- what a class tells about itself ---


class CallbackMeta(TypedDict):
    """How a parameter that is a function is called"""

    name: str
    description: NotRequired[str]
    params: list[ParamMeta]


class ParamMeta(TypedDict):
    """What a class says about one parameter of a function"""

    name: str
    optional: NotRequired[bool]
    description: NotRequired[str]
    type: NotRequired[str]
    defaultValue: NotRequired[Any]
    callback: NotRequired[CallbackMeta]


class ReturnMeta(TypedDict, total=False):
    """What a class says about what a function returns"""

    description: str
    type: str


class FunctionMeta(TypedDict, total=False):
    """What a class says about one of its functions, from its docstring"""

    description: str
    params: list[ParamMeta]
    ret: ReturnMeta | None
    # calling it changes nothing another caller could observe
    nosideeffects: bool
    # on its way out: what to use instead, or True
    deprecated: str | bool


MetaData = dict[str, FunctionMeta]
"""Meta data per function name; that of the constructor under `__createShared__`"""


class ClassInfo(TypedDict):
    """What an agent announces of a class"""

    className: str
    instances: list[str]
    memberFunctions: list[str]
    staticFunctions: list[str]
    # published for a client that asks for it (requires_schema)
    meta: NotRequired[MetaData]


class AgentInfo(TypedDict):
    """What a client has heard of an agent"""

    classes: dict[str, ClassInfo]
    status: NotRequired[Literal["online", "offline"]]
    hostname: NotRequired[str | None]
    version: NotRequired[str | None]
    # the agent's protocol version
    v: NotRequired[int | None]


SystemInformation = dict[str, AgentInfo]
"""All a client has heard, per agent"""


# --- calls ---


class ErrorInfo(TypedDict):
    """An error as it travels"""

    message: str
    cause: NotRequired[Any]


class CallAllEntry(TypedDict, total=False):
    """The answer of one instance to a call of all instances"""

    # the instance; absent when an agent failed as a whole and lists none
    id: str
    val: Any
    err: ErrorInfo
    # present when the call addressed several agents
    agent: str


# --- subscriptions ---

Handler = Callable[..., Any]
"""A function that is called back; one that is to be awaited is run"""


class EmitterContract(TypedDict):
    """Stands for a handler: events are emitted on an event emitter instead"""

    emitter: Any
    event: str


Subscriber = Union[Handler, EmitterContract]
"""A handler, or what stands for one"""


class SubscriptionInfo(TypedDict):
    """What a subscription is"""

    agent: str
    className: str
    # None for a subscription on the class itself, or on all its instances
    instance: str | None
    functionName: str
    event: str | None
    callAll: bool
    # the instances a subscription of all instances selects
    instances: NotRequired[str | list[str]]


class Subscription(SubscriptionInfo):
    """A subscription a client holds"""

    id: str
    # an agent of protocol 4 answered that it holds it
    confirmed: bool
    # its agent is offline: declared again once the agent is back
    lost: bool


class SubscriberInfo(TypedDict):
    """One who listens to a registration, as its agent lists it"""

    label: Any
    callAll: bool


class RegistrationInfo(TypedDict):
    """A registration as its agent lists it"""

    function: str
    args: list[Any]
    state: str
    subscriptions: list[SubscriberInfo]
    events: int
    rate: float


# --- where something happened: what events carry ---


class AgentWhere(TypedDict):
    domain: str
    agent: str


class ClassWhere(AgentWhere):
    className: str


# --- proxies ---


class VrpcProxy(Protocol):
    """
    What create() and get_instance() return: it stands for an instance
    elsewhere and has the member functions of its class, each to be awaited
    """

    # who uses the client the proxy is of, the same for all its connections
    vrpc_client_id: str
    # the connection the proxy belongs to
    vrpc_connection_id: str
    # the name of the instance the proxy stands for
    vrpc_instance_id: str
    # tells this proxy from every other
    vrpc_proxy_id: str

    async def vrpc_on(self, function_name: str, *args: Any) -> Any:
        """Calls a function as an event function, whatever its name"""
        ...

    async def vrpc_off(self, function_name: str) -> Any:
        """Withdraws what the client subscribed of a function on the instance"""
        ...

    def __getattr__(self, name: str) -> Callable[..., Awaitable[Any]]: ...
