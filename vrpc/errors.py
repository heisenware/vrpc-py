# vrpc/errors.py

"""What a call raises when its agent answered a failure"""

from __future__ import annotations

from typing import Any


class RemoteError(RuntimeError):
    """
    What a call raises when its agent answered a failure. Its text puts the
    call in front of what the agent said; `vrpc` holds both apart:
    {"agent", "context", "function", "message"}, `message` being the agent's
    words alone, and `cause` what the agent named as the cause, if anything.

    A call that failed for want of an answer raises something else: a
    TimeoutError, or a ConnectionError when the path its answer would travel
    broke. The type tells an answer from an outage, nobody reads it out of
    the text.
    """

    # the agent, the instance or class that was called, the function, and
    # what the agent said, without the call in front
    vrpc: dict[str, Any]
    # what the agent named as the cause, if anything
    cause: Any

    def __init__(
        self, error: str | dict[str, Any], agent: str, context: str, function: str
    ) -> None:
        # agents of other languages and older ones send a plain string
        # (MSG-7), others the message and its cause
        if isinstance(error, dict):
            message, cause = error.get("message"), error.get("cause")
        else:
            message, cause = error, None
        super().__init__(f"[vrpc {agent}-{context}-{function}]: {message}")
        self.vrpc = {
            "agent": agent,
            "context": context,
            "function": function,
            "message": message,
        }
        self.cause = cause
