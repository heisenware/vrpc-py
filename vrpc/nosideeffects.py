# vrpc/nosideeffects.py

# The protocol's own functions answer for themselves (protocol, section
# 16.3): a class neither lists all of them nor declares them
_PROTOCOL = {
    # the caller's own subscriptions, and a listing
    "__unsubscribe__": True,
    "__registrations__": True,
    # instance lifecycle, and an end every subscriber is told of
    "__createShared__": False,
    "__createIsolated__": False,
    "__delete__": False,
    "__end__": False,
    # fan-outs carry the function they call in the payload, out of a
    # topic-reading broker's sight
    "__callAll__": False,
    "__callMatching__": False,
}


def nosideeffects(class_info, function_name):
    """
    Whether a function's class declares it free of side effects: calling
    it changes nothing another caller, a device or storage could observe
    afterwards. The protocol's own functions answer by the protocol, every
    other function by `nosideeffects` in its meta data. A function the
    class does not list, or does not declare, has side effects. A name an
    agent lists overloads of (`<function>-<type>:<type>`, section 16.2) is
    free of side effects only when every overload is declared.

    :param class_info: the class info as published on `__classInfo__`
        (with `meta`): {"memberFunctions", "staticFunctions", "meta"}
    :param function_name: the function
    :returns: True when the function is declared free of side effects
    :nosideeffects:
    """
    if not class_info or not isinstance(function_name, str):
        return False
    if function_name in _PROTOCOL:
        return _PROTOCOL[function_name]
    # a listed name before its first `-` is the function (section 16.2)
    listed = [
        name
        for name in (class_info.get("memberFunctions") or [])
        + (class_info.get("staticFunctions") or [])
        if name.split("-")[0] == function_name
    ]
    if not listed:
        return False
    meta = class_info.get("meta") or {}
    return all(
        isinstance(meta.get(name), dict) and meta[name].get("nosideeffects") is True
        for name in listed
    )
