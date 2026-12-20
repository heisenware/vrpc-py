# vrpc/_function_list.py

"""
The list of functions a registration publishes (`include`) or keeps
(`exclude`), and what the adapter makes of it (protocol, section 16.5).

A name stands for the static and the member function of that name alike.
`@nosideeffects` stands for every function the class declares free of side
effects, by its docstring or by `meta`.

What the protocol adds to a class is listed without its names:
- `@create` stands for making instances by request (`__createShared__` and
  `__createIsolated__`), `@createShared` and `@createIsolated` for the one
  kind alone, `@delete` for deleting them (`__delete__`). Under `include` a
  class has none of this unless the list says so.
- The functions that call many instances at once (`__callAll__`,
  `__callMatching__`) call the member functions a class publishes and nothing
  else: under `include` they come with the first of those, unnamed.

The protocol's names are taken as well, each for itself. None of them is free
of side effects: `@nosideeffects` stands for none.
"""

import json

NOSIDEEFFECTS = "@nosideeffects"

STANDS_FOR = {
    "@create": ["__createShared__", "__createIsolated__"],
    "@createShared": ["__createShared__"],
    "@createIsolated": ["__createIsolated__"],
    "@delete": ["__delete__"],
}

FAN_OUTS = ["__callAll__", "__callMatching__"]

# What an adapter adds to every registered class
PROTOCOL = [
    "__createIsolated__",
    "__createShared__",
    "__callAll__",
    "__callMatching__",
    "__delete__",
]


def given(include, exclude, what):
    """
    The list a registration gives, checked: ("include" or "exclude", names),
    or None without one. A registration takes one of the two, each a list of
    names: a list that is misread would publish or hide by accident.
    """
    if include is not None and exclude is not None:
        raise ValueError(
            f"Cannot register {what}: `include` and `exclude` are both given, a"
            " registration takes one of them"
        )
    if include is None and exclude is None:
        return None
    option = "include" if include is not None else "exclude"
    names = include if include is not None else exclude
    if not isinstance(names, (list, tuple, set)) or any(
        not isinstance(name, str) or not name for name in names
    ):
        raise ValueError(
            f"Cannot register {what}: `{option}` takes a list of function names,"
            f" received {json.dumps(names, default=str)}"
        )
    return option, set(names)


def publish(selection, static_functions, member_functions, meta, what):
    """
    What a list publishes of the functions of a class and of their meta
    data: (static functions, member functions, meta data). A name the class
    has no function for fails the registration: a misspelt name must neither
    publish nor hide.
    """
    option, listed_names = selection
    has = set(static_functions) | set(member_functions)
    names = set()
    for name in listed_names:
        meant = STANDS_FOR.get(name, [name])
        if name != NOSIDEEFFECTS and not all(function in has for function in meant):
            if name in STANDS_FOR:
                raise ValueError(
                    f'Cannot register {what}: `{option}` names "{name}", but no'
                    " request makes or deletes what is registered here (it has no"
                    f" {', '.join(meant)})"
                )
            raise ValueError(
                f'Cannot register {what}: `{option}` names "{name}", which is no'
                " function it has to publish"
            )
        names.update(meant)

    def is_declared(name):
        # the protocol's own functions answer by the protocol (META-3)
        entry = (meta or {}).get(name)
        return (
            name not in PROTOCOL
            and isinstance(entry, dict)
            and entry.get("nosideeffects") is True
        )

    def is_listed(name):
        return name in names or (NOSIDEEFFECTS in names and is_declared(name))

    fans_out = option == "include" and any(is_listed(name) for name in member_functions)

    def is_published(name):
        if option == "include":
            return is_listed(name) or (fans_out and name in FAN_OUTS)
        return not is_listed(name)

    def is_offered(name):
        return name in has and is_published(name)

    # The docstring of the constructor travels as __createShared__: it is
    # published while a request can construct at all
    constructs = is_offered("__createShared__") or is_offered("__createIsolated__")
    return (
        [name for name in static_functions if is_published(name)],
        [name for name in member_functions if is_published(name)],
        {
            name: entry
            for name, entry in (meta or {}).items()
            if (constructs if name == "__createShared__" else is_offered(name))
        },
    )
