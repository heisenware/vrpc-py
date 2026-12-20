# vrpc/_pattern.py

import re


def matches(pattern, name):
    """
    Whether a name pattern matches a name: each `*` stands for a run of
    characters, none included, and every other character for itself, in
    order and case-sensitive. Nothing else is special (protocol, ALL-5).
    """
    expression = ".*".join(re.escape(part) for part in pattern.split("*"))
    return re.fullmatch(expression, name, re.S) is not None


def is_selection(selection):
    """Whether a value is a selection: a pattern, or a list of them that is not empty"""

    def is_pattern(value):
        return isinstance(value, str) and bool(value)

    if isinstance(selection, list):
        return bool(selection) and all(is_pattern(value) for value in selection)
    return is_pattern(selection)


def selects(selection, name):
    """Whether a selection selects a name: one of its patterns matches it"""
    patterns = selection if isinstance(selection, list) else [selection]
    return any(matches(pattern, name) for pattern in patterns)
