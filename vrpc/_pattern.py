# vrpc/_pattern.py


def matches(pattern, name):
    """
    Whether a name pattern matches a name: each `*` stands for a run of
    characters, none included, and every other character for itself, in
    order and case-sensitive. Nothing else is special (protocol, ALL-5).

    A pattern is somebody else's: it is matched in a time that its length
    and the name's bound, whatever it looks like.
    """
    p = n = mark = 0
    star = -1
    while n < len(name):
        if p < len(pattern) and pattern[p] == "*":
            star, mark = p, n
            p += 1
        elif p < len(pattern) and pattern[p] == name[n]:
            p += 1
            n += 1
        elif star != -1:
            # the last `*` takes one character more
            p = star + 1
            mark += 1
            n = mark
        else:
            return False
    while p < len(pattern) and pattern[p] == "*":
        p += 1
    return p == len(pattern)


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


def selects_all(selection):
    """Whether a selection is none: it names every instance"""
    if isinstance(selection, list):
        return "*" in selection
    return selection == "*"
