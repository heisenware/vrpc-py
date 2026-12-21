# How to contribute

Contributions are welcome. These guidelines are meant to spare everybody
unnecessary work. Everyone taking part follows the
[code of conduct](CODE_OF_CONDUCT.md).

## Reporting

- **Bugs, API inconsistencies, weak documentation:** open an
  [issue](https://github.com/heisenware/vrpc-py/issues/new/choose) with the bug
  form. Say how to reproduce it, ideally with a complete example, and what you
  expected instead. Add the versions of Python and of vrpc, and the full
  traceback if there is one.
- **Features:** open an issue that describes what you need, with an example of how
  the code would look. Please do not open pull requests for features: they can not
  be reviewed in time.
- **Security issues:** never in public, see [SECURITY.md](SECURITY.md).

## Pull requests

Small pull requests that fix a bug or the documentation are welcome. A pull
request

- comes with a test that fails without it,
- changes the documentation when it changes behavior,
- adds an entry to the top section of [CHANGELOG.md](CHANGELOG.md),
- keeps the public functions documented and annotated with their types,
- is formatted with `ruff format`.

## Development

[AGENTS.md](AGENTS.md) describes how the library is built, the rules it
follows, and how to run the tests. It is written for people and AI assistants
alike.

What agents and clients send each other is defined by the
[VRPC protocol](https://github.com/heisenware/vrpc-js/blob/master/docs/spec/protocol.md),
which belongs to vrpc-js. A change to the protocol starts there.
