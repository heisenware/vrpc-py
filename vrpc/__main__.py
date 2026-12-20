# vrpc/__main__.py

"""
vrpc-agent-py: runs a file that registers what is to be offered, and serves
it as an agent - `vrpc-agent-py -d <domain> -a <agent> -f adapter.py`, or
`python -m vrpc ...`
"""

import asyncio
import importlib.util
import logging
import sys
from argparse import ArgumentParser
from pathlib import Path

from ._version import __version__
from .agent import VrpcAgent


def main(argv=None):
    parser = ArgumentParser(
        prog="vrpc-agent-py", description="Starts a vrpc agent for Python"
    )
    parser.add_argument(
        "-d", "--domain", help="The prefix for all vrpc communication", default="vrpc"
    )
    parser.add_argument(
        "-a",
        "--agent",
        help="Name of the agent for remote addressing (default: stable for this"
        " installation)",
    )
    parser.add_argument(
        "-t", "--token", help="Token for authentication and authorization"
    )
    parser.add_argument(
        "-f",
        "--file",
        help="Name of the adapter file (Default is 'PATH/adapter.py')",
        default="./adapter.py",
    )
    parser.add_argument(
        "-b",
        "--broker",
        help="The broker to use",
        default="mqtts://broker.hivemq.com:8883",
    )
    parser.add_argument(
        "-V",
        "-v",
        "--userVersion",
        dest="version",
        help="User defined agent version. May be checked on the remote side for"
        " compatibility checks.",
        default="",
    )
    parser.add_argument(
        "--version",
        help="Returns the VRPC version this agent was built with.",
        action="version",
        version=f"v{__version__}",
    )
    args = parser.parse_args(argv)

    # the adapter file registers what the agent offers
    path = Path.cwd() / args.file
    if not path.is_file():
        print(f"Could not find '{args.file}' file", file=sys.stderr)
        sys.exit(1)
    spec = importlib.util.spec_from_file_location(path.stem, path)
    module = importlib.util.module_from_spec(spec)
    sys.path.insert(0, str(path.parent))
    spec.loader.exec_module(module)

    # a program says what it does, as the agent of vrpc-js does
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    agent = VrpcAgent(
        domain=args.domain,
        agent=args.agent,
        broker=args.broker,
        token=args.token,
        version=args.version,
    )
    try:
        asyncio.run(agent.serve())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
