"""An agent that takes its options from the command line: from_commandline()"""

import re
import sys
from pathlib import Path

import vrpc
from tests.harness import AGENT, ROOT, Process, until

# those of vrpc-js, and those of vrpc-hpp for a broker that is to be verified
OPTIONS = [
    "-a, --agent",
    "-d, --domain",
    "-t, --token",
    "-b, --broker",
    "-u, --username",
    "-P, -p, --password",
    "--bestEffort, --no-bestEffort",
    "-V, -v, --userVersion",
    "--version",
    "--verify-broker",
    "--ca-file",
]


def run(*args):
    program = Process([sys.executable, AGENT, *args], env={"PYTHONPATH": str(ROOT)})
    return program.wait(), program.log


def test_help_names_every_option():
    code, said = run("--help")
    assert code == 0
    # (an option that takes a value is listed with it after each of its names)
    listed = re.sub(r" [A-Z_]+(?=,|\s)| <file>", "", said)
    for option in OPTIONS:
        assert option in listed


def test_version_tells_the_version_of_the_library():
    # as vrpc-js does: the version an agent states is its user's, --userVersion
    code, said = run("--version")
    assert code == 0
    assert said.strip() == f"v{vrpc.__version__}"


def test_the_library_knows_the_version_it_is_released_as():
    project = (Path(ROOT) / "pyproject.toml").read_text()
    assert f'version = "{vrpc.__version__}"' in project


def test_a_program_names_what_holds_where_the_command_line_says_nothing(monkeypatch):
    from vrpc import VrpcAgent

    defaults = {
        "domain": "plant",
        "agent": "press",
        "version": "2",
        "best_effort": False,
    }
    monkeypatch.setattr(sys, "argv", ["program"])
    agent = VrpcAgent.from_commandline(**defaults)
    assert (agent.domain, agent.agent, agent.version, agent.qos) == (
        "plant",
        "press",
        "2",
        1,
    )
    assert agent.broker == "mqtts://broker.hivemq.com:8883"
    monkeypatch.setattr(
        sys, "argv", ["program", "-a", "other", "--bestEffort", "-v", "3"]
    )
    agent = VrpcAgent.from_commandline(**defaults)
    assert (agent.domain, agent.agent, agent.version, agent.qos) == (
        "plant",
        "other",
        "3",
        0,
    )


def test_an_option_that_does_not_exist_is_refused():
    code, said = run("--doesNotExist")
    assert code == 2
    assert "--doesNotExist" in said


def test_options_have_long_names(start_agent, connection):
    agent = start_agent(
        "--userVersion", "2.0", options=("--domain", "--agent", "--broker")
    )
    assert connection.agent_info(agent)["version"] == "2.0"
    assert connection.call(agent, "Calc/version") == "1.0"


def test_the_version_of_its_user_has_short_names(start_agent, connection):
    for option, version in (("-v", "2.1"), ("-V", "2.2")):
        agent = start_agent(option, version)
        assert connection.agent_info(agent)["version"] == version


def test_an_agent_serves_the_domain_it_was_given(start_agent, connect, broker):
    agent = start_agent(domain="elsewhere")
    assert agent.topic.startswith("elsewhere/")
    visitor = connect(domain="elsewhere")
    assert visitor.call(agent, "Calc/version") == "1.0"


def test_messages_are_sent_with_best_effort_unless_told_otherwise(
    start_agent, start_fake_broker
):
    # as vrpc-js does: QoS 0, the protocol never relies on delivery (TR-3)
    broker = start_fake_broker()
    agent = start_agent(broker=broker, is_ready=False)
    info = until(lambda: broker.on(f"{agent.topic}/__agentInfo__"), "the agent")[0]
    assert info["qos"] == 0
    assert {qos for packet in broker.all("subscribe") for qos in packet["qos"]} == {0}


def test_best_effort_can_be_asked_for(start_agent, start_fake_broker):
    broker = start_fake_broker()
    agent = start_agent("--bestEffort", broker=broker, is_ready=False)
    info = until(lambda: broker.on(f"{agent.topic}/__agentInfo__"), "the agent")[0]
    assert info["qos"] == 0
    assert {qos for packet in broker.all("subscribe") for qos in packet["qos"]} == {0}


def test_without_best_effort_messages_are_sent_with_qos_1(
    start_agent, start_fake_broker
):
    broker = start_fake_broker()
    agent = start_agent("--no-bestEffort", broker=broker, is_ready=False)
    info = until(lambda: broker.on(f"{agent.topic}/__agentInfo__"), "the agent")[0]
    assert info["qos"] == 1
    assert {qos for packet in broker.all("subscribe") for qos in packet["qos"]} == {1}


def test_a_broker_that_is_no_url_is_refused():
    code, said = run("-b", "nowhere")
    assert code != 0
    assert "Not the URL of a broker: nowhere" in said
