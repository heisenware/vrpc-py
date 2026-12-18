"""An agent that takes its options from the command line: from_commandline()"""

import sys

from tests.harness import AGENT, ROOT, Process, until

OPTIONS = [
    "--agent",
    "--domain",
    "--broker",
    "--username",
    "--password",
    "--token",
    "--version",
    "--best-effort",
    "--no-best-effort",
]


def run(*args):
    program = Process([sys.executable, AGENT, *args], env={"PYTHONPATH": str(ROOT)})
    return program.wait(), program.log


def test_help_names_every_option():
    code, said = run("--help")
    assert code == 0
    for option in OPTIONS:
        assert option in said


def test_an_option_that_does_not_exist_is_refused():
    code, said = run("--doesNotExist")
    assert code == 2
    assert "--doesNotExist" in said


def test_options_have_long_names(start_agent, connection):
    agent = start_agent(
        "--version", "2.0", options=("--domain", "--agent", "--broker")
    )
    assert connection.agent_info(agent)["version"] == "2.0"
    assert connection.call(agent, "Calc/version") == "1.0"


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
    agent = start_agent("--best-effort", broker=broker, is_ready=False)
    info = until(lambda: broker.on(f"{agent.topic}/__agentInfo__"), "the agent")[0]
    assert info["qos"] == 0
    assert {qos for packet in broker.all("subscribe") for qos in packet["qos"]} == {0}


def test_without_best_effort_messages_are_sent_with_qos_1(
    start_agent, start_fake_broker
):
    broker = start_fake_broker()
    agent = start_agent("--no-best-effort", broker=broker, is_ready=False)
    info = until(lambda: broker.on(f"{agent.topic}/__agentInfo__"), "the agent")[0]
    assert info["qos"] == 1
    assert {qos for packet in broker.all("subscribe") for qos in packet["qos"]} == {1}


def test_a_broker_that_is_no_url_is_refused():
    code, said = run("-b", "nowhere")
    assert code != 0
    assert "Not the URL of a broker: nowhere" in said
