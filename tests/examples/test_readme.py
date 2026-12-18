"""What the README shows runs as it is written, against a broker of the tests"""

import re
import sys

import pytest

from tests.harness import ROOT, Process, unique, until


def example(name, broker, domain):
    """The code block of the README that begins with `# <name>`"""
    readme = (ROOT / "README.md").read_text()
    blocks = re.findall(r"```python\n(.*?)```", readme, re.S)
    code = next(block for block in blocks if block.startswith(f"# {name}"))
    # what the README shows goes to a public broker
    assert "mqtts://broker.hivemq.com:8883" in code
    assert '"my_domain"' in code
    return code.replace("mqtts://broker.hivemq.com:8883", broker.url).replace(
        '"my_domain"', f'"{domain}"'
    )


def run(code, directory, name):
    (directory / name).write_text(code)
    return Process([sys.executable, directory / name], env={"PYTHONPATH": str(ROOT)})


@pytest.fixture
def backend(broker, connection, tmp_path):
    """The agent of the Quick Start, serving a domain of its own"""
    domain = unique("readme")
    program = run(example("backend.py", broker, domain), tmp_path, "backend.py")
    # for the harness it is an agent as any other
    program.name, program.domain = "python_backend", domain
    program.topic = f"{domain}/python_backend"
    connection.agent_info(program)
    yield program
    program.end()


def test_the_agent_of_the_quick_start_serves(backend, connection):
    assert connection.agent_info(backend)["status"] == "online"
    until(lambda: "Python Backend is online!" in backend.log, "it to say so")
    assert connection.class_info(backend, "DataProcessor")["memberFunctions"] == [
        "on_progress",
        "process_data",
    ]


def test_the_client_of_the_quick_start_gets_what_it_shows(backend, broker, tmp_path):
    client = run(example("client.py", broker, backend.domain), tmp_path, "client.py")
    assert client.wait(30) == 0, client.log
    progress = [f"Remote progress: {percent}%" for percent in (20, 40, 60, 80, 100)]
    assert client.log.splitlines() == [
        *progress,
        "Processing complete. Result: [0, 42, 84, 126, 168]",
    ]
    assert "Processing sales_data_2026 with factor 42..." in backend.log
