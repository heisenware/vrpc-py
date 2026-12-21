"""What an agent tells about itself and its classes (protocol, section 7)"""

import platform
import time

from tests.harness import PROTOCOL, until

RESERVED = {
    "__createIsolated__",
    "__createShared__",
    "__callAll__",
    "__callMatching__",
    "__delete__",
}
CLASSES = [
    "Calc",
    "Picky",
    "Caller",
    "Emitter",
    "Signal",
    "Sensor",
    "Derived",
    "Documented",
    "Promises",
    "Closed",
    "AsyncClosed",
    "Exited",
    "Broken",
    "Gauge",
    "Shown",
    "Kept",
    "Watched",
    "Slow",
    "Program",
]


def test_the_agent_info_says_online_once_the_agent_serves(agent, connection):
    info = connection.agent_info(agent)
    assert info == {
        "status": "online",
        "hostname": platform.node(),
        "version": "",
        "v": PROTOCOL,
    }


def test_the_agent_info_is_retained(agent, connection):
    connection.agent_info(agent)
    assert connection.on(f"{agent.topic}/__agentInfo__")[0]["retain"] is True


def test_the_agent_info_carries_the_version_the_command_line_gave(
    start_agent, connection
):
    agent = start_agent("-v", "1.4.2")
    assert connection.agent_info(agent)["version"] == "1.4.2"


def test_every_registered_class_is_announced(agent, connection):
    for class_name in CLASSES:
        info = connection.class_info(agent, class_name)
        assert info["className"] == class_name
        assert info["instances"] == []
        assert info["v"] == PROTOCOL


def test_both_class_infos_are_retained(agent, connection):
    for level in ("__classInfo__", "__classInfoConcise__"):
        connection.class_info(agent, "Calc", concise=level.endswith("Concise__"))
        assert connection.on(f"{agent.topic}/Calc/{level}")[0]["retain"] is True


def test_only_the_full_class_info_carries_meta_data(agent, connection):
    assert "meta" not in connection.class_info(agent, "Calc")
    full = connection.class_info(agent, "Calc", concise=False)
    assert isinstance(full["meta"], dict)
    assert {key: full[key] for key in full if key != "meta"} == (
        connection.class_info(agent, "Calc")
    )


def test_member_functions_are_the_public_functions_of_an_instance(agent, connection):
    info = connection.class_info(agent, "Calc")
    assert sorted(info["memberFunctions"]) == [
        "add",
        "collect",
        "defaults",
        "echo",
        "fail",
        "fail_later",
        "later",
        "nothing",
        "unserializable",
        "value",
    ]


def test_static_functions_are_those_of_the_class(agent, connection):
    info = connection.class_info(agent, "Calc")
    assert sorted(set(info["staticFunctions"]) - RESERVED) == [
        "multiply",
        "multiply_later",
        "name",
        "version",
    ]


def test_the_functions_that_make_and_delete_instances_are_listed(agent, connection):
    # as vrpc-js lists them: a client offers only what the class info lists
    info = connection.class_info(agent, "Calc")
    assert RESERVED <= set(info["staticFunctions"])


def test_no_function_is_listed_twice(agent, connection):
    for class_name in CLASSES:
        info = connection.class_info(agent, class_name)
        for kind in ("memberFunctions", "staticFunctions"):
            assert len(info[kind]) == len(set(info[kind])), (class_name, kind)


def test_private_functions_are_not_listed(agent, connection):
    for class_name in CLASSES:
        info = connection.class_info(agent, class_name)
        listed = set(info["memberFunctions"]) | set(info["staticFunctions"])
        assert [name for name in listed - RESERVED if name.startswith("_")] == []


def test_inherited_functions_are_listed(agent, connection):
    info = connection.class_info(agent, "Derived")
    assert sorted(info["memberFunctions"]) == ["inherited", "overridden", "own"]
    assert "inherited_static" in info["staticFunctions"]


def test_the_functions_of_an_event_emitter_are_listed(agent, connection):
    info = connection.class_info(agent, "Emitter")
    assert {"on", "once", "remove_listener", "trigger"} <= set(info["memberFunctions"])


def test_the_full_class_info_carries_what_the_docstrings_say(agent, connection):
    meta = connection.class_info(agent, "Documented", concise=False)["meta"]
    assert sorted(meta) == ["__createShared__", "resize"]
    assert meta["resize"] == {
        "description": "Changes the size",
        "params": [
            {
                "name": "size",
                "optional": False,
                "description": "the new size",
                "type": "int",
            }
        ],
        "ret": {"description": "the size it had", "type": "int"},
    }
    assert meta["__createShared__"]["description"] == "Makes a thing"
    assert [param["name"] for param in meta["__createShared__"]["params"]] == [
        "instanceName",
        "name",
        "size",
    ]


def test_a_function_that_returns_a_registration_is_declared_an_event_function(
    agent, connection
):
    # CL-8, section 16.3: a client reads it to know which arguments are handlers
    meta = connection.class_info(agent, "Sensor", concise=False)["meta"]
    assert meta["on_reading"]["ret"] == {"description": "", "type": "Registration"}
    assert meta["on_reading"]["params"][0]["name"] == "handler"


def test_a_class_without_docstrings_has_empty_meta_data(agent, connection):
    assert connection.class_info(agent, "Calc", concise=False)["meta"] == {}


def test_instances_the_program_made_before_it_served_are_listed(
    start_agent, connection
):
    agent = start_agent(env={"TEST_CREATE": "Calc:second,Calc:first,Slow:slow"})
    for concise in (True, False):
        info = connection.class_info(agent, "Calc", concise=concise)
        # in the order they were made
        assert info["instances"] == ["second", "first"]
    assert connection.class_info(agent, "Slow")["instances"] == ["slow"]
    assert connection.call(agent, "Calc/first/add", [2]) == 2


def test_an_agent_that_is_killed_is_announced_offline(start_agent, connection):
    agent = start_agent("-v", "7")
    connection.agent_info(agent)
    agent.kill()
    info = connection.agent_info(agent, "offline")
    assert info == {
        "status": "offline",
        "hostname": platform.node(),
        "version": "7",
        "v": PROTOCOL,
    }


def test_the_offline_of_a_killed_agent_is_retained(start_agent, connect):
    agent = start_agent()
    agent.kill()
    connect().agent_info(agent, "offline")
    # somebody who comes later learns of it as well
    late = connect()
    late.agent_info(agent, "offline")
    assert late.on(f"{agent.topic}/__agentInfo__")[0]["retain"] is True


def test_an_agent_whose_program_is_interrupted_is_announced_offline(
    start_agent, connection
):
    agent = start_agent()
    connection.agent_info(agent)
    agent.interrupt()
    agent.wait()
    assert connection.agent_info(agent, "offline", timeout=3)["status"] == "offline"


def test_an_agent_that_ends_is_announced_offline(start_agent, connection):
    agent = start_agent()
    connection.agent_info(agent)
    assert connection.call(agent, "Program/end") is True
    assert connection.agent_info(agent, "offline", timeout=3)["status"] == "offline"


def test_an_agent_that_ends_leaves_the_broker(start_agent, connection):
    agent = start_agent()
    connection.call(agent, "Program/end")
    connection.agent_info(agent, "offline", timeout=3)
    # its program has nothing left to do
    assert agent.wait(3) == 0


def test_an_agent_that_unregisters_clears_what_it_announced(start_agent, connect):
    agent = start_agent()
    watcher = connect()
    watcher.agent_info(agent)
    for concise in (True, False):
        watcher.class_info(agent, "Calc", concise=concise)
    watcher.call(agent, "Program/end", [True])
    topics = [f"{agent.topic}/__agentInfo__"]
    topics += [
        f"{agent.topic}/Calc/{level}"
        for level in ("__classInfo__", "__classInfoConcise__")
    ]
    for topic in topics:
        until(lambda: watcher.on(topic)[-1]["text"] == "", f"{topic} to be cleared", 3)
    # nothing is retained for those who come later
    late = connect()
    late.subscribe(f"{agent.topic}/#")
    late.call(start_agent(), "Calc/version")
    assert [
        m["topic"] for m in late.received if m["topic"].startswith(agent.topic)
    ] == []


def test_nothing_is_announced_before_the_request_topics_are_subscribed(
    start_agent, start_fake_broker
):
    # AG-1: a client acts on the announcement at once
    broker = start_fake_broker(is_patient=True)
    agent = start_agent(broker=broker, is_ready=False)
    info = f"{agent.topic}/__agentInfo__"

    def announced():
        broker.grant()
        return broker.on(info)

    until(announced, "the agent info")
    packets = broker.all()
    first = next(i for i, p in enumerate(packets) if p.get("topic") == info)
    late = [
        topic
        for p in packets[first:]
        if p["cmd"] == "subscribe"
        for topic in p["topics"]
    ]
    assert late == []
    assert f"{agent.topic}/Calc/__static__/version" in broker.subscribed()
    for packet in packets[:first]:
        assert packet["cmd"] != "publish", packet


def test_an_agent_waits_for_the_broker_to_grant_its_subscriptions(
    start_agent, start_fake_broker
):
    broker = start_fake_broker(is_patient=True)
    agent = start_agent(broker=broker, is_ready=False)
    until(broker.subscribed, "the first subscription")
    # the broker says nothing, so the agent has nothing to announce yet
    time.sleep(0.5)
    assert broker.all("publish") == []
    assert agent.is_running


def test_an_agent_connects_with_a_clean_session_and_mqtt_3_1_1(
    start_agent, start_fake_broker
):
    # TR-1, TR-2
    broker = start_fake_broker()
    start_agent(broker=broker, is_ready=False)
    connect = until(lambda: broker.all("connect"), "the agent to connect")[0]
    assert (connect["protocol"], connect["level"]) == ("MQTT", 4)
    assert connect["clean"] is True


def test_the_will_of_an_agent_is_its_offline_info(start_agent, start_fake_broker):
    # AG-3
    broker = start_fake_broker()
    agent = start_agent("-v", "3.2", broker=broker, is_ready=False)
    will = until(lambda: broker.all("connect"), "the agent to connect")[0]["will"]
    assert will["topic"] == f"{agent.topic}/__agentInfo__"
    assert will["retain"] is True
    assert will["json"] == {
        "status": "offline",
        "hostname": platform.node(),
        "version": "3.2",
        "v": PROTOCOL,
    }


def test_the_mqtt_client_id_follows_from_domain_and_agent(
    start_agent, start_fake_broker
):
    # TOP-2: a second agent of the same name takes over the session
    def client_id(**options):
        broker = start_fake_broker()
        start_agent(broker=broker, is_ready=False, **options)
        return until(lambda: broker.all("connect"), "the agent to connect")[0][
            "client_id"
        ]

    first = client_id(name="same", domain="one")
    assert first == client_id(name="same", domain="one")
    assert first != client_id(name="other", domain="one")
    assert first != client_id(name="same", domain="two")
    assert 1 <= len(first) <= 23
