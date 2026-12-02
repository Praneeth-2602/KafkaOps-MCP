import os
import time
import uuid

import pytest

pytestmark = pytest.mark.integration


def test_live_overview_and_group_lag() -> None:
    if os.environ.get("KAFKAOPS_INTEGRATION") != "1":
        pytest.skip("set KAFKAOPS_INTEGRATION=1 to run against the Compose broker")

    from confluent_kafka import Consumer, Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    from kafkaops.audit import AuditLogger, NullAuditMirror
    from kafkaops.config import load_policy
    from kafkaops.kafka_adapter import ConfluentReadAdapter
    from kafkaops.tools import Services, cluster_overview, groups_summary

    policy = load_policy("deploy/policy.example.yaml")
    admin = AdminClient({"bootstrap.servers": "localhost:9092"})
    suffix = uuid.uuid4().hex[:8]
    topic = f"kafkaops-phase1-{suffix}"
    group = f"kafkaops-phase1-{suffix}"
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])[topic].result(timeout=30)

    producer = Producer({"bootstrap.servers": "localhost:9092"})
    for index in range(10):
        producer.produce(topic, f"m{index}".encode())
    producer.flush(10)

    consumer = Consumer(
        {
            "bootstrap.servers": "localhost:9092",
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    got = 0
    deadline = time.monotonic() + 30
    while got < 4 and time.monotonic() < deadline:
        msg = consumer.poll(1.0)
        if msg is not None and msg.error() is None:
            got += 1
    consumer.commit(asynchronous=False)
    consumer.close()
    assert got == 4

    services = Services(
        policy=policy,
        reader=ConfluentReadAdapter(policy),
        audit=AuditLogger("var/audit.jsonl"),
        mirror=NullAuditMirror(),
    )
    overview = cluster_overview(services, cluster="local")
    assert overview["brokers"] == 1
    assert "code" not in overview
    assert overview["partitions"] >= 1

    found = None
    for _ in range(20):
        summary = groups_summary(services, cluster="local", limit=100)
        assert "code" not in summary
        found = next((item for item in summary["groups"] if item["group"] == group), None)
        if found is not None:
            break
        time.sleep(0.5)
    assert found is not None
    assert found["lag"] == 6
    assert found["members"] == 0
