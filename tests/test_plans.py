"""Unit tests for the Phase 5 plan engine.

All tests use the in-memory ``MemoryReader`` + ``SampleStore`` fakes, so no
Kafka broker is required. The fake reader supports ``alter_consumer_offsets``
so the full ``apply_plan`` flow can be exercised end to end.
"""

from __future__ import annotations

from pathlib import Path

from kafkaops.audit import AuditLogger
from kafkaops.config import load_policy
from kafkaops.errors import ErrorCode
from kafkaops.models import GroupLag
from kafkaops.sampler import SampleStore
from kafkaops.tools import (
    Services,
    apply_plan,
    cancel_plan,
    get_plan,
    propose_dlq_replay,
    propose_offset_reset,
)
from tests.fakes import MemoryReader, MessageRow


def _services(tmp_path: Path, reader: MemoryReader, store: SampleStore, sample_messages: bool = False):
    policy = load_policy(Path("deploy/policy.example.yaml"))
    policy.sample_messages = sample_messages
    return Services(
        policy=policy,
        reader=reader,
        audit=AuditLogger(tmp_path / "audit.jsonl"),
        store=store,
    )


def _restrictive_services(tmp_path: Path, reader: MemoryReader, store: SampleStore):
    policy_text = (
        "clusters:\n  local:\n    bootstrap_servers: localhost:9092\n"
        "    security_protocol: PLAINTEXT\n    group_allowlist: ['^allowed$']\n"
        "    topic_allowlist: ['^allowed$']\n"
        "    writes_enabled: false\n"
    )
    path = tmp_path / "policy.yaml"
    path.write_text(policy_text)
    policy = load_policy(path)
    return Services(
        policy=policy,
        reader=reader,
        audit=AuditLogger(tmp_path / "audit.jsonl"),
        store=store,
    )


def _reader(group_partitions: dict[str, list[dict[str, object]]]) -> MemoryReader:
    return MemoryReader(
        groups=[GroupLag(group="g", state="Stable", members=2, lag=100)],
        group_partitions=group_partitions,
    )


def test_propose_offset_reset_returns_diff(tmp_path: Path) -> None:
    store = SampleStore(tmp_path / "samples.db")
    reader = _reader(
        {
            "g": [
                {"topic": "orders", "partition": 0, "committed": 50, "end_offset": 200},
                {"topic": "orders", "partition": 1, "committed": 10, "end_offset": 80},
            ]
        }
    )
    services = _services(tmp_path, reader, store)
    result = propose_offset_reset(
        services,
        cluster="local",
        group="g",
        partitions=[
            {"topic": "orders", "partition": 0, "target_offset": 150},
            {"topic": "orders", "partition": 1, "target_offset": 5},
        ],
    )
    assert result["state"] == "proposed"
    assert result["plan_id"]
    assert result["expires_at"]
    parts = {(p["topic"], p["partition"]): p for p in result["partitions"]}
    assert parts[("orders", 0)]["current_committed"] == 50
    assert parts[("orders", 0)]["target_offset"] == 150
    assert parts[("orders", 0)]["messages_skipped"] == 100
    assert parts[("orders", 0)]["messages_replayed"] == 0
    assert parts[("orders", 1)]["current_committed"] == 10
    assert parts[("orders", 1)]["target_offset"] == 5
    assert parts[("orders", 1)]["messages_skipped"] == 0
    assert parts[("orders", 1)]["messages_replayed"] == 5
    assert result["total_skipped"] == 100
    assert result["total_replayed"] == 5


def test_propose_offset_reset_partition_cap(tmp_path: Path) -> None:
    store = SampleStore(tmp_path / "samples.db")
    reader = _reader({"g": [{"topic": "t", "partition": 0, "committed": 0, "end_offset": 10}]})
    services = _services(tmp_path, reader, store)
    partitions = [{"topic": "t", "partition": i, "target_offset": 0} for i in range(65)]
    result = propose_offset_reset(services, cluster="local", group="g", partitions=partitions)
    assert result["code"] == ErrorCode.POLICY_DENIED.value


def test_propose_offset_reset_target_beyond_end_is_denied(tmp_path: Path) -> None:
    store = SampleStore(tmp_path / "samples.db")
    reader = _reader({"g": [{"topic": "orders", "partition": 0, "committed": 50, "end_offset": 200}]})
    services = _services(tmp_path, reader, store)
    result = propose_offset_reset(
        services,
        cluster="local",
        group="g",
        partitions=[{"topic": "orders", "partition": 0, "target_offset": 999}],
    )
    assert result["code"] == ErrorCode.POLICY_DENIED.value


def test_propose_offset_reset_disallowed_group_is_policy_denied(tmp_path: Path) -> None:
    store = SampleStore(tmp_path / "samples.db")
    reader = _reader({"g": [{"topic": "orders", "partition": 0, "committed": 0, "end_offset": 10}]})
    services = _restrictive_services(tmp_path, reader, store)
    result = propose_offset_reset(
        services,
        cluster="local",
        group="badgroup",
        partitions=[{"topic": "orders", "partition": 0, "target_offset": 5}],
    )
    assert result["code"] == ErrorCode.POLICY_DENIED.value


def test_get_plan_returns_proposed_state(tmp_path: Path) -> None:
    store = SampleStore(tmp_path / "samples.db")
    reader = _reader({"g": [{"topic": "orders", "partition": 0, "committed": 50, "end_offset": 200}]})
    services = _services(tmp_path, reader, store)
    proposed = propose_offset_reset(
        services,
        cluster="local",
        group="g",
        partitions=[{"topic": "orders", "partition": 0, "target_offset": 150}],
    )
    plan_id = proposed["plan_id"]
    result = get_plan(services, plan_id=plan_id)
    assert result["id"] == plan_id
    assert result["state"] == "proposed"
    assert result["cluster"] == "local"
    assert result["kind"] == "offset_reset"
    assert result["payload_json"]


def test_get_plan_unknown_is_expired(tmp_path: Path) -> None:
    store = SampleStore(tmp_path / "samples.db")
    services = _services(tmp_path, MemoryReader(), store)
    result = get_plan(services, plan_id="nope")
    assert result["code"] == ErrorCode.PLAN_EXPIRED.value


def test_cancel_plan(tmp_path: Path) -> None:
    store = SampleStore(tmp_path / "samples.db")
    reader = _reader({"g": [{"topic": "orders", "partition": 0, "committed": 50, "end_offset": 200}]})
    services = _services(tmp_path, reader, store)
    proposed = propose_offset_reset(
        services,
        cluster="local",
        group="g",
        partitions=[{"topic": "orders", "partition": 0, "target_offset": 150}],
    )
    result = cancel_plan(services, plan_id=proposed["plan_id"])
    assert result["state"] == "cancelled"
    got = get_plan(services, plan_id=proposed["plan_id"])
    assert got["state"] == "cancelled"


def test_cancel_plan_applied_is_precondition_failed(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("KAFKAOPS_APPLY_OVERRIDE", "local")
    store = SampleStore(tmp_path / "samples.db")
    reader = _reader({"g": [{"topic": "orders", "partition": 0, "committed": 50, "end_offset": 200}]})
    services = _services(tmp_path, reader, store)
    proposed = propose_offset_reset(
        services,
        cluster="local",
        group="g",
        partitions=[{"topic": "orders", "partition": 0, "target_offset": 150}],
    )
    assert apply_plan(services, plan_id=proposed["plan_id"])["state"] == "applied"
    result = cancel_plan(services, plan_id=proposed["plan_id"])
    assert result["code"] == ErrorCode.PRECONDITION_FAILED.value


def test_apply_plan_requires_override(tmp_path: Path) -> None:
    store = SampleStore(tmp_path / "samples.db")
    reader = _reader({"g": [{"topic": "orders", "partition": 0, "committed": 50, "end_offset": 200}]})
    services = _services(tmp_path, reader, store)
    proposed = propose_offset_reset(
        services,
        cluster="local",
        group="g",
        partitions=[{"topic": "orders", "partition": 0, "target_offset": 150}],
    )
    result = apply_plan(services, plan_id=proposed["plan_id"])
    assert result["code"] == ErrorCode.POLICY_DENIED.value


def test_apply_plan_applies_when_preconditions_match(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("KAFKAOPS_APPLY_OVERRIDE", "local")
    store = SampleStore(tmp_path / "samples.db")
    reader = _reader({"g": [{"topic": "orders", "partition": 0, "committed": 50, "end_offset": 200}]})
    services = _services(tmp_path, reader, store)
    proposed = propose_offset_reset(
        services,
        cluster="local",
        group="g",
        partitions=[{"topic": "orders", "partition": 0, "target_offset": 150}],
    )
    result = apply_plan(services, plan_id=proposed["plan_id"])
    assert result["state"] == "applied"
    snapshot = reader.read_group_partitions("local", "g")
    committed = {(p.topic, p.partition): p.committed for p in snapshot.partitions}
    assert committed[("orders", 0)] == 150


def test_apply_plan_precondition_drift(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("KAFKAOPS_APPLY_OVERRIDE", "local")
    store = SampleStore(tmp_path / "samples.db")
    reader = _reader({"g": [{"topic": "orders", "partition": 0, "committed": 50, "end_offset": 200}]})
    services = _services(tmp_path, reader, store)
    proposed = propose_offset_reset(
        services,
        cluster="local",
        group="g",
        partitions=[{"topic": "orders", "partition": 0, "target_offset": 150}],
    )
    reader.alter_consumer_offsets("local", "g", [("orders", 0, 99)])
    result = apply_plan(services, plan_id=proposed["plan_id"])
    assert result["code"] == ErrorCode.PRECONDITION_FAILED.value


def test_apply_plan_second_apply_is_expired(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("KAFKAOPS_APPLY_OVERRIDE", "local")
    store = SampleStore(tmp_path / "samples.db")
    reader = _reader({"g": [{"topic": "orders", "partition": 0, "committed": 50, "end_offset": 200}]})
    services = _services(tmp_path, reader, store)
    proposed = propose_offset_reset(
        services,
        cluster="local",
        group="g",
        partitions=[{"topic": "orders", "partition": 0, "target_offset": 150}],
    )
    assert apply_plan(services, plan_id=proposed["plan_id"])["state"] == "applied"
    result = apply_plan(services, plan_id=proposed["plan_id"])
    assert result["code"] == ErrorCode.PLAN_EXPIRED.value


def test_propose_dlq_replay_estimate(tmp_path: Path) -> None:
    store = SampleStore(tmp_path / "samples.db")
    reader = MemoryReader(
        messages={
            ("dlq", 0): [
                MessageRow(
                    topic="dlq",
                    partition=0,
                    offset=0,
                    key=None,
                    value=b"v1",
                    headers=[("error.class", "DeserializationException")],
                    size_bytes=10,
                ),
                MessageRow(
                    topic="dlq",
                    partition=0,
                    offset=1,
                    key=None,
                    value=b"v2",
                    headers=[("error.class", "DeserializationException")],
                    size_bytes=12,
                ),
                MessageRow(
                    topic="dlq",
                    partition=1,
                    offset=0,
                    key=None,
                    value=b"v3",
                    headers=[("error.class", "TimeoutException")],
                    size_bytes=8,
                ),
            ]
        }
    )
    services = _services(tmp_path, reader, store)
    result = propose_dlq_replay(services, cluster="local", topic="dlq", target_topic="dlq-replay")
    assert result["state"] == "proposed"
    assert result["total_messages"] == 3
    by_part = {p["partition"]: p for p in result["estimates"]}
    assert by_part[0]["matching_messages"] == 2
    assert by_part[1]["matching_messages"] == 1
