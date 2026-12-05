"""Token-budget CI test.

Renders each read tool against a fixture cluster and asserts the response is
under its Sec 5 size target. Tokens are estimated dependency-free as
``max(1, len(text) // 4)``. A deliberate oversize fixture proves the assertion
fires when a target is exceeded.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

from kafkaops.audit import AuditLogger
from kafkaops.config import load_policy
from kafkaops.kafka_adapter import MessageRow
from kafkaops.models import ClusterFacts, GroupLag, PartitionFact
from kafkaops.sampler import SampleStore
from kafkaops.tools import (
    Services,
    hot_partitions,
    idle_topics,
    inspect_dlq,
    lag_trend,
    sample_messages,
    topic_health,
)
from tests.fakes import MemoryReader

# Sec 5 size targets (tokens).
TARGETS = {
    "lag_trend": 500,
    "hot_partitions": 400,
    "topic_health": 600,
    "idle_topics": 600,
    "inspect_dlq": 800,
    "sample_messages": 2000,
}


def count_tokens(text: str) -> int:
    return max(1, len(text) // 4)


def _services(tmp_path: Path, reader: MemoryReader, store: SampleStore, sample_messages: bool = False):
    policy = load_policy(Path("deploy/policy.example.yaml"))
    policy.sample_messages = sample_messages
    return Services(
        policy=policy,
        reader=reader,
        audit=AuditLogger(tmp_path / "audit.jsonl"),
        store=store,
    )


def _write_sample(store, topic, committed, end_offset, ts):
    store.write_sample(
        cluster="local",
        group="g",
        topic=topic,
        partition=0,
        committed=committed,
        end_offset=end_offset,
        group_state="Stable",
        member_count=2,
        ts=ts,
    )


def _tokens(payload) -> int:
    return count_tokens(json.dumps(payload))


def test_token_budget_lag_trend(tmp_path: Path) -> None:
    store = SampleStore(tmp_path / "samples.db")
    base = datetime.now(UTC)
    for i in range(4):
        ts = (base - timedelta(seconds=20 * i)).strftime("%Y-%m-%dT%H:%M:%SZ")
        _write_sample(store, "orders", i * 10, 100, ts)
    services = _services(tmp_path, MemoryReader(), store)
    payload = lag_trend(services, cluster="local", group="g")
    assert _tokens(payload) < TARGETS["lag_trend"]


def test_token_budget_hot_partitions(tmp_path: Path) -> None:
    reader = MemoryReader(
        groups=[GroupLag(group="g1", state="Stable", members=1, lag=100)],
        group_partitions={"g1": [{"topic": "orders", "partition": 0, "committed": 0, "end_offset": 100}]},
    )
    services = _services(tmp_path, reader, SampleStore(tmp_path / "samples.db"))
    payload = hot_partitions(services, cluster="local")
    assert _tokens(payload) < TARGETS["hot_partitions"]


def test_token_budget_topic_health(tmp_path: Path) -> None:
    cf = ClusterFacts(
        brokers=1,
        controller=1,
        partitions=[PartitionFact(topic="orders", partition=0, under_replicated=False, offline=False)],
    )
    services = _services(tmp_path, MemoryReader(facts=cf), SampleStore(tmp_path / "samples.db"))
    payload = topic_health(services, cluster="local", topic="orders")
    assert _tokens(payload) < TARGETS["topic_health"]


def test_token_budget_idle_topics(tmp_path: Path) -> None:
    store = SampleStore(tmp_path / "samples.db")
    ts = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    _write_sample(store, "idle-topic", 0, 100, ts)
    services = _services(tmp_path, MemoryReader(), store)
    payload = idle_topics(services, cluster="local", days=7)
    assert _tokens(payload) < TARGETS["idle_topics"]


def test_token_budget_inspect_dlq(tmp_path: Path) -> None:
    reader = MemoryReader(
        messages={
            ("dlq", 0): [
                MessageRow(
                    topic="dlq",
                    partition=0,
                    offset=0,
                    key=None,
                    value=b"v",
                    headers=[("error.class", "X")],
                    size_bytes=1,
                )
            ]
        }
    )
    services = _services(tmp_path, reader, SampleStore(tmp_path / "samples.db"))
    payload = inspect_dlq(services, cluster="local", topic="dlq")
    assert _tokens(payload) < TARGETS["inspect_dlq"]


def test_token_budget_sample_messages(tmp_path: Path) -> None:
    reader = MemoryReader(
        messages={
            ("orders", 0): [
                MessageRow(
                    topic="orders",
                    partition=0,
                    offset=0,
                    key=None,
                    value=b"hello",
                    headers=[],
                    size_bytes=5,
                )
            ]
        }
    )
    services = _services(tmp_path, reader, SampleStore(tmp_path / "samples.db"), sample_messages=True)
    payload = sample_messages(services, cluster="local", topic="orders", partition=0, offset=0)
    assert _tokens(payload) < TARGETS["sample_messages"]


def test_token_budget_oversize_fixture_fails() -> None:
    # Deliberately oversize payload: the assertion mechanism must catch it.
    huge = "x" * (TARGETS["hot_partitions"] * 4 + 100)
    assert count_tokens(huge) > TARGETS["hot_partitions"]
