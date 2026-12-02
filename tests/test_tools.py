import json
from pathlib import Path

import pytest

from kafkaops.audit import AuditLogger
from kafkaops.config import load_policy
from kafkaops.errors import ErrorCode, KafkaOpsError, tool_error
from kafkaops.models import ClusterFacts, GroupLag, PartitionFact
from kafkaops.tools import Services, cluster_overview, groups_summary, server_info
from tests.fakes import MemoryReader, RecordingMirror


def _services(tmp_path: Path, reader: MemoryReader, mirror: RecordingMirror | None = None) -> Services:
    policy = load_policy(Path("deploy/policy.example.yaml"))
    return Services(
        policy=policy,
        reader=reader,
        audit=AuditLogger(tmp_path / "audit.jsonl"),
        mirror=mirror or RecordingMirror(),
    )


def _facts() -> ClusterFacts:
    partitions = [
        PartitionFact(topic="orders", partition=index, under_replicated=True, offline=index == 0)
        for index in range(3)
    ]
    return ClusterFacts(brokers=1, controller=1, partitions=partitions)


def test_cluster_overview_pages_problem_partitions(tmp_path: Path) -> None:
    services = _services(tmp_path, MemoryReader(facts=_facts()))
    first = cluster_overview(services, cluster="local", limit=2)
    assert first["brokers"] == 1
    assert first["controller"] == 1
    assert first["topics"] == 1
    assert first["partitions"] == 3
    assert first["under_replicated_count"] == 3
    assert first["offline_count"] == 1
    assert first["truncated"] is True
    assert len(first["under_replicated"]) == 2
    second = cluster_overview(services, cluster="local", limit=2, cursor=first["next_cursor"])
    assert second["truncated"] is False
    assert [item["partition"] for item in second["under_replicated"]] == [2]


def test_groups_are_ordered_by_lag_and_paged(tmp_path: Path) -> None:
    groups = [
        GroupLag(group="slow", state="Stable", members=2, lag=10),
        GroupLag(group="stuck", state="Stable", members=3, lag=40),
        GroupLag(group="idle", state="Empty", members=0, lag=0),
    ]
    services = _services(tmp_path, MemoryReader(groups=groups))
    page = groups_summary(services, cluster="local", limit=2)
    assert [item["group"] for item in page["groups"]] == ["stuck", "slow"]
    assert page["truncated"] is True
    rest = groups_summary(services, cluster="local", limit=2, cursor=page["next_cursor"])
    assert rest["groups"][0]["group"] == "idle"
    assert rest["groups"][0]["state"] == "Empty"


def test_unknown_cluster_is_policy_denied_and_audited(tmp_path: Path) -> None:
    mirror = RecordingMirror()
    services = _services(tmp_path, MemoryReader(), mirror)
    result = cluster_overview(services, cluster="nope")
    assert result["code"] == ErrorCode.POLICY_DENIED.value
    assert result["retryable"] is False
    line = json.loads((tmp_path / "audit.jsonl").read_text().strip())
    assert line["status"] == "POLICY_DENIED"
    assert line["tool"] == "cluster_overview"
    assert mirror.calls[0][0] == "local"


def test_bad_cursor_is_rejected(tmp_path: Path) -> None:
    services = _services(tmp_path, MemoryReader(facts=_facts()))
    result = cluster_overview(services, cluster="local", cursor="next")
    assert result["code"] == ErrorCode.POLICY_DENIED.value


def test_canary_password_never_reaches_the_result_or_audit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "canary-secret-value")
    path = tmp_path / "policy.yaml"
    path.write_text(
        "clusters:\n  local:\n    bootstrap_servers: localhost:9092\n"
        "    security_protocol: SASL_PLAINTEXT\n    sasl_mechanism: PLAIN\n"
        "    sasl_username_env: KAFKA_SASL_USERNAME\n"
        "    sasl_password_env: KAFKA_SASL_PASSWORD\n"
        "    group_allowlist: ['.*']\n    topic_allowlist: ['.*']\n"
        "audit:\n  jsonl_path: audit.jsonl\n  topic: kafkaops.audit\n"
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "reader")
    policy = load_policy(path)
    reader = MemoryReader(
        groups=[GroupLag(group="canary-secret-value", state="Stable", members=1, lag=1)],
        error=KafkaOpsError(
            tool_error(ErrorCode.AUTH_FAILED, "credentials rejected canary-secret-value", "check env")
        ),
    )
    services = Services(policy=policy, reader=reader, audit=AuditLogger(tmp_path / "audit.jsonl"))
    result = groups_summary(services, cluster="local")
    blob = json.dumps(result) + (tmp_path / "audit.jsonl").read_text()
    assert "canary-secret-value" not in blob
    assert "***" in json.dumps(result["message"])


def test_audit_and_mirror_failures_still_return_the_read(tmp_path: Path) -> None:
    services = Services(
        policy=load_policy(Path("deploy/policy.example.yaml")),
        reader=MemoryReader(facts=_facts()),
        audit=AuditLogger(tmp_path),
        mirror=RecordingMirror(fail=True),
    )
    result = cluster_overview(services, cluster="local")
    assert result["brokers"] == 1


def test_unreachable_exception_has_no_traceback(tmp_path: Path) -> None:
    services = _services(tmp_path, MemoryReader(error=RuntimeError("Traceback secret-broker")))
    result = server_info(services)
    assert result["name"] == "kafkaops"
    failed = cluster_overview(services, cluster="local")
    assert failed["code"] == ErrorCode.CLUSTER_UNREACHABLE.value
    assert "Traceback" not in failed["message"]
    assert "secret-broker" not in failed["message"]
