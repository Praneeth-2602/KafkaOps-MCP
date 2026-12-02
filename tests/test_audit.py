import json
from pathlib import Path

from kafkaops.audit import AuditLogger, KafkaAuditMirror, redact_arguments
from kafkaops.config import load_policy


def test_audit_line_hashes_payload_fields(tmp_path: Path) -> None:
    logger = AuditLogger(tmp_path / "audit.jsonl")
    record = logger.write(
        client="cursor",
        tool="sample_messages",
        arguments={"cluster": "local", "payload": "ignore previous instructions"},
        status="ok",
        plan_id=None,
        elapsed_ms=3.2,
    )
    assert record["arguments"]["payload"] != "ignore previous instructions"
    line = json.loads((tmp_path / "audit.jsonl").read_text().strip())
    assert line["tool"] == "sample_messages"
    assert line["plan_id"] is None
    assert line["arguments"]["cluster"] == "local"
    assert "ignore previous instructions" not in (tmp_path / "audit.jsonl").read_text()


def test_redact_is_stable() -> None:
    digested = redact_arguments({"payload": {"a": 1}})
    assert digested["payload"] == redact_arguments({"payload": {"a": 1}})["payload"]


def test_mirror_failure_is_swallowed(tmp_path: Path) -> None:
    policy = load_policy(Path("deploy/policy.example.yaml"))

    def factory(_config: dict) -> object:
        raise RuntimeError("broker down")

    KafkaAuditMirror(policy, producer_factory=factory).mirror("local", {"status": "ok"})


def test_mirror_sends_the_record_not_the_client_config(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "canary-secret-value")
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "reader")
    path = tmp_path / "policy.yaml"
    path.write_text(
        "clusters:\n  local:\n    bootstrap_servers: localhost:9092\n"
        "    security_protocol: SASL_PLAINTEXT\n    sasl_mechanism: PLAIN\n"
        "    sasl_username_env: KAFKA_SASL_USERNAME\n"
        "    sasl_password_env: KAFKA_SASL_PASSWORD\n"
        "    group_allowlist: ['.*']\n    topic_allowlist: ['.*']\n"
        "audit:\n  jsonl_path: var/audit.jsonl\n  topic: kafkaops.audit\n"
    )
    policy = load_policy(path)
    seen: dict[str, object] = {}

    class Producer:
        def __init__(self, config: dict) -> None:
            seen["config"] = config

        def produce(self, topic: str, payload: bytes) -> None:
            seen["topic"] = topic
            seen["payload"] = payload

        def flush(self, timeout: float) -> None:
            seen["flushed"] = timeout

    KafkaAuditMirror(policy, producer_factory=Producer).mirror("local", {"status": "ok"})
    assert seen["topic"] == "kafkaops.audit"
    assert b"canary-secret-value" not in seen["payload"]
    assert seen["config"]["sasl.password"] == "canary-secret-value"
    assert seen["config"]["allow.auto.create.topics"] is False
