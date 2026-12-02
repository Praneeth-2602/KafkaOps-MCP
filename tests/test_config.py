from pathlib import Path

import pytest

from kafkaops.config import load_policy
from kafkaops.errors import ErrorCode, KafkaOpsError
from kafkaops.server import policy_from_env


def test_example_policy_loads() -> None:
    policy = load_policy(Path("deploy/policy.example.yaml"))
    assert policy.clusters["local"].writes_enabled is False
    assert policy.sample_messages is False
    assert policy.thresholds.plan_expiry_minutes == 10
    assert policy.audit.topic == "kafkaops.audit"


def test_writes_default_off(tmp_path: Path) -> None:
    path = tmp_path / "policy.yaml"
    path.write_text(
        "clusters:\n  local:\n    bootstrap_servers: localhost:9092\n"
        "    group_allowlist: ['.*']\n    topic_allowlist: ['.*']\n"
    )
    policy = load_policy(path)
    assert policy.clusters["local"].writes_enabled is False


def test_inline_password_is_rejected(tmp_path: Path) -> None:
    path = tmp_path / "policy.yaml"
    path.write_text(
        "clusters:\n  local:\n    bootstrap_servers: localhost:9092\n"
        "    password: hunter2\n    group_allowlist: ['.*']\n    topic_allowlist: ['.*']\n"
    )
    with pytest.raises(ValueError, match="password"):
        load_policy(path)


def test_secret_must_be_an_env_var_name(tmp_path: Path) -> None:
    path = tmp_path / "policy.yaml"
    path.write_text(
        "clusters:\n  local:\n    bootstrap_servers: localhost:9092\n"
        "    security_protocol: SASL_SSL\n    sasl_mechanism: PLAIN\n"
        "    sasl_username_env: KAFKA_SASL_USERNAME\n"
        "    sasl_password_env: hunter2\n"
        "    group_allowlist: ['.*']\n    topic_allowlist: ['.*']\n"
    )
    with pytest.raises(ValueError, match="environment variable name"):
        load_policy(path)


def test_invalid_regex_fails_load(tmp_path: Path) -> None:
    path = tmp_path / "policy.yaml"
    path.write_text(
        "clusters:\n  local:\n    bootstrap_servers: localhost:9092\n"
        "    group_allowlist: ['[']\n    topic_allowlist: ['.*']\n"
    )
    with pytest.raises(ValueError, match="invalid regex"):
        load_policy(path)


def test_missing_policy_exits(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("KAFKAOPS_POLICY", str(tmp_path / "missing.yaml"))
    with pytest.raises(SystemExit):
        policy_from_env()


def test_unknown_cluster_is_denied() -> None:
    policy = load_policy(Path("deploy/policy.example.yaml"))
    with pytest.raises(KafkaOpsError) as caught:
        policy.require_cluster("other")
    assert caught.value.tool_error.code == ErrorCode.POLICY_DENIED


def test_sasl_config_reads_env_and_not_the_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "canary-secret-value")
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "reader")
    path = tmp_path / "policy.yaml"
    path.write_text(
        "clusters:\n  local:\n    bootstrap_servers: localhost:9092\n"
        "    security_protocol: SASL_PLAINTEXT\n    sasl_mechanism: PLAIN\n"
        "    sasl_username_env: KAFKA_SASL_USERNAME\n"
        "    sasl_password_env: KAFKA_SASL_PASSWORD\n"
        "    group_allowlist: ['.*']\n    topic_allowlist: ['.*']\n"
    )
    policy = load_policy(path)
    assert "canary-secret-value" not in path.read_text()
    config = policy.clusters["local"].client_config()
    assert config["sasl.password"] == "canary-secret-value"
    assert policy.clusters["local"].writes_enabled is False
