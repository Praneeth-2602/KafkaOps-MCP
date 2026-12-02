from __future__ import annotations

import hashlib
import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

from kafkaops.config import Policy

logger = logging.getLogger("kafkaops.audit")

_HASHED_KEYS = {
    "payload",
    "value",
    "untrusted_data",
    "headers",
    "password",
    "sasl_password",
    "sasl.password",
}


def redact_arguments(value: object) -> object:
    if isinstance(value, dict):
        redacted: dict[str, object] = {}
        for key, item in value.items():
            if str(key).lower() in _HASHED_KEYS:
                encoded = json.dumps(item, sort_keys=True, default=str).encode()
                redacted[str(key)] = hashlib.sha256(encoded).hexdigest()
            else:
                redacted[str(key)] = redact_arguments(item)
        return redacted
    if isinstance(value, list):
        return [redact_arguments(item) for item in value]
    return value


def scrub(value: object, secrets: list[str]) -> object:
    if isinstance(value, str):
        for secret in secrets:
            if secret:
                value = value.replace(secret, "***")
        return value
    if isinstance(value, dict):
        return {key: scrub(item, secrets) for key, item in value.items()}
    if isinstance(value, list):
        return [scrub(item, secrets) for item in value]
    return value


class AuditLogger:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)

    def write(
        self,
        *,
        client: str,
        tool: str,
        arguments: dict[str, object],
        status: str,
        plan_id: str | None,
        elapsed_ms: float,
    ) -> dict[str, object]:
        record: dict[str, object] = {
            "ts": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "client": client,
            "tool": tool,
            "arguments": redact_arguments(arguments),
            "status": status,
            "plan_id": plan_id,
            "elapsed_ms": round(elapsed_ms, 1),
        }
        self.path.parent.mkdir(parents=True, exist_ok=True)
        line = json.dumps(record, sort_keys=True, separators=(",", ":"))
        with self.path.open("a", encoding="utf-8") as handle:
            handle.write(line + "\n")
        return record


class AuditMirror(Protocol):
    def mirror(self, cluster: str | None, record: dict[str, object]) -> None: ...


class NullAuditMirror:
    def mirror(self, cluster: str | None, record: dict[str, object]) -> None:
        return None


class KafkaAuditMirror:
    """Best-effort copy of an audit line onto kafkaops.audit. Failures are ignored."""

    def __init__(self, policy: Policy, producer_factory: object | None = None) -> None:
        self.policy = policy
        self._producer_factory = producer_factory

    def mirror(self, cluster: str | None, record: dict[str, object]) -> None:
        topic = self.policy.audit.topic
        if cluster is None or not topic or cluster not in self.policy.clusters:
            return
        try:
            from confluent_kafka import Producer

            config = dict(self.policy.clusters[cluster].client_config())
            config["allow.auto.create.topics"] = False
            factory = self._producer_factory or Producer
            producer = factory(config)
            payload = json.dumps(record, sort_keys=True, separators=(",", ":")).encode()
            producer.produce(topic, payload)
            producer.flush(1)
        except Exception as exc:
            logger.debug("audit mirror skipped (%s)", type(exc).__name__)
