from __future__ import annotations

import os
import re
from functools import cached_property
from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

from kafkaops.errors import ErrorCode, KafkaOpsError, tool_error

_ENV_NAME = re.compile(r"^[A-Z_][A-Z0-9_]*$")
_CLUSTER_NAME = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
_PROTOCOLS = {"PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"}


class ClusterConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    bootstrap_servers: str = Field(min_length=1)
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: str | None = None
    sasl_username_env: str | None = None
    sasl_password_env: str | None = None
    ssl_ca_location: str | None = None
    writes_enabled: bool = False
    call_timeout_seconds: float = Field(default=10, gt=0, le=60)
    group_allowlist: list[str] = Field(default_factory=list)
    topic_allowlist: list[str] = Field(default_factory=list)

    @field_validator("security_protocol")
    @classmethod
    def known_protocol(cls, value: str) -> str:
        if value not in _PROTOCOLS:
            raise ValueError(f"security_protocol must be one of {sorted(_PROTOCOLS)}")
        return value

    @field_validator("sasl_username_env", "sasl_password_env")
    @classmethod
    def env_var_name(cls, value: str | None) -> str | None:
        if value is None:
            return None
        if not _ENV_NAME.fullmatch(value):
            raise ValueError("must be an environment variable name like KAFKA_SASL_PASSWORD")
        return value

    @field_validator("group_allowlist", "topic_allowlist")
    @classmethod
    def compile_patterns(cls, value: list[str]) -> list[str]:
        for pattern in value:
            try:
                re.compile(pattern)
            except re.error as exc:
                raise ValueError(f"invalid regex: {pattern}") from exc
        return value

    def model_post_init(self, context: object) -> None:
        if self.security_protocol.startswith("SASL"):
            missing = [
                name
                for name, present in (
                    ("sasl_mechanism", self.sasl_mechanism),
                    ("sasl_username_env", self.sasl_username_env),
                    ("sasl_password_env", self.sasl_password_env),
                )
                if not present
            ]
            if missing:
                raise ValueError(f"SASL protocol requires {', '.join(missing)}")

    @cached_property
    def group_patterns(self) -> list[re.Pattern[str]]:
        return [re.compile(pattern) for pattern in self.group_allowlist]

    @cached_property
    def topic_patterns(self) -> list[re.Pattern[str]]:
        return [re.compile(pattern) for pattern in self.topic_allowlist]

    def client_config(self) -> dict[str, str | int | float | bool]:
        timeout_ms = int(self.call_timeout_seconds * 1000)
        config: dict[str, str | int | float | bool] = {
            "bootstrap.servers": self.bootstrap_servers,
            "security.protocol": self.security_protocol,
            "client.id": "kafkaops-mcp",
            "socket.timeout.ms": timeout_ms,
            "socket.connection.setup.timeout.ms": timeout_ms,
        }
        if self.ssl_ca_location:
            config["ssl.ca.location"] = self.ssl_ca_location
        if not self.security_protocol.startswith("SASL"):
            return config
        username = os.environ.get(self.sasl_username_env or "")
        password = os.environ.get(self.sasl_password_env or "")
        if not username or not password:
            raise KafkaOpsError(
                tool_error(
                    ErrorCode.AUTH_FAILED,
                    "credentials rejected",
                    "set the SASL environment variables named in the policy",
                )
            )
        config["sasl.mechanism"] = self.sasl_mechanism or ""
        config["sasl.username"] = username
        config["sasl.password"] = password
        return config


class Thresholds(BaseModel):
    model_config = ConfigDict(extra="forbid")

    lag_small_messages: int = Field(default=100, ge=0)
    consume_near_zero_per_sec: float = Field(default=1, ge=0)
    skew_share: float = Field(default=0.6, gt=0, le=1)
    member_set_changes: int = Field(default=2, ge=1)
    window_seconds: int = Field(default=60, ge=1, le=300)
    sample_retention_hours: int = Field(default=24, ge=1)
    plan_expiry_minutes: int = 10
    max_partitions_per_plan: int = Field(default=64, ge=1)
    max_messages_sampled_per_hour: int = Field(default=5000, ge=1)
    sampler_timeout_seconds: float = Field(default=5, gt=0)

    @field_validator("plan_expiry_minutes")
    @classmethod
    def fixed_expiry(cls, value: int) -> int:
        if value != 10:
            raise ValueError("plan expiry is fixed at 10 minutes")
        return value


class AuditConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    jsonl_path: str = "var/audit.jsonl"
    sample_db_path: str = "var/kafkaops.db"
    topic: str | None = "kafkaops.audit"


class Policy(BaseModel):
    model_config = ConfigDict(extra="forbid")

    clusters: dict[str, ClusterConfig]
    thresholds: Thresholds = Field(default_factory=Thresholds)
    audit: AuditConfig = Field(default_factory=AuditConfig)
    sample_messages: bool = False

    @field_validator("clusters")
    @classmethod
    def named_clusters(cls, value: dict[str, ClusterConfig]) -> dict[str, ClusterConfig]:
        if not value:
            raise ValueError("at least one cluster is required")
        for name in value:
            if not _CLUSTER_NAME.fullmatch(name):
                raise ValueError(f"invalid cluster name: {name}")
        return value

    def require_cluster(self, name: str) -> ClusterConfig:
        found = self.clusters.get(name)
        if found is None:
            raise KafkaOpsError(
                tool_error(
                    ErrorCode.POLICY_DENIED,
                    "cluster is not in the policy",
                    "use a cluster name from the policy",
                )
            )
        return found

    def group_allowed(self, cluster: str, group: str) -> bool:
        patterns = self.require_cluster(cluster).group_patterns
        return any(pattern.fullmatch(group) for pattern in patterns)

    def topic_allowed(self, cluster: str, topic: str) -> bool:
        patterns = self.require_cluster(cluster).topic_patterns
        return any(pattern.fullmatch(topic) for pattern in patterns)

    def password_values(self) -> list[str]:
        found: list[str] = []
        for cluster in self.clusters.values():
            env_name = cluster.sasl_password_env
            if not env_name:
                continue
            value = os.environ.get(env_name)
            if value:
                found.append(value)
        return found


def load_policy(path: str | Path) -> Policy:
    try:
        text = Path(path).read_text()
    except OSError:
        raise
    try:
        raw = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise ValueError("policy YAML is invalid") from exc
    if not isinstance(raw, dict):
        raise ValueError("policy file must be a mapping")
    try:
        return Policy.model_validate(raw)
    except ValidationError as exc:
        parts = []
        for err in exc.errors():
            loc = ".".join(str(item) for item in err["loc"])
            parts.append(f"{loc}: {err['msg']}")
        raise ValueError("invalid policy: " + "; ".join(parts)) from exc
