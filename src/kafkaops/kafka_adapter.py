from __future__ import annotations

import os
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Protocol

from confluent_kafka import (
    Consumer,
    ConsumerGroupTopicPartitions,
    KafkaError,
    KafkaException,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient, OffsetSpec

from kafkaops.config import Policy
from kafkaops.errors import ErrorCode, KafkaOpsError, tool_error
from kafkaops.models import ClusterFacts, GroupLag, PartitionFact

_STATE_NAMES = {
    "STABLE": "Stable",
    "EMPTY": "Empty",
    "PREPARING_REBALANCING": "PreparingRebalance",
    "PREPARING_REBALANCE": "PreparingRebalance",
    "COMPLETING_REBALANCING": "CompletingRebalance",
    "COMPLETING_REBALANCE": "CompletingRebalance",
    "DEAD": "Dead",
    "UNKNOWN": "Unknown",
}

_AUTH_CODES = {
    KafkaError.SASL_AUTHENTICATION_FAILED,
    KafkaError._AUTHENTICATION,
    KafkaError.CLUSTER_AUTHORIZATION_FAILED,
    KafkaError.GROUP_AUTHORIZATION_FAILED,
    KafkaError.TOPIC_AUTHORIZATION_FAILED,
    KafkaError.UNSUPPORTED_SASL_MECHANISM,
    KafkaError.ILLEGAL_SASL_STATE,
}
_TIMEOUT_CODES = {
    KafkaError._TIMED_OUT,
    KafkaError._TIMED_OUT_QUEUE,
    KafkaError._MSG_TIMED_OUT,
    KafkaError.REQUEST_TIMED_OUT,
}
_UNREACHABLE_CODES = {
    KafkaError._ALL_BROKERS_DOWN,
    KafkaError._TRANSPORT,
    KafkaError._RESOLVE,
    KafkaError._UNKNOWN_BROKER,
    KafkaError.BROKER_NOT_AVAILABLE,
}


def map_kafka_exception(exc: BaseException) -> KafkaOpsError:
    code = _error_code(exc)
    if code in _AUTH_CODES:
        return KafkaOpsError(
            tool_error(
                ErrorCode.AUTH_FAILED,
                "credentials rejected",
                "check the SASL environment variables named in the policy",
            )
        )
    if code in _TIMEOUT_CODES:
        return KafkaOpsError(
            tool_error(ErrorCode.TIMEOUT, "admin call timed out", "retry the same tool")
        )
    return KafkaOpsError(
        tool_error(
            ErrorCode.CLUSTER_UNREACHABLE,
            "broker unreachable",
            "check bootstrap_servers and that the broker is running",
        )
    )


def partition_lag(committed: int, end: int, begin: int) -> int:
    if committed < 0:
        return max(0, end - begin)
    return max(0, end - committed)


def normalize_group_state(state: object) -> str:
    raw = getattr(state, "name", None) or str(state or "UNKNOWN")
    key = str(raw).split(".")[-1].upper()
    return _STATE_NAMES.get(key, "Unknown")


@dataclass
class PartitionOffset:
    topic: str
    partition: int
    committed: int
    end_offset: int


@dataclass
class GroupOffsetSnapshot:
    group: str
    state: str
    members: int
    partitions: list[PartitionOffset]


@dataclass
class MessageRow:
    """A single message read from a partition at or after a given offset."""

    topic: str
    partition: int
    offset: int
    key: str | None
    value: bytes
    headers: list[tuple[str, str]] | None
    size_bytes: int
    timestamp_ms: float | None = None


class ClusterReader(Protocol):
    def read_cluster(self, cluster: str) -> ClusterFacts: ...

    def read_groups(self, cluster: str) -> list[GroupLag]: ...

    def read_group_partitions(self, cluster: str, group_id: str) -> GroupOffsetSnapshot: ...

    def read_messages(
        self, cluster: str, topic: str, partition: int, offset: int, count: int
    ) -> list[MessageRow]: ...


class ConfluentReadAdapter:
    def __init__(
        self,
        policy: Policy,
        admin_factory: Callable[[dict[str, object]], object] | None = None,
        consumer_factory: Callable[[dict[str, object]], object] | None = None,
    ) -> None:
        self.policy = policy
        self._admin_factory = admin_factory or _default_admin
        self._consumer_factory = consumer_factory or _default_consumer
        _ensure_offset_specs()

    def read_cluster(self, cluster_name: str) -> ClusterFacts:
        cluster = self.policy.require_cluster(cluster_name)
        admin = self._admin_factory(cluster.client_config())
        try:
            metadata = admin.list_topics(timeout=cluster.call_timeout_seconds)  # type: ignore[attr-defined]
        except KafkaOpsError:
            raise
        except Exception as exc:
            raise map_kafka_exception(exc) from exc
        brokers = getattr(metadata, "brokers", {}) or {}
        if len(brokers) == 0:
            raise KafkaOpsError(
                tool_error(
                    ErrorCode.CLUSTER_UNREACHABLE,
                    "broker unreachable",
                    "check bootstrap_servers and that the broker is running",
                )
            )
        controller_id = getattr(metadata, "controller_id", -1)
        controller = None
        if isinstance(controller_id, int) and controller_id >= 0:
            controller = controller_id
        partitions: list[PartitionFact] = []
        for topic_name, topic in (getattr(metadata, "topics", {}) or {}).items():
            if str(topic_name).startswith("__"):
                continue
            if getattr(topic, "error", None) is not None and not getattr(topic, "partitions", None):
                continue
            if not self.policy.topic_allowed(cluster_name, str(topic_name)):
                continue
            for partition in (getattr(topic, "partitions", {}) or {}).values():
                replicas = list(getattr(partition, "replicas", []) or [])
                isrs = list(getattr(partition, "isrs", []) or [])
                leader = getattr(partition, "leader", -1)
                partitions.append(
                    PartitionFact(
                        topic=str(topic_name),
                        partition=int(getattr(partition, "id", 0)),
                        under_replicated=bool(replicas) and len(isrs) < len(replicas),
                        offline=not isinstance(leader, int) or leader < 0,
                    )
                )
        partitions.sort(key=lambda item: (item.topic, item.partition))
        return ClusterFacts(brokers=len(brokers), controller=controller, partitions=partitions)

    def read_groups(self, cluster_name: str) -> list[GroupLag]:
        cluster = self.policy.require_cluster(cluster_name)
        admin = self._admin_factory(cluster.client_config())
        deadline = time.monotonic() + cluster.call_timeout_seconds
        try:
            listed = _result(
                admin.list_consumer_groups(request_timeout=_remaining(deadline)),  # type: ignore[attr-defined]
                deadline,
            )
        except KafkaOpsError:
            raise
        except Exception as exc:
            raise map_kafka_exception(exc) from exc
        valid = list(getattr(listed, "valid", []) or [])
        errors = list(getattr(listed, "errors", []) or [])
        if not valid and errors:
            raise map_kafka_exception(errors[0])
        group_ids = [
            listing.group_id
            for listing in valid
            if self.policy.group_allowed(cluster_name, listing.group_id)
        ]
        if not group_ids:
            return []
        try:
            described = admin.describe_consumer_groups(  # type: ignore[attr-defined]
                group_ids, request_timeout=_remaining(deadline)
            )
        except KafkaOpsError:
            raise
        except Exception as exc:
            raise map_kafka_exception(exc) from exc

        collected: list[GroupLag] = []
        for group_id in group_ids:
            if time.monotonic() >= deadline:
                raise _timeout(collected)
            try:
                description = _result(described[group_id], deadline)
                lag = self._group_lag(admin, group_id, deadline)
            except KafkaOpsError as exc:
                if exc.tool_error.code == ErrorCode.TIMEOUT and collected:
                    raise _timeout(collected) from exc
                raise
            except Exception as exc:
                mapped = map_kafka_exception(exc)
                if mapped.tool_error.code == ErrorCode.TIMEOUT and collected:
                    raise _timeout(collected) from exc
                raise mapped from exc
            members = getattr(description, "members", []) or []
            collected.append(
                GroupLag(
                    group=group_id,
                    state=normalize_group_state(getattr(description, "state", None)),
                    members=len(members),
                    lag=lag,
                )
            )
        return collected

    def _group_lag(self, admin: object, group_id: str, deadline: float) -> int:
        request = [ConsumerGroupTopicPartitions(group_id)]
        futures = admin.list_consumer_group_offsets(  # type: ignore[attr-defined]
            request, request_timeout=_remaining(deadline)
        )
        future = futures.get(group_id)
        if future is None:
            future = next(iter(futures.values()))
        described = _result(future, deadline)
        committed_rows = list(getattr(described, "topic_partitions", []) or [])
        if not committed_rows:
            return 0
        latest_spec = OffsetSpec.latest()
        earliest_spec = OffsetSpec.earliest()
        latest_query = {
            TopicPartition(row.topic, row.partition): latest_spec for row in committed_rows
        }
        earliest_query = {
            TopicPartition(row.topic, row.partition): earliest_spec for row in committed_rows
        }
        latest = _resolve_offsets(admin, latest_query, deadline)
        earliest = _resolve_offsets(admin, earliest_query, deadline)
        total = 0
        for row in committed_rows:
            key = (row.topic, row.partition)
            committed = int(getattr(row, "offset", -1))
            total += partition_lag(committed, latest.get(key, 0), earliest.get(key, 0))
        return total

    def read_group_partitions(self, cluster_name: str, group_id: str) -> GroupOffsetSnapshot:
        cluster = self.policy.require_cluster(cluster_name)
        admin = self._admin_factory(cluster.client_config())
        deadline = time.monotonic() + cluster.call_timeout_seconds
        try:
            described = _result(
                admin.describe_consumer_groups(  # type: ignore[attr-defined]
                    [group_id], request_timeout=_remaining(deadline)
                )[group_id],
                deadline,
            )
        except KafkaOpsError:
            raise
        except Exception as exc:
            raise map_kafka_exception(exc) from exc
        members = getattr(described, "members", []) or []
        state = normalize_group_state(getattr(described, "state", None))
        try:
            futures = admin.list_consumer_group_offsets(  # type: ignore[attr-defined]
                [ConsumerGroupTopicPartitions(group_id)], request_timeout=_remaining(deadline)
            )
            future = futures.get(group_id)
            if future is None:
                future = next(iter(futures.values()))
            described_offsets = _result(future, deadline)
        except KafkaOpsError:
            raise
        except Exception as exc:
            raise map_kafka_exception(exc) from exc
        committed_rows = list(getattr(described_offsets, "topic_partitions", []) or [])
        partitions: list[PartitionOffset] = []
        if committed_rows:
            latest_query = {
                TopicPartition(row.topic, row.partition): OffsetSpec.latest() for row in committed_rows
            }
            latest = _resolve_offsets(admin, latest_query, deadline)
            for row in committed_rows:
                key = (row.topic, row.partition)
                committed = int(getattr(row, "offset", -1))
                partitions.append(
                    PartitionOffset(
                        topic=row.topic,
                        partition=row.partition,
                        committed=committed,
                        end_offset=int(latest.get(key, 0)),
                    )
                )
        partitions.sort(key=lambda item: (item.topic, item.partition))
        return GroupOffsetSnapshot(group=group_id, state=state, members=len(members), partitions=partitions)

    def read_messages(
        self, cluster_name: str, topic: str, partition: int, offset: int, count: int
    ) -> list[MessageRow]:
        """Read up to ``count`` messages from ``topic``/``partition`` starting at ``offset``.

        Uses a manual consumer assignment + seek so reads are bounded and
        deterministic. Offset is treated as next-offset semantics (the first
        message returned has ``msg.offset() >= offset``).
        """
        cluster = self.policy.require_cluster(cluster_name)
        if not self.policy.topic_allowed(cluster_name, topic):
            raise KafkaOpsError(
                tool_error(
                    ErrorCode.POLICY_DENIED,
                    "topic is not in the policy allowlist",
                    "use a topic name from the policy allowlist",
                )
            )
        count = max(1, min(int(count), 1000))
        config = dict(cluster.client_config())
        config["group.id"] = f"kafkaops-reader-{os.getpid()}-{time.time_ns()}"
        config.setdefault("enable.auto.commit", False)
        config.setdefault("auto.offset.reset", "none")
        consumer = self._consumer_factory(config)
        deadline = time.monotonic() + cluster.call_timeout_seconds
        target = TopicPartition(topic, partition, int(offset))
        try:
            consumer.assign([target])
            consumer.seek(target)
            messages: list[MessageRow] = []
            while len(messages) < count and time.monotonic() < deadline:
                msg = consumer.poll(_remaining(deadline))
                if msg is None:
                    break
                error = msg.error()
                if error is not None:
                    if error.code() == KafkaError._PARTITION_EOF:
                        break
                    raise KafkaOpsError(
                        tool_error(
                            _error_from_kafka_code(error.code()),
                            "message read failed",
                            "check the topic, partition, and offset",
                        )
                    )
                messages.append(_message_row(msg))
            return messages
        finally:
            try:
                consumer.close()
            except Exception:
                pass


def _resolve_offsets(
    admin: object, query: dict[TopicPartition, object], deadline: float
) -> dict[tuple[str, int], int]:
    futures = admin.list_offsets(query, request_timeout=_remaining(deadline))  # type: ignore[attr-defined]
    resolved: dict[tuple[str, int], int] = {}
    for partition, future in futures.items():
        info = _result(future, deadline)
        resolved[(partition.topic, partition.partition)] = int(getattr(info, "offset", 0))
    return resolved


def _timeout(collected: list[GroupLag]) -> KafkaOpsError:
    partial = {
        "groups": [_group_row(group) for group in collected],
        "truncated": True,
        "next_cursor": None,
    }
    return KafkaOpsError(
        tool_error(ErrorCode.TIMEOUT, "admin call timed out", "retry groups_summary"),
        partial=partial,
    )


def _group_row(group: GroupLag) -> dict[str, object]:
    return {
        "group": group.group,
        "state": group.state,
        "members": group.members,
        "lag": group.lag,
    }


def _result(future: object, deadline: float) -> object:
    result = getattr(future, "result", None)
    if result is None:
        return future
    try:
        return result(timeout=_remaining(deadline))
    except KafkaOpsError:
        raise
    except Exception as exc:
        raise map_kafka_exception(exc) from exc


def _remaining(deadline: float) -> float:
    return max(0.1, deadline - time.monotonic())


def _error_code(exc: BaseException) -> int | None:
    if isinstance(exc, KafkaException) and exc.args:
        err = exc.args[0]
        code = getattr(err, "code", None)
        if callable(code):
            value = code()
            return int(value) if isinstance(value, int) else None
    return None


def _default_admin(config: dict[str, object]) -> AdminClient:
    return AdminClient(config)


def _default_consumer(config: dict[str, object]) -> Consumer:
    return Consumer(config)


def _error_from_kafka_code(code: int | None) -> ErrorCode:
    if code in _AUTH_CODES:
        return ErrorCode.AUTH_FAILED
    if code in _TIMEOUT_CODES:
        return ErrorCode.TIMEOUT
    return ErrorCode.CLUSTER_UNREACHABLE


def _message_row(msg: object) -> MessageRow:
    key = msg.key()
    key_text: str | None = None
    if key is not None:
        key_text = key.decode("utf-8", errors="replace") if isinstance(key, bytes) else str(key)
    value = msg.value() or b""
    headers: list[tuple[str, str]] | None = None
    raw_headers = msg.headers()
    if raw_headers:
        headers = [
            (name, (val.decode("utf-8", errors="replace") if isinstance(val, bytes) else str(val or "")))
            for name, val in raw_headers
        ]
    timestamp_ms: float | None = None
    try:
        ts = msg.timestamp()
        if ts and ts[1] is not None:
            timestamp_ms = float(ts[1])
    except Exception:
        timestamp_ms = None
    return MessageRow(
        topic=msg.topic(),
        partition=msg.partition(),
        offset=msg.offset(),
        key=key_text,
        value=value,
        headers=headers,
        size_bytes=msg.len(),
        timestamp_ms=timestamp_ms,
    )


def _ensure_offset_specs() -> None:
    if OffsetSpec.latest() is None or OffsetSpec.earliest() is None:
        OffsetSpec._fill_values()
