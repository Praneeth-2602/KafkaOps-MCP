from __future__ import annotations

from kafkaops.config import Policy, load_policy
from kafkaops.errors import ErrorCode, KafkaOpsError, tool_error
from kafkaops.kafka_adapter import (
    GroupOffsetSnapshot,
    MessageRow,
    PartitionOffset,
)
from kafkaops.models import ClusterFacts, GroupLag


class MemoryReader:
    def __init__(
        self,
        facts: ClusterFacts | None = None,
        groups: list[GroupLag] | None = None,
        group_partitions: dict[str, list[dict[str, object]]] | None = None,
        messages: dict[tuple[str, int], list[MessageRow]] | None = None,
        error: Exception | None = None,
    ) -> None:
        self.facts = facts or ClusterFacts(brokers=1, controller=1, partitions=[])
        self.groups = groups or []
        self.group_partitions = group_partitions or {}
        self.messages = messages or {}
        self.error = error

    def read_cluster(self, cluster: str) -> ClusterFacts:
        if self.error:
            raise self.error
        return self.facts

    def read_groups(self, cluster: str) -> list[GroupLag]:
        if self.error:
            raise self.error
        return self.groups

    def read_group_partitions(self, cluster: str, group_id: str) -> GroupOffsetSnapshot:
        if self.error:
            raise self.error
        rows = self.group_partitions.get(group_id, [])
        partitions = [
            PartitionOffset(
                topic=row["topic"],
                partition=int(row["partition"]),
                committed=int(row.get("committed", 0)),
                end_offset=int(row.get("end_offset", 0)),
            )
            for row in rows
        ]
        partitions.sort(key=lambda item: (item.topic, item.partition))
        return GroupOffsetSnapshot(group=group_id, state="Stable", members=0, partitions=partitions)

    def read_messages(
        self, cluster: str, topic: str, partition: int, offset: int, count: int
    ) -> list[MessageRow]:
        if self.error:
            raise self.error
        stored = self.messages.get((topic, partition), [])
        result = [row for row in stored if row.offset >= offset][: int(count)]
        return result

    def alter_consumer_offsets(
        self, cluster: str, group_id: str, assignments: list[tuple[str, int, int]]
    ) -> None:
        """Mutate committed offsets in place so apply_plan can be exercised against the fake."""
        if self.error:
            raise self.error
        rows = self.group_partitions.setdefault(group_id, [])
        by_key = {(row["topic"], int(row["partition"])): row for row in rows}
        for topic, partition, offset in assignments:
            key = (topic, int(partition))
            if key not in by_key:
                raise KafkaOpsError(
                    tool_error(
                        ErrorCode.GROUP_NOT_FOUND,
                        "partition is not known to the fake reader",
                        "propose against partitions the reader tracks",
                    )
                )
            by_key[key]["committed"] = int(offset)


class RecordingMirror:
    def __init__(self, fail: bool = False) -> None:
        self.fail = fail
        self.calls: list[tuple[str | None, dict[str, object]]] = []

    def mirror(self, cluster: str | None, record: dict[str, object]) -> None:
        if self.fail:
            raise RuntimeError("audit topic down")
        self.calls.append((cluster, record))


class Obj:
    def __init__(self, **kwargs: object) -> None:
        self.__dict__.update(kwargs)


class Immediate:
    def __init__(self, value: object = None, error: Exception | None = None) -> None:
        self._value = value
        self._error = error

    def result(self, timeout: float | None = None) -> object:
        if self._error:
            raise self._error
        return self._value


def policy_text(**overrides: object) -> str:
    cluster = {
        "bootstrap_servers": "localhost:9092",
        "security_protocol": "PLAINTEXT",
        "writes_enabled": False,
        "group_allowlist": [".*"],
        "topic_allowlist": [".*"],
    }
    cluster.update(overrides)  # type: ignore[arg-type]
    import yaml

    return yaml.safe_dump({"clusters": {"local": cluster}})


def load_text(text: str, tmp_path) -> Policy:
    path = tmp_path / "policy.yaml"
    path.write_text(text)
    return load_policy(path)


def boom(code_error: KafkaOpsError) -> MemoryReader:
    return MemoryReader(error=code_error)
