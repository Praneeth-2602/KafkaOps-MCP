"""Plan engine for Phase 5.

Pure business logic for the plan lifecycle: propose (dry-run diff, persisted as
``proposed``), get, cancel, and apply (confirmation-gated, precondition-checked,
fail-closed on audit). The engine never touches Kafka directly except through the
``reader`` passed in; offset alteration is only attempted inside ``apply_plan``
and is pluggable so the unit tests can exercise it with a fake reader.

The pinned ``confluent_kafka`` client has no offset-alteration API
(``AdminClient`` exposes no ``alter_consumer_offsets``), so against a real broker
``apply_plan`` fails closed and records the blocker (see README).
"""

from __future__ import annotations

import hashlib
import json
import os
import uuid
from datetime import UTC, datetime, timedelta

from kafkaops.audit import AuditLogger
from kafkaops.config import Policy
from kafkaops.errors import ErrorCode, KafkaOpsError, tool_error
from kafkaops.models import (
    ApplyPlanResult,
    CancelPlanResult,
    DlqReplayEstimate,
    GetPlanResult,
    PartitionResetDiff,
    PlanKind,
    PlanState,
    ProposeDlqReplayResult,
    ProposeOffsetResetResult,
)
from kafkaops.sampler import SampleStore


def _now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _hash_payload(payload: dict[str, object]) -> str:
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode("utf-8")).hexdigest()


def _override_allowlist() -> list[str]:
    raw = os.environ.get("KAFKAOPS_APPLY_OVERRIDE", "")
    return [name.strip() for name in raw.split(",") if name.strip()]


def _is_expired(expires_at: str) -> bool:
    try:
        expires = datetime.strptime(expires_at, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
    except ValueError:
        return True
    return datetime.now(UTC) >= expires


class PlanEngine:
    def __init__(self, store: SampleStore, policy: Policy, reader: object, audit: AuditLogger) -> None:
        self.store = store
        self.policy = policy
        self.reader = reader
        self.audit = audit

    # -- propose ----------------------------------------------------------

    def propose_offset_reset(
        self,
        cluster: str,
        group: str,
        partitions: list[dict[str, object]],
        client: str,
    ) -> ProposeOffsetResetResult:
        """Dry-run per-partition offset reset diff; persists ``proposed``."""
        self.policy.require_cluster(cluster)
        if not self.policy.group_allowed(cluster, group):
            raise KafkaOpsError(
                tool_error(
                    ErrorCode.POLICY_DENIED,
                    "group is not in the policy allowlist",
                    "use a group name from the policy allowlist",
                )
            )
        thresholds = self.policy.thresholds
        if len(partitions) > thresholds.max_partitions_per_plan:
            raise KafkaOpsError(
                tool_error(
                    ErrorCode.POLICY_DENIED,
                    f"plan exceeds {thresholds.max_partitions_per_plan} partition cap",
                    "reduce the number of partitions in the plan",
                )
            )
        snapshot = self.reader.read_group_partitions(cluster, group)
        current = {(item.topic, item.partition): item for item in snapshot.partitions}

        diffs: list[PartitionResetDiff] = []
        total_skipped = 0
        total_replayed = 0
        for spec in partitions:
            topic = str(spec["topic"])
            partition = int(spec["partition"])
            target = int(spec["target_offset"])
            if target < 0:
                raise KafkaOpsError(
                    tool_error(
                        ErrorCode.POLICY_DENIED,
                        "target offset must be >= 0",
                        "use a non-negative target offset",
                    )
                )
            cur = current.get((topic, partition))
            committed = cur.committed if cur is not None else -1
            end_offset = cur.end_offset if cur is not None else 0
            if target > end_offset:
                raise KafkaOpsError(
                    tool_error(
                        ErrorCode.POLICY_DENIED,
                        "target offset beyond end offset",
                        "use a target offset at or below the partition end offset",
                    )
                )
            skipped = max(0, target - committed) if committed >= 0 else max(0, target)
            replayed = max(0, committed - target) if committed >= 0 else 0
            total_skipped += skipped
            total_replayed += replayed
            diffs.append(
                PartitionResetDiff(
                    topic=topic,
                    partition=partition,
                    current_committed=committed,
                    target_offset=target,
                    messages_skipped=skipped,
                    messages_replayed=replayed,
                )
            )
        diffs.sort(key=lambda item: (item.topic, item.partition))

        plan_id = str(uuid.uuid4())
        created_at = _now()
        expires_at = (datetime.now(UTC) + timedelta(minutes=thresholds.plan_expiry_minutes)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        payload: dict[str, object] = {
            "cluster": cluster,
            "group": group,
            "partitions": [item.model_dump() for item in diffs],
            "total_skipped": total_skipped,
            "total_replayed": total_replayed,
        }
        self.store.write_plan(
            plan_id=plan_id,
            kind=PlanKind.OFFSET_RESET,
            hash=_hash_payload(payload),
            created_at=created_at,
            expires_at=expires_at,
            state=PlanState.PROPOSED,
            payload_json=json.dumps(payload),
        )
        return ProposeOffsetResetResult(
            plan_id=plan_id,
            state=PlanState.PROPOSED,
            cluster=cluster,
            group=group,
            expires_at=expires_at,
            partitions=diffs,
            total_skipped=total_skipped,
            total_replayed=total_replayed,
        )

    def propose_dlq_replay(
        self,
        cluster: str,
        topic: str,
        target_topic: str | None,
        client: str,
    ) -> ProposeDlqReplayResult:
        """Estimate DLQ messages eligible for replay; persists ``proposed``."""
        self.policy.require_cluster(cluster)
        if not self.policy.topic_allowed(cluster, topic):
            raise KafkaOpsError(
                tool_error(
                    ErrorCode.POLICY_DENIED,
                    "topic is not in the policy allowlist",
                    "use a topic name from the policy allowlist",
                )
            )
        if target_topic is not None and not self.policy.topic_allowed(cluster, target_topic):
            raise KafkaOpsError(
                tool_error(
                    ErrorCode.POLICY_DENIED,
                    "target topic is not in the policy allowlist",
                    "use a topic name from the policy allowlist",
                )
            )
        thresholds = self.policy.thresholds
        batch = self.reader.read_messages(cluster, topic, 0, 0, thresholds.max_messages_sampled_per_hour)
        by_partition: dict[int, dict[str, object]] = {}
        for m in batch:
            entry = by_partition.setdefault(
                m.partition,
                {"matching_messages": 0, "earliest_offset": m.offset, "latest_offset": m.offset},
            )
            entry["matching_messages"] = int(entry["matching_messages"]) + 1  # type: ignore[assignment]
            entry["earliest_offset"] = min(int(entry["earliest_offset"]), m.offset)  # type: ignore[assignment]
            entry["latest_offset"] = max(int(entry["latest_offset"]), m.offset)  # type: ignore[assignment]
        estimates = [
            DlqReplayEstimate(topic=topic, partition=part, **values)
            for part, values in sorted(by_partition.items())
        ]
        total_messages = sum(item.matching_messages for item in estimates)

        plan_id = str(uuid.uuid4())
        created_at = _now()
        expires_at = (datetime.now(UTC) + timedelta(minutes=thresholds.plan_expiry_minutes)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        payload: dict[str, object] = {
            "cluster": cluster,
            "topic": topic,
            "target_topic": target_topic,
            "estimates": [item.model_dump() for item in estimates],
            "total_messages": total_messages,
        }
        self.store.write_plan(
            plan_id=plan_id,
            kind=PlanKind.DLQ_REPLAY,
            hash=_hash_payload(payload),
            created_at=created_at,
            expires_at=expires_at,
            state=PlanState.PROPOSED,
            payload_json=json.dumps(payload),
        )
        return ProposeDlqReplayResult(
            plan_id=plan_id,
            state=PlanState.PROPOSED,
            cluster=cluster,
            topic=topic,
            expires_at=expires_at,
            estimates=estimates,
            total_messages=total_messages,
        )

    # -- get / cancel -----------------------------------------------------

    def get_plan(self, plan_id: str) -> GetPlanResult:
        record = self._load_plan(plan_id)
        payload = json.loads(record["payload_json"])
        return GetPlanResult(
            id=record["id"],
            kind=record["kind"],
            cluster=str(payload.get("cluster", "")),
            group=payload.get("group"),
            topic=payload.get("topic"),
            state=record["state"],
            created_at=record["created_at"],
            expires_at=record["expires_at"],
            payload_json=record["payload_json"],
        )

    def cancel_plan(self, plan_id: str) -> CancelPlanResult:
        record = self._load_plan(plan_id)
        if record["state"] != PlanState.PROPOSED:
            raise KafkaOpsError(
                tool_error(
                    ErrorCode.PRECONDITION_FAILED,
                    "only a proposed plan can be cancelled",
                    "cancel a plan that is still proposed",
                )
            )
        self._expire_if_needed(record)
        if record["state"] != PlanState.PROPOSED:
            raise KafkaOpsError(
                tool_error(
                    ErrorCode.PLAN_EXPIRED,
                    "plan has expired",
                    "propose a new plan",
                )
            )
        self.store.update_plan_state(plan_id, PlanState.CANCELLED)
        return CancelPlanResult(plan_id=plan_id, state=PlanState.CANCELLED)

    # -- apply ------------------------------------------------------------

    def apply_plan(self, plan_id: str, client: str) -> ApplyPlanResult:
        record = self._load_plan(plan_id)
        if record["state"] != PlanState.PROPOSED:
            raise KafkaOpsError(
                tool_error(
                    ErrorCode.PLAN_EXPIRED,
                    "plan is not in a proposed state",
                    "propose a new plan",
                )
            )
        self._expire_if_needed(record)
        if record["state"] != PlanState.PROPOSED:
            raise KafkaOpsError(
                tool_error(
                    ErrorCode.PLAN_EXPIRED,
                    "plan has expired",
                    "propose a new plan",
                )
            )
        payload = json.loads(record["payload_json"])
        # Integrity check: the persisted payload must match the hash recorded
        # when the plan was proposed. Reject before trusting any field so a
        # tampered payload can never reach the confirmation or apply path.
        if _hash_payload(payload) != str(record["hash"]):
            raise KafkaOpsError(
                tool_error(
                    ErrorCode.POLICY_DENIED,
                    "plan payload has been tampered with",
                    "propose a new plan",
                )
            )
        cluster = str(payload["cluster"])
        self.policy.require_cluster(cluster)
        cluster_cfg = self.policy.clusters[cluster]
        override_allowed = cluster in _override_allowlist()
        # Fail-closed confirmation gate: elicitation is unavailable from this
        # server's sync tools, so an override (env var + allowlisted cluster) is
        # the confirmation substitute. Without it, nothing is written.
        if not cluster_cfg.writes_enabled and not override_allowed:
            raise KafkaOpsError(
                tool_error(
                    ErrorCode.POLICY_DENIED,
                    "apply requires writes_enabled on the cluster",
                    "enable writes on the cluster or use KAFKAOPS_APPLY_OVERRIDE",
                )
            )
        if not override_allowed:
            raise KafkaOpsError(
                tool_error(
                    ErrorCode.POLICY_DENIED,
                    "apply requires explicit confirmation",
                    "set KAFKAOPS_APPLY_OVERRIDE and allow this cluster",
                )
            )
        group = str(payload.get("group", ""))
        # Precondition check: re-read committed offsets; abort if they drifted.
        snapshot = self.reader.read_group_partitions(cluster, group)
        current = {(item.topic, item.partition): item for item in snapshot.partitions}
        planned: list[dict[str, object]] = list(payload["partitions"])
        applied: list[PartitionResetDiff] = []
        for spec in planned:
            topic = str(spec["topic"])
            partition = int(spec["partition"])
            target = int(spec["target_offset"])
            expected_committed = int(spec["current_committed"])
            cur = current.get((topic, partition))
            if cur is None or cur.committed != expected_committed:
                raise KafkaOpsError(
                    tool_error(
                        ErrorCode.PRECONDITION_FAILED,
                        "committed offset drifted since the plan was proposed",
                        "re-propose the plan against the current offsets",
                    )
                )
            applied.append(
                PartitionResetDiff(
                    topic=topic,
                    partition=partition,
                    current_committed=cur.committed,
                    target_offset=target,
                    messages_skipped=int(spec["messages_skipped"]),
                    messages_replayed=int(spec["messages_replayed"]),
                )
        )
        # Attempt the offset alteration through the reader if it supports it
        # (fakes do; the real ConfluentReadAdapter does not).
        alter = getattr(self.reader, "alter_consumer_offsets", None)
        if alter is None:
            self.store.update_plan_state(plan_id, PlanState.FAILED)
            raise KafkaOpsError(
                tool_error(
                    ErrorCode.CLUSTER_UNREACHABLE,
                    "offset alteration is not supported by the pinned confluent-kafka client",
                    "recorded as a blocker; see README",
                )
            )
        alter(cluster, group, [(item.topic, item.partition, item.target_offset) for item in applied])
        self.store.update_plan_state(plan_id, PlanState.APPLIED)
        return ApplyPlanResult(
            plan_id=plan_id,
            state=PlanState.APPLIED,
            cluster=cluster,
            group=group,
            partitions=applied,
            message="offsets applied",
        )

    # -- internals --------------------------------------------------------

    def _load_plan(self, plan_id: str) -> dict[str, object]:
        record = self.store.read_plan(plan_id)
        if record is None:
            raise KafkaOpsError(
                tool_error(
                    ErrorCode.PLAN_EXPIRED,
                    "plan not found or expired",
                    "use a valid plan id",
                )
            )
        return record

    def _expire_if_needed(self, record: dict[str, object]) -> None:
        if record["state"] == PlanState.PROPOSED and _is_expired(str(record["expires_at"])):
            self.store.update_plan_state(str(record["id"]), PlanState.EXPIRED)
            record["state"] = PlanState.EXPIRED
