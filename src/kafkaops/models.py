from enum import StrEnum

from pydantic import BaseModel, ConfigDict


class PartitionRef(BaseModel):
    model_config = ConfigDict(extra="forbid")

    topic: str
    partition: int


class PartitionFact(BaseModel):
    model_config = ConfigDict(extra="forbid")

    topic: str
    partition: int
    under_replicated: bool
    offline: bool


class ClusterFacts(BaseModel):
    model_config = ConfigDict(extra="forbid")

    brokers: int
    controller: int | None
    partitions: list[PartitionFact]


class GroupLag(BaseModel):
    model_config = ConfigDict(extra="forbid")

    group: str
    state: str
    members: int
    lag: int


class GroupRow(BaseModel):
    model_config = ConfigDict(extra="forbid")

    group: str
    state: str
    members: int
    lag: int


class ErrorBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    code: str
    retryable: bool
    message: str
    hint: str


class ErrorEnvelope(BaseModel):
    model_config = ConfigDict(extra="forbid")

    error: ErrorBody
    partial: dict


class ServerInfoResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str
    mcp_sdk: str
    clusters: list[str]
    writes_enabled: dict[str, bool]


class ClusterOverviewResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    cluster: str
    brokers: int
    controller: int | None
    topics: int
    partitions: int
    under_replicated_count: int
    offline_count: int
    under_replicated: list[PartitionRef]
    offline: list[PartitionRef]
    next_cursor: str | None
    truncated: bool


class GroupsSummaryResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    cluster: str
    groups: list[GroupRow]
    next_cursor: str | None
    truncated: bool


class Verdict(StrEnum):
    HEALTHY = "healthy"
    SLOW = "slow"
    STUCK = "stuck"
    REBALANCING = "rebalancing"
    NO_CONSUMERS = "no_consumers"
    SKEWED = "skewed"
    UNKNOWN = "unknown"


class Confidence(StrEnum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"


class PartitionEvidence(BaseModel):
    model_config = ConfigDict(extra="forbid")

    topic: str
    partition: int
    lag: int
    committed_frozen: bool


class Evidence(BaseModel):
    model_config = ConfigDict(extra="forbid")

    total_lag: int
    produce_rate: float
    consume_rate: float
    net_growth: float
    time_to_drain_seconds: float | None
    skew_share: float
    group_state: str
    members: int
    churn: bool
    top_partitions: list[PartitionEvidence]
    possible_poison_offset: int | None = None


class DiagnoseGroupResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    verdict: Verdict
    confidence: Confidence
    window_seconds: int
    samples: int
    evidence: Evidence
    secondary: list[Verdict]
    next: list[str]


class LagTrendPoint(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ts: str
    total_lag: int


class LagTrendResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    cluster: str
    group: str | None = None
    topic: str | None = None
    points: list[LagTrendPoint]
    next_cursor: str | None = None
    truncated: bool = False


class PartitionLag(BaseModel):
    model_config = ConfigDict(extra="forbid")

    topic: str
    partition: int
    group: str
    lag: int
    share: float


class HotPartitionsResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    cluster: str
    partitions: list[PartitionLag]
    next_cursor: str | None = None
    truncated: bool = False


class TopicPartitionFact(BaseModel):
    model_config = ConfigDict(extra="forbid")

    topic: str
    partition: int
    under_replicated: bool
    offline: bool
    leader: int | None = None


class TopicHealthResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    cluster: str
    topic: str
    partitions: list[TopicPartitionFact]
    under_replicated_count: int
    offline_count: int


class IdleTopic(BaseModel):
    model_config = ConfigDict(extra="forbid")

    topic: str
    partitions: int
    last_end_offset: int
    end_offset_stable: bool


class IdleTopicsResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    cluster: str
    topics: list[IdleTopic]
    next_cursor: str | None = None
    truncated: bool = False


class DlqEntry(BaseModel):
    model_config = ConfigDict(extra="forbid")

    error_class: str
    count: int
    first_seen: str | None = None
    last_seen: str | None = None
    max_size_bytes: int


class InspectDlqResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    cluster: str
    topic: str
    entries: list[DlqEntry]
    total_messages: int
    payloads_included: bool = False
    next_cursor: str | None = None
    truncated: bool = False


class SampleMessage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    topic: str
    partition: int
    offset: int
    key: str | None = None
    size_bytes: int
    untrusted_data: str | None = None


class SampleMessagesResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    cluster: str
    topic: str
    partition: int
    offset: int
    messages: list[SampleMessage]
    count_capped: bool = False
    bytes_capped: bool = False
    next_cursor: str | None = None
    truncated: bool = False


class PlanKind(StrEnum):
    OFFSET_RESET = "offset_reset"
    DLQ_REPLAY = "dlq_replay"


class PlanState(StrEnum):
    PROPOSED = "proposed"
    CONFIRMED = "confirmed"
    APPLIED = "applied"
    FAILED = "failed"
    EXPIRED = "expired"
    CANCELLED = "cancelled"


class PartitionResetDiff(BaseModel):
    model_config = ConfigDict(extra="forbid")

    topic: str
    partition: int
    current_committed: int
    target_offset: int
    messages_skipped: int
    messages_replayed: int


class ProposeOffsetResetResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    plan_id: str
    state: PlanState
    cluster: str
    group: str
    expires_at: str
    partitions: list[PartitionResetDiff]
    total_skipped: int
    total_replayed: int


class DlqReplayEstimate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    topic: str
    partition: int
    matching_messages: int
    earliest_offset: int
    latest_offset: int


class ProposeDlqReplayResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    plan_id: str
    state: PlanState
    cluster: str
    topic: str
    expires_at: str
    estimates: list[DlqReplayEstimate]
    total_messages: int


class PlanSummary(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    kind: PlanKind
    cluster: str
    state: PlanState
    created_at: str
    expires_at: str


class GetPlanResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    kind: PlanKind
    cluster: str
    group: str | None = None
    topic: str | None = None
    state: PlanState
    created_at: str
    expires_at: str
    payload_json: str


class ApplyPlanResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    plan_id: str
    state: PlanState
    cluster: str
    group: str
    partitions: list[PartitionResetDiff]
    message: str


class CancelPlanResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    plan_id: str
    state: PlanState
