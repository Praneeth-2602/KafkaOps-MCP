from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import UTC, datetime

from kafkaops.audit import AuditLogger, AuditMirror, NullAuditMirror, scrub
from kafkaops.config import Policy
from kafkaops.diagnosis import diagnose
from kafkaops.errors import ErrorCode, KafkaOpsError, tool_error
from kafkaops.kafka_adapter import ClusterReader
from kafkaops.models import (
    ClusterFacts,
    DlqEntry,
    GroupLag,
    HotPartitionsResult,
    IdleTopic,
    IdleTopicsResult,
    InspectDlqResult,
    LagTrendPoint,
    LagTrendResult,
    PartitionFact,
    PartitionLag,
    SampleMessage,
    SampleMessagesResult,
    TopicHealthResult,
    TopicPartitionFact,
)
from kafkaops.plans import PlanEngine
from kafkaops.redaction import untrusted_data
from kafkaops.sampler import SampleStore

_PAGE_MAX = 100


@dataclass
class Services:
    policy: Policy
    reader: ClusterReader
    audit: AuditLogger
    mirror: AuditMirror | None = None
    store: SampleStore | None = None

    def __post_init__(self) -> None:
        if self.mirror is None:
            self.mirror = NullAuditMirror()


def server_info(services: Services, client: str = "unknown") -> dict[str, object]:
    return _call(
        services,
        tool="server_info",
        arguments={},
        client=client,
        fn=lambda: _server_info(services),
    )


def cluster_overview(
    services: Services,
    *,
    cluster: str,
    limit: int = 10,
    cursor: str | None = None,
    client: str = "unknown",
) -> dict[str, object]:
    arguments: dict[str, object] = {"cluster": cluster, "limit": limit, "cursor": cursor}
    return _call(
        services,
        tool="cluster_overview",
        arguments=arguments,
        client=client,
        fn=lambda: _cluster_overview(services, cluster, limit, cursor),
    )


def groups_summary(
    services: Services,
    *,
    cluster: str,
    limit: int = 10,
    cursor: str | None = None,
    client: str = "unknown",
) -> dict[str, object]:
    arguments: dict[str, object] = {"cluster": cluster, "limit": limit, "cursor": cursor}
    return _call(
        services,
        tool="groups_summary",
        arguments=arguments,
        client=client,
        fn=lambda: _groups_summary(services, cluster, limit, cursor),
    )


def _server_info(services: Services) -> dict[str, object]:
    from importlib.metadata import PackageNotFoundError, version

    try:
        sdk = version("mcp")
    except PackageNotFoundError:
        sdk = "unknown"
    return {
        "name": "kafkaops",
        "mcp_sdk": sdk,
        "clusters": sorted(services.policy.clusters),
        "writes_enabled": {
            name: cluster.writes_enabled
            for name, cluster in sorted(services.policy.clusters.items())
        },
    }


def _cluster_overview(
    services: Services, cluster: str, limit: int, cursor: str | None
) -> dict[str, object]:
    services.policy.require_cluster(cluster)
    facts = services.reader.read_cluster(cluster)
    page_size = _clamp_limit(limit)
    offset = _parse_cursor(cursor)
    topics = sorted({item.topic for item in facts.partitions})
    under = [item for item in facts.partitions if item.under_replicated]
    offline = [item for item in facts.partitions if item.offline]
    under_page, under_more = _slice(under, offset, page_size)
    offline_page, offline_more = _slice(offline, offset, page_size)
    truncated = under_more or offline_more
    return {
        "cluster": cluster,
        "brokers": facts.brokers,
        "controller": facts.controller,
        "topics": len(topics),
        "partitions": len(facts.partitions),
        "under_replicated_count": len(under),
        "offline_count": len(offline),
        "under_replicated": [_partition(item) for item in under_page],
        "offline": [_partition(item) for item in offline_page],
        "next_cursor": str(offset + page_size) if truncated else None,
        "truncated": truncated,
    }


def _groups_summary(
    services: Services, cluster: str, limit: int, cursor: str | None
) -> dict[str, object]:
    services.policy.require_cluster(cluster)
    groups = sorted(services.reader.read_groups(cluster), key=lambda item: (-item.lag, item.group))
    page_size = _clamp_limit(limit)
    offset = _parse_cursor(cursor)
    page, more = _slice(groups, offset, page_size)
    return {
        "cluster": cluster,
        "groups": [
            {"group": item.group, "state": item.state, "members": item.members, "lag": item.lag}
            for item in page
        ],
        "next_cursor": str(offset + page_size) if more else None,
        "truncated": more,
    }


def diagnose_group(
    services: Services,
    *,
    cluster: str,
    group: str,
    window_seconds: int = 60,
    client: str = "unknown",
) -> dict[str, object]:
    arguments: dict[str, object] = {
        "cluster": cluster,
        "group": group,
        "window_seconds": window_seconds,
    }
    return _call(
        services,
        tool="diagnose_group",
        arguments=arguments,
        client=client,
        fn=lambda: _diagnose_group(services, cluster, group, window_seconds),
    )


def lag_trend(
    services: Services,
    *,
    cluster: str,
    group: str,
    topic: str | None = None,
    window_seconds: int = 60,
    limit: int = 10,
    cursor: str | None = None,
    client: str = "unknown",
) -> dict[str, object]:
    arguments: dict[str, object] = {
        "cluster": cluster,
        "group": group,
        "topic": topic,
        "window_seconds": window_seconds,
        "limit": limit,
        "cursor": cursor,
    }
    return _call(
        services,
        tool="lag_trend",
        arguments=arguments,
        client=client,
        fn=lambda: _lag_trend(services, cluster, group, topic, window_seconds, limit, cursor),
    )


def hot_partitions(
    services: Services,
    *,
    cluster: str,
    limit: int = 10,
    cursor: str | None = None,
    client: str = "unknown",
) -> dict[str, object]:
    arguments: dict[str, object] = {"cluster": cluster, "limit": limit, "cursor": cursor}
    return _call(
        services,
        tool="hot_partitions",
        arguments=arguments,
        client=client,
        fn=lambda: _hot_partitions(services, cluster, limit, cursor),
    )


def topic_health(
    services: Services,
    *,
    cluster: str,
    topic: str,
    client: str = "unknown",
) -> dict[str, object]:
    arguments: dict[str, object] = {"cluster": cluster, "topic": topic}
    return _call(
        services,
        tool="topic_health",
        arguments=arguments,
        client=client,
        fn=lambda: _topic_health(services, cluster, topic),
    )


def idle_topics(
    services: Services,
    *,
    cluster: str,
    days: int = 7,
    limit: int = 10,
    cursor: str | None = None,
    client: str = "unknown",
) -> dict[str, object]:
    arguments: dict[str, object] = {
        "cluster": cluster,
        "days": days,
        "limit": limit,
        "cursor": cursor,
    }
    return _call(
        services,
        tool="idle_topics",
        arguments=arguments,
        client=client,
        fn=lambda: _idle_topics(services, cluster, days, limit, cursor),
    )


def inspect_dlq(
    services: Services,
    *,
    cluster: str,
    topic: str,
    limit: int = 10,
    cursor: str | None = None,
    client: str = "unknown",
) -> dict[str, object]:
    arguments: dict[str, object] = {"cluster": cluster, "topic": topic, "limit": limit, "cursor": cursor}
    return _call(
        services,
        tool="inspect_dlq",
        arguments=arguments,
        client=client,
        fn=lambda: _inspect_dlq(services, cluster, topic, limit, cursor),
    )


def sample_messages(
    services: Services,
    *,
    cluster: str,
    topic: str,
    partition: int,
    offset: int,
    count: int = 10,
    client: str = "unknown",
) -> dict[str, object]:
    arguments: dict[str, object] = {
        "cluster": cluster,
        "topic": topic,
        "partition": partition,
        "offset": offset,
        "count": count,
    }
    return _call(
        services,
        tool="sample_messages",
        arguments=arguments,
        client=client,
        fn=lambda: _sample_messages(services, cluster, topic, partition, offset, count),
    )


def propose_offset_reset(
    services: Services,
    *,
    cluster: str,
    group: str,
    partitions: list[dict[str, object]],
    client: str = "unknown",
) -> dict[str, object]:
    arguments: dict[str, object] = {
        "cluster": cluster,
        "group": group,
        "partitions": partitions,
    }
    return _call(
        services,
        tool="propose_offset_reset",
        arguments=arguments,
        client=client,
        fn=lambda: _propose_offset_reset(services, cluster, group, partitions, client),
    )


def propose_dlq_replay(
    services: Services,
    *,
    cluster: str,
    topic: str,
    target_topic: str | None = None,
    client: str = "unknown",
) -> dict[str, object]:
    arguments: dict[str, object] = {
        "cluster": cluster,
        "topic": topic,
        "target_topic": target_topic,
    }
    return _call(
        services,
        tool="propose_dlq_replay",
        arguments=arguments,
        client=client,
        fn=lambda: _propose_dlq_replay(services, cluster, topic, target_topic, client),
    )


def get_plan(services: Services, *, plan_id: str, client: str = "unknown") -> dict[str, object]:
    arguments: dict[str, object] = {"plan_id": plan_id}
    return _call(
        services,
        tool="get_plan",
        arguments=arguments,
        client=client,
        fn=lambda: _get_plan(services, plan_id),
    )


def cancel_plan(services: Services, *, plan_id: str, client: str = "unknown") -> dict[str, object]:
    arguments: dict[str, object] = {"plan_id": plan_id}
    return _call(
        services,
        tool="cancel_plan",
        arguments=arguments,
        client=client,
        fn=lambda: _cancel_plan(services, plan_id),
    )


def apply_plan(services: Services, *, plan_id: str, client: str = "unknown") -> dict[str, object]:
    """Apply a proposed plan.

    A write operation: confirmation is gated by the cluster's
    ``writes_enabled`` flag or by ``KAFKAOPS_APPLY_OVERRIDE`` plus an
    allowlisted cluster (elicitation is unavailable from this server's sync
    tools). The audit intent is durably logged before any Kafka write so the
    apply is fail-closed.
    """
    arguments: dict[str, object] = {"plan_id": plan_id}
    started = time.perf_counter()
    status = "ok"
    try:
        # Fail-closed: durably record the apply intent before any Kafka write.
        try:
            services.audit.write(
                client=_clean_client(client),
                tool="apply_plan",
                arguments=arguments,
                status="ok",
                plan_id=plan_id,
                elapsed_ms=0.0,
            )
        except OSError:
            raise KafkaOpsError(
                tool_error(
                    ErrorCode.CLUSTER_UNREACHABLE,
                    "audit log is not writable",
                    "retry when the audit log is writable",
                )
            )
        result = _apply_plan(services, plan_id, client)
    except KafkaOpsError as exc:
        status = exc.tool_error.code.value
        body = exc.tool_error.model_dump(mode="json")
        result = body if exc.partial is None else {"error": body, "partial": exc.partial}
    except Exception:
        status = ErrorCode.CLUSTER_UNREACHABLE.value
        result = tool_error(
            ErrorCode.CLUSTER_UNREACHABLE,
            "broker unreachable",
            "check bootstrap_servers and that the broker is running",
        ).model_dump(mode="json")
    elapsed_ms = (time.perf_counter() - started) * 1000
    secrets = services.policy.password_values()
    safe = scrub(result, secrets)
    if not isinstance(safe, dict):
        safe = {
            "code": ErrorCode.CLUSTER_UNREACHABLE.value,
            "retryable": True,
            "message": "broker unreachable",
            "hint": "retry",
        }
    # Record the outcome; the apply intent was already durably logged above.
    try:
        services.audit.write(
            client=_clean_client(client),
            tool="apply_plan",
            arguments=arguments,
            status=status,
            plan_id=plan_id,
            elapsed_ms=round(elapsed_ms, 1),
        )
    except OSError:
        pass
    try:
        assert services.mirror is not None
        target = arguments.get("cluster")
        target = target if isinstance(target, str) and target in services.policy.clusters else None
        if target is None and services.policy.clusters:
            target = next(iter(services.policy.clusters))
        services.mirror.mirror(
            target,
            {
                "client": _clean_client(client),
                "tool": "apply_plan",
                "arguments": arguments,
                "status": status,
                "plan_id": plan_id,
                "elapsed_ms": round(elapsed_ms, 1),
            },
        )
    except Exception:
        pass
    return safe


def _store(services: Services) -> SampleStore:
    return services.store or SampleStore(services.policy.audit.sample_db_path)


def _engine(services: Services) -> PlanEngine:
    return PlanEngine(_store(services), services.policy, services.reader, services.audit)


def _propose_offset_reset(
    services: Services, cluster: str, group: str, partitions: list[dict[str, object]], client: str
) -> dict[str, object]:
    result = _engine(services).propose_offset_reset(cluster, group, partitions, client)
    return result.model_dump(mode="json")


def _propose_dlq_replay(
    services: Services, cluster: str, topic: str, target_topic: str | None, client: str
) -> dict[str, object]:
    result = _engine(services).propose_dlq_replay(cluster, topic, target_topic, client)
    return result.model_dump(mode="json")


def _get_plan(services: Services, plan_id: str) -> dict[str, object]:
    result = _engine(services).get_plan(plan_id)
    return result.model_dump(mode="json")


def _cancel_plan(services: Services, plan_id: str) -> dict[str, object]:
    result = _engine(services).cancel_plan(plan_id)
    return result.model_dump(mode="json")


def _apply_plan(services: Services, plan_id: str, client: str) -> dict[str, object]:
    result = _engine(services).apply_plan(plan_id, client)
    return result.model_dump(mode="json")


def _diagnose_group(
    services: Services, cluster: str, group: str, window_seconds: int
) -> dict[str, object]:
    services.policy.require_cluster(cluster)
    if not services.policy.group_allowed(cluster, group):
        raise KafkaOpsError(
            tool_error(
                ErrorCode.POLICY_DENIED,
                "group is not in the policy allowlist",
                "use a group name from the policy allowlist",
            )
        )
    thresholds = services.policy.thresholds
    window_seconds = max(1, min(window_seconds, thresholds.window_seconds))
    store = services.store or SampleStore(services.policy.audit.sample_db_path)
    samples = store.read_window(cluster, group, window_seconds)
    distinct_ts = len({sample.ts for sample in samples})
    if distinct_ts < 3:
        _collect_fresh_samples(
            services,
            cluster,
            group,
            store,
            target=3,
            timeout=thresholds.sampler_timeout_seconds,
        )
        samples = store.read_window(cluster, group, window_seconds)
    result = diagnose(
        samples,
        window_seconds,
        lag_small_messages=thresholds.lag_small_messages,
        consume_near_zero_per_sec=thresholds.consume_near_zero_per_sec,
        skew_share=thresholds.skew_share,
        member_set_changes=thresholds.member_set_changes,
        include_sample_messages=services.policy.sample_messages,
    )
    return result.model_dump(mode="json")


def _collect_fresh_samples(
    services: Services,
    cluster: str,
    group: str,
    store: SampleStore,
    *,
    target: int = 3,
    timeout: float,
) -> None:
    deadline = time.monotonic() + timeout
    collected = 0
    while collected < target and time.monotonic() < deadline:
        now = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        try:
            snapshot = services.reader.read_group_partitions(cluster, group)
        except KafkaOpsError:
            if collected:
                break
            raise
        for partition in snapshot.partitions:
            store.write_sample(
                cluster=cluster,
                group=group,
                topic=partition.topic,
                partition=partition.partition,
                committed=partition.committed,
                end_offset=partition.end_offset,
                group_state=snapshot.state,
                member_count=snapshot.members,
                ts=now,
            )
        collected += 1
        remaining = deadline - time.monotonic()
        if collected < target and remaining > 0:
            time.sleep(min(0.5, remaining))


# Per-message payload cap (bytes) for sample_messages / inspect_dlq untrusted_data.
_SAMPLE_PAYLOAD_CAP = 500
# Total byte cap for untrusted_data across messages in a single sample_messages call.
_SAMPLE_BYTE_CAP = 5000
# Hard cap on messages returned by a single sample_messages call.
_SAMPLE_MAX_COUNT = 100


def _lag_trend(
    services: Services,
    cluster: str,
    group: str,
    topic: str | None,
    window_seconds: int,
    limit: int,
    cursor: str | None,
) -> dict[str, object]:
    services.policy.require_cluster(cluster)
    if not services.policy.group_allowed(cluster, group):
        raise KafkaOpsError(
            tool_error(
                ErrorCode.POLICY_DENIED,
                "group is not in the policy allowlist",
                "use a group name from the policy allowlist",
            )
        )
    if topic is not None and not services.policy.topic_allowed(cluster, topic):
        raise KafkaOpsError(
            tool_error(
                ErrorCode.POLICY_DENIED,
                "topic is not in the policy allowlist",
                "use a topic name from the policy allowlist",
            )
        )
    window_seconds = max(1, min(window_seconds, services.policy.thresholds.window_seconds))
    store = services.store or SampleStore(services.policy.audit.sample_db_path)
    samples = store.read_window(cluster, group, window_seconds)
    if topic is not None:
        samples = [s for s in samples if s.topic == topic]
    by_ts: dict[str, int] = {}
    for s in samples:
        lag = max(0, s.end_offset - s.committed) if s.committed >= 0 else max(0, s.end_offset)
        by_ts[s.ts] = by_ts.get(s.ts, 0) + lag
    ordered = sorted(by_ts.items())
    page_size = _clamp_limit(limit)
    offset = _parse_cursor(cursor)
    page = ordered[offset : offset + page_size]
    more = offset + page_size < len(ordered)
    points = [LagTrendPoint(ts=ts, total_lag=lag) for ts, lag in page]
    return LagTrendResult(
        cluster=cluster,
        group=group,
        topic=topic,
        points=points,
        next_cursor=str(offset + page_size) if more else None,
        truncated=more,
    ).model_dump(mode="json")


def _hot_partitions(
    services: Services, cluster: str, limit: int, cursor: str | None
) -> dict[str, object]:
    services.policy.require_cluster(cluster)
    groups = services.reader.read_groups(cluster)
    lagging = sorted((g for g in groups if g.lag > 0), key=lambda g: -g.lag)[:50]
    partition_lags: list[tuple[str, int, str, int]] = []
    total_lag_all = 0
    for g in lagging:
        try:
            snap = services.reader.read_group_partitions(cluster, g.group)
        except KafkaOpsError:
            continue
        for p in snap.partitions:
            lag = max(0, p.end_offset - p.committed) if p.committed >= 0 else max(0, p.end_offset)
            if lag > 0:
                partition_lags.append((p.topic, p.partition, g.group, lag))
                total_lag_all += lag
    partition_lags.sort(key=lambda x: (-x[3], x[0], x[1]))
    page_size = _clamp_limit(limit)
    offset = _parse_cursor(cursor)
    page = partition_lags[offset : offset + page_size]
    more = offset + page_size < len(partition_lags)
    results = [
        PartitionLag(
            topic=t,
            partition=p,
            group=grp,
            lag=lag,
            share=round(lag / total_lag_all, 4) if total_lag_all > 0 else 0.0,
        )
        for t, p, grp, lag in page
    ]
    return HotPartitionsResult(
        cluster=cluster,
        partitions=results,
        next_cursor=str(offset + page_size) if more else None,
        truncated=more,
    ).model_dump(mode="json")


def _topic_health(services: Services, cluster: str, topic: str) -> dict[str, object]:
    services.policy.require_cluster(cluster)
    if not services.policy.topic_allowed(cluster, topic):
        raise KafkaOpsError(
            tool_error(
                ErrorCode.POLICY_DENIED,
                "topic is not in the policy allowlist",
                "use a topic name from the policy allowlist",
            )
        )
    facts = services.reader.read_cluster(cluster)
    partitions = [p for p in facts.partitions if p.topic == topic]
    if not partitions:
        raise KafkaOpsError(
            tool_error(
                ErrorCode.TOPIC_NOT_FOUND,
                "topic not found",
                "use a topic that exists on the cluster",
            )
        )
    tp_facts = [
        TopicPartitionFact(
            topic=p.topic,
            partition=p.partition,
            under_replicated=p.under_replicated,
            offline=p.offline,
        )
        for p in partitions
    ]
    under = sum(1 for p in partitions if p.under_replicated)
    offline = sum(1 for p in partitions if p.offline)
    return TopicHealthResult(
        cluster=cluster,
        topic=topic,
        partitions=tp_facts,
        under_replicated_count=under,
        offline_count=offline,
    ).model_dump(mode="json")


def _idle_topics(
    services: Services, cluster: str, days: int, limit: int, cursor: str | None
) -> dict[str, object]:
    services.policy.require_cluster(cluster)
    window_seconds = max(1, int(days) * 86400)
    store = services.store or SampleStore(services.policy.audit.sample_db_path)
    samples = store.read_window_all_groups(cluster, window_seconds)
    by_topic: dict[str, dict[str, object]] = {}
    for s in samples:
        entry = by_topic.setdefault(
            s.topic,
            {"partitions": set(), "end_offsets": [], "last_end_offset": 0},
        )
        entry["partitions"].add(s.partition)
        entry["end_offsets"].append(s.end_offset)
        entry["last_end_offset"] = s.end_offset
    idle: list[IdleTopic] = []
    for topic, entry in by_topic.items():
        offsets = list(entry["end_offsets"])
        stable = len(offsets) > 0 and all(o == offsets[0] for o in offsets)
        if stable:
            idle.append(
                IdleTopic(
                    topic=topic,
                    partitions=len(entry["partitions"]),
                    last_end_offset=int(entry["last_end_offset"]),
                    end_offset_stable=True,
                )
            )
    idle.sort(key=lambda item: item.topic)
    page_size = _clamp_limit(limit)
    offset = _parse_cursor(cursor)
    page = idle[offset : offset + page_size]
    more = offset + page_size < len(idle)
    return IdleTopicsResult(
        cluster=cluster,
        topics=page,
        next_cursor=str(offset + page_size) if more else None,
        truncated=more,
    ).model_dump(mode="json")


def _inspect_dlq(
    services: Services, cluster: str, topic: str, limit: int, cursor: str | None
) -> dict[str, object]:
    services.policy.require_cluster(cluster)
    if not services.policy.topic_allowed(cluster, topic):
        raise KafkaOpsError(
            tool_error(
                ErrorCode.POLICY_DENIED,
                "topic is not in the policy allowlist",
                "use a topic name from the policy allowlist",
            )
        )
    batch = services.reader.read_messages(cluster, topic, 0, 0, max(int(limit), 1) * 10)
    counts: dict[str, dict[str, object]] = {}
    for m in batch:
        error_class = "unknown"
        if m.headers:
            for name, val in m.headers:
                if name.lower() in ("error.class", "error_class"):
                    error_class = val or "unknown"
                    break
        entry = counts.get(error_class)
        if entry is None:
            entry = {
                "count": 0,
                "first_seen": None,
                "last_seen": None,
                "max_size_bytes": 0,
            }
            counts[error_class] = entry
        entry["count"] = int(entry["count"]) + 1  # type: ignore[assignment]
        if m.timestamp_ms is not None:
            ts = datetime.fromtimestamp(m.timestamp_ms / 1000, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
            if entry["first_seen"] is None or ts < entry["first_seen"]:  # type: ignore[operator]
                entry["first_seen"] = ts
            if entry["last_seen"] is None or ts > entry["last_seen"]:  # type: ignore[operator]
                entry["last_seen"] = ts
        entry["max_size_bytes"] = max(int(entry["max_size_bytes"]), m.size_bytes)  # type: ignore[assignment]
    payloads_included = services.policy.sample_messages
    entries = [
        DlqEntry(
            error_class=ec,
            count=int(v["count"]),
            first_seen=v["first_seen"],
            last_seen=v["last_seen"],
            max_size_bytes=int(v["max_size_bytes"]),
        )
        for ec, v in sorted(counts.items(), key=lambda kv: (-int(kv[1]["count"]), kv[0]))
    ]
    page_size = _clamp_limit(limit)
    offset = _parse_cursor(cursor)
    page = entries[offset : offset + page_size]
    more = offset + page_size < len(entries)
    return InspectDlqResult(
        cluster=cluster,
        topic=topic,
        entries=page,
        total_messages=len(batch),
        payloads_included=payloads_included,
        next_cursor=str(offset + page_size) if more else None,
        truncated=more,
    ).model_dump(mode="json")


def _sample_messages(
    services: Services,
    cluster: str,
    topic: str,
    partition: int,
    offset: int,
    count: int,
) -> dict[str, object]:
    if not services.policy.sample_messages:
        raise KafkaOpsError(
            tool_error(
                ErrorCode.POLICY_DENIED,
                "sample_messages is disabled by policy",
                "enable sample_messages in the policy to read message payloads",
            )
        )
    services.policy.require_cluster(cluster)
    if not services.policy.topic_allowed(cluster, topic):
        raise KafkaOpsError(
            tool_error(
                ErrorCode.POLICY_DENIED,
                "topic is not in the policy allowlist",
                "use a topic name from the policy allowlist",
            )
        )
    count = max(1, min(int(count), _SAMPLE_MAX_COUNT))
    offset = int(offset)
    messages = services.reader.read_messages(cluster, topic, partition, offset, count)
    out: list[SampleMessage] = []
    total_bytes = 0
    bytes_capped = False
    count_capped = len(messages) == count
    for m in messages:
        payload = untrusted_data(m.value, _SAMPLE_PAYLOAD_CAP)
        payload_bytes = len(payload.encode("utf-8"))
        if total_bytes + payload_bytes > _SAMPLE_BYTE_CAP:
            bytes_capped = True
            break
        total_bytes += payload_bytes
        key = None
        if m.key is not None:
            key = untrusted_data(m.key, 128)
        out.append(
            SampleMessage(
                topic=m.topic,
                partition=m.partition,
                offset=m.offset,
                key=key,
                size_bytes=m.size_bytes,
                untrusted_data=payload,
            )
        )
    return SampleMessagesResult(
        cluster=cluster,
        topic=topic,
        partition=partition,
        offset=offset,
        messages=out,
        count_capped=count_capped,
        bytes_capped=bytes_capped,
    ).model_dump(mode="json")


def _call(
    services: Services,
    *,
    tool: str,
    arguments: dict[str, object],
    client: str,
    fn: object,
) -> dict[str, object]:
    started = time.perf_counter()
    status = "ok"
    try:
        result = fn()  # type: ignore[operator]
    except KafkaOpsError as exc:
        status = exc.tool_error.code.value
        body = exc.tool_error.model_dump(mode="json")
        if exc.partial is None:
            result = body
        else:
            partial = dict(exc.partial)
            cluster = arguments.get("cluster")
            if isinstance(cluster, str):
                partial.setdefault("cluster", cluster)
            result = {"error": body, "partial": partial}
    except Exception:
        status = ErrorCode.CLUSTER_UNREACHABLE.value
        result = tool_error(
            ErrorCode.CLUSTER_UNREACHABLE,
            "broker unreachable",
            "check bootstrap_servers and that the broker is running",
        ).model_dump(mode="json")
    elapsed_ms = (time.perf_counter() - started) * 1000
    secrets = services.policy.password_values()
    safe = scrub(result, secrets)
    if not isinstance(safe, dict):
        safe = {
            "code": ErrorCode.CLUSTER_UNREACHABLE.value,
            "retryable": True,
            "message": "broker unreachable",
            "hint": "retry",
        }
    _audit(services, tool=tool, arguments=arguments, client=client, status=status, elapsed_ms=elapsed_ms)
    return safe


def _audit(
    services: Services,
    *,
    tool: str,
    arguments: dict[str, object],
    client: str,
    status: str,
    elapsed_ms: float,
) -> None:
    record: dict[str, object] | None = None
    try:
        record = services.audit.write(
            client=_clean_client(client),
            tool=tool,
            arguments=arguments,
            status=status,
            plan_id=None,
            elapsed_ms=elapsed_ms,
        )
    except OSError:
        return
    cluster = arguments.get("cluster")
    target = cluster if isinstance(cluster, str) and cluster in services.policy.clusters else None
    if target is None and services.policy.clusters:
        target = next(iter(services.policy.clusters))
    try:
        assert services.mirror is not None
        services.mirror.mirror(target, record)
    except Exception:
        return


def _parse_cursor(cursor: str | None) -> int:
    if cursor is None or cursor == "":
        return 0
    if not cursor.isdigit():
        raise KafkaOpsError(
            tool_error(
                ErrorCode.POLICY_DENIED,
                "cursor is not valid",
                "omit cursor to start from the first page",
            )
        )
    return int(cursor)


def _clamp_limit(limit: int) -> int:
    if limit < 1:
        return 1
    return min(limit, _PAGE_MAX)


def _slice[T](items: list[T], offset: int, limit: int) -> tuple[list[T], bool]:
    page = items[offset : offset + limit]
    return page, offset + limit < len(items)


def _partition(item: PartitionFact) -> dict[str, object]:
    return {"topic": item.topic, "partition": item.partition}


def _clean_client(client: str) -> str:
    cleaned = "".join(char for char in client if char.isprintable())
    return (cleaned or "unknown")[:128]


def empty_facts() -> ClusterFacts:
    return ClusterFacts(brokers=0, controller=None, partitions=[])


def group_row(group: str, state: str, members: int, lag: int) -> GroupLag:
    return GroupLag(group=group, state=state, members=members, lag=lag)
