from __future__ import annotations

from collections import defaultdict

from kafkaops.models import (
    Confidence,
    DiagnoseGroupResult,
    Evidence,
    PartitionEvidence,
    Verdict,
)
from kafkaops.sampler import SampleRow

# Verdict priority when several rules match. Losers are reported in `secondary`.
_PRIORITY = [
    Verdict.NO_CONSUMERS,
    Verdict.REBALANCING,
    Verdict.STUCK,
    Verdict.SKEWED,
    Verdict.SLOW,
    Verdict.HEALTHY,
]

_REBALANCE_STATES = {"PreparingRebalance", "CompletingRebalance"}

# Net growth small enough to treat as "keeping pace" (healthy) rather than
# slow. Expressed as a fraction of produce_rate to stay scale-invariant; the
# injector's commit pacing leaves a small steady-state measurement bias, so a
# strictly-zero net_growth would misclassify healthy groups as slow.
_HEALTHY_NET_GROWTH_TOLERANCE = 0.15
# Consume rate must be below this fraction of produce for the group to be
# "slow" (consumption keeping pace is healthy; only a meaningful shortfall is
# a fault). Keeps the healthy/slow boundary robust to commit-pacing noise.
_SLOW_CONSUME_RATIO = 0.85


def _empty_evidence() -> Evidence:
    return Evidence(
        total_lag=0,
        produce_rate=0.0,
        consume_rate=0.0,
        net_growth=0.0,
        time_to_drain_seconds=None,
        skew_share=0.0,
        group_state="Unknown",
        members=0,
        churn=False,
        top_partitions=[],
        possible_poison_offset=None,
    )


def diagnose(
    samples: list[SampleRow],
    window_seconds: int,
    *,
    lag_small_messages: int = 100,
    consume_near_zero_per_sec: float = 1.0,
    skew_share: float = 0.6,
    member_set_changes: int = 2,
    include_sample_messages: bool = False,
) -> DiagnoseGroupResult:
    """Run the rule-based diagnosis engine over a series of lag samples.

    Pure function: no broker, no LLM. Returns the Section 6.4 output object.
    """
    distinct_ts = len({sample.ts for sample in samples})
    confidence = Confidence.LOW if distinct_ts < 3 else Confidence.MEDIUM

    if not samples:
        return DiagnoseGroupResult(
            verdict=Verdict.UNKNOWN,
            confidence=Confidence.LOW,
            window_seconds=window_seconds,
            samples=0,
            evidence=_empty_evidence(),
            secondary=[],
            next=[],
        )

    by_partition: dict[tuple[str, int], list[SampleRow]] = defaultdict(list)
    for sample in samples:
        by_partition[(sample.topic, sample.partition)].append(sample)

    total_lag = 0
    produce_rate = 0.0
    consume_rate = 0.0
    partition_infos: list[dict[str, object]] = []
    for key, rows in by_partition.items():
        rows.sort(key=lambda item: item.ts)
        first, last = rows[0], rows[-1]
        span = float(window_seconds) if window_seconds > 0 else 1.0
        committed = last.committed
        end = last.end_offset
        lag = max(0, end - committed) if committed >= 0 else max(0, end)
        total_lag += lag
        produce_rate += (last.end_offset - first.end_offset) / span
        if first.committed >= 0 and last.committed >= 0:
            consume_rate += (last.committed - first.committed) / span
        partition_infos.append(
            {
                "topic": key[0],
                "partition": key[1],
                "lag": lag,
                "committed": committed,
                "committed_grew": last.committed > first.committed,
                "end_grew": last.end_offset > first.end_offset,
                "committed_frozen": False,
            }
        )

    net_growth = produce_rate - consume_rate
    time_to_drain: float | None = None
    if consume_rate > produce_rate and total_lag > 0:
        time_to_drain = total_lag / (consume_rate - produce_rate)
    skew = 0.0
    if partition_infos and total_lag > 0:
        skew = max(item["lag"] for item in partition_infos) / total_lag

    latest = max(samples, key=lambda item: item.ts)
    group_state = latest.group_state
    members = latest.member_count
    state_variety = {(sample.group_state, sample.member_count) for sample in samples}
    churn = len(state_variety) > member_set_changes

    lag_growing = net_growth > 0
    consume_near_zero = consume_rate <= consume_near_zero_per_sec
    lag_small = total_lag <= lag_small_messages

    # Poison-pill hint: one partition's committed offset is frozen while its end
    # offset grows and the other partitions advance.
    others_advance = any(item["committed_grew"] for item in partition_infos)
    possible_poison_offset: int | None = None
    for item in partition_infos:
        if (
            not item["committed_grew"]
            and item["end_grew"]
            and others_advance
        ):
            item["committed_frozen"] = True
            possible_poison_offset = item["committed"]
            break

    ranked = sorted(partition_infos, key=lambda item: item["lag"], reverse=True)
    top_partitions = [
        PartitionEvidence(
            topic=item["topic"],
            partition=item["partition"],
            lag=item["lag"],
            committed_frozen=item["committed_frozen"],
        )
        for item in ranked[:5]
    ]

    candidates: list[Verdict] = []
    if group_state == "Empty" and total_lag > 0:
        candidates.append(Verdict.NO_CONSUMERS)
    if group_state in _REBALANCE_STATES or churn:
        candidates.append(Verdict.REBALANCING)
    if lag_growing and consume_near_zero and group_state == "Stable" and members > 0:
        candidates.append(Verdict.STUCK)
    if len(partition_infos) > 1 and skew > skew_share and total_lag > 0:
        candidates.append(Verdict.SKEWED)
    if lag_growing and consume_rate > 0 and consume_rate < produce_rate * _SLOW_CONSUME_RATIO:
        candidates.append(Verdict.SLOW)
    if (not lag_growing or lag_small) and net_growth <= produce_rate * _HEALTHY_NET_GROWTH_TOLERANCE:
        candidates.append(Verdict.HEALTHY)

    verdict = Verdict.UNKNOWN
    for candidate in _PRIORITY:
        if candidate in candidates:
            verdict = candidate
            break
    secondary = [candidate for candidate in candidates if candidate != verdict]

    next_tools: list[str] = []
    if verdict in (Verdict.STUCK, Verdict.SLOW, Verdict.NO_CONSUMERS, Verdict.SKEWED):
        next_tools.append("hot_partitions")
    if include_sample_messages and verdict in (
        Verdict.STUCK,
        Verdict.SLOW,
        Verdict.NO_CONSUMERS,
    ):
        next_tools.append("sample_messages")

    evidence = Evidence(
        total_lag=total_lag,
        produce_rate=round(produce_rate, 4),
        consume_rate=round(consume_rate, 4),
        net_growth=round(net_growth, 4),
        time_to_drain_seconds=(round(time_to_drain, 4) if time_to_drain is not None else None),
        skew_share=round(skew, 4),
        group_state=group_state,
        members=members,
        churn=churn,
        top_partitions=top_partitions,
        possible_poison_offset=possible_poison_offset,
    )
    return DiagnoseGroupResult(
        verdict=verdict,
        confidence=confidence,
        window_seconds=window_seconds,
        samples=distinct_ts,
        evidence=evidence,
        secondary=secondary,
        next=next_tools,
    )
