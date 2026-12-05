from datetime import UTC, datetime, timedelta

from kafkaops.diagnosis import Confidence, Verdict, diagnose
from kafkaops.sampler import SampleRow


def _row(
    ts,
    committed,
    end_offset,
    topic="orders",
    partition=0,
    group_state="Stable",
    members=2,
    cluster="local",
    group="g",
):
    return SampleRow(
        ts=ts,
        cluster=cluster,
        group=group,
        topic=topic,
        partition=partition,
        committed=committed,
        end_offset=end_offset,
        group_state=group_state,
        member_count=members,
    )


def _series(rows):
    return [_row(**row) for row in rows]


def _now_minutes_ago(minutes: int) -> str:
    return (datetime.now(UTC) - timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%SZ")


def _three_spaced() -> list[SampleRow]:
    # 3 samples spaced across a 60s window, committed keeps pace with end offset (healthy).
    base = datetime.now(UTC)
    rows = []
    for i in range(3):
        ts = (base - timedelta(seconds=60 - i * 30)).strftime("%Y-%m-%dT%H:%M:%SZ")
        committed = i * 100
        end = committed + 100
        rows.append(_row(ts, committed, end))
    return rows


def test_healthy_verdict() -> None:
    result = diagnose(_three_spaced(), 60)
    assert result.verdict == Verdict.HEALTHY
    assert result.confidence in (Confidence.MEDIUM, Confidence.HIGH)
    assert result.evidence.total_lag == 100
    assert result.evidence.net_growth <= 0


def test_slow_verdict() -> None:
    base = datetime.now(UTC)
    rows = []
    for i in range(3):
        ts = (base - timedelta(seconds=60 - i * 30)).strftime("%Y-%m-%dT%H:%M:%SZ")
        # both partitions lag similarly (skew <= 0.6); consume > 0 but below produce
        for p in (0, 1):
            rows.append(_row(ts, i * 80, 100 + i * 200, topic="orders", partition=p))
    result = diagnose(rows, 60)
    assert result.verdict == Verdict.SLOW
    assert result.evidence.consume_rate > 0
    assert result.evidence.consume_rate < result.evidence.produce_rate


def test_stuck_verdict() -> None:
    base = datetime.now(UTC)
    rows = [
        _row((base - timedelta(seconds=60)).strftime("%Y-%m-%dT%H:%M:%SZ"), 0, 100),
        _row((base - timedelta(seconds=30)).strftime("%Y-%m-%dT%H:%M:%SZ"), 0, 200),
        _row(base.strftime("%Y-%m-%dT%H:%M:%SZ"), 0, 300),
    ]
    result = diagnose(rows, 60)
    assert result.verdict == Verdict.STUCK
    assert result.evidence.consume_rate == 0
    assert result.evidence.group_state == "Stable"
    assert result.evidence.members > 0


def test_no_consumers_verdict() -> None:
    rows = [_row(_now_minutes_ago(1), 0, 100, group_state="Empty", members=0)]
    result = diagnose(rows, 60)
    assert result.verdict == Verdict.NO_CONSUMERS


def test_rebalancing_verdict() -> None:
    base = datetime.now(UTC)
    rows = [
        _row((base - timedelta(seconds=60)).strftime("%Y-%m-%dT%H:%M:%SZ"), 0, 100, group_state="PreparingRebalance", members=1),
        _row((base - timedelta(seconds=30)).strftime("%Y-%m-%dT%H:%M:%SZ"), 0, 200, group_state="CompletingRebalance", members=2),
        _row(base.strftime("%Y-%m-%dT%H:%M:%SZ"), 0, 300, group_state="Stable", members=3),
    ]
    result = diagnose(rows, 60)
    assert result.verdict == Verdict.REBALANCING
    assert Verdict.STUCK in result.secondary


def test_skewed_verdict() -> None:
    base = datetime.now(UTC)
    rows = []
    for i in range(3):
        ts = (base - timedelta(seconds=60 - i * 30)).strftime("%Y-%m-%dT%H:%M:%SZ")
        rows.append(_row(ts, 0, 100 + i * 450, topic="orders", partition=0))  # hot
        rows.append(_row(ts, i * 80, 100 + i * 100, topic="orders", partition=1))  # keeps up
    result = diagnose(rows, 60)
    assert result.verdict == Verdict.SKEWED
    assert result.evidence.skew_share > 0.6


def test_poison_pill_hint() -> None:
    base = datetime.now(UTC)
    rows = []
    for i in range(3):
        ts = (base - timedelta(seconds=60 - i * 30)).strftime("%Y-%m-%dT%H:%M:%SZ")
        # partition 0 committed frozen while end offset grows; partition 1 advances.
        rows.append(_row(ts, 100, 100 + i * 450, topic="orders", partition=0))
        rows.append(_row(ts, i * 100, 100 + i * 400, topic="orders", partition=1))
    result = diagnose(rows, 60)
    assert result.evidence.possible_poison_offset == 100
    frozen = [p for p in result.evidence.top_partitions if p.committed_frozen]
    assert len(frozen) == 1
    assert frozen[0].partition == 0


def test_fewer_than_three_samples_is_low_confidence() -> None:
    rows = [_row(_now_minutes_ago(1), 0, 100), _row(_now_minutes_ago(1), 0, 150, partition=1)]
    result = diagnose(rows, 60)
    assert result.confidence == Confidence.LOW
    assert result.samples < 3


def test_empty_samples_is_unknown_low_confidence() -> None:
    result = diagnose([], 60)
    assert result.verdict == Verdict.UNKNOWN
    assert result.confidence == Confidence.LOW
    assert result.samples == 0


def test_topic_names_only_appear_as_field_values() -> None:
    result = diagnose(_three_spaced(), 60)
    payload = result.model_dump(mode="json")
    # "orders" appears as a field value inside evidence.top_partitions, never in free text.
    assert any(p["topic"] == "orders" for p in payload["evidence"]["top_partitions"])
    assert "orders" not in str(payload.get("next")) and "orders" not in str(payload.get("secondary"))
