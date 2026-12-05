from datetime import UTC, datetime, timedelta

from kafkaops.sampler import SampleRow, SampleStore


def _now_minutes_ago(minutes: int) -> str:
    return (datetime.now(UTC) - timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%SZ")


def test_write_and_read_window(tmp_path) -> None:
    store = SampleStore(tmp_path / "s.db")
    store.write_sample("local", "g", "orders", 0, 10, 100, "Stable", 2, ts=_now_minutes_ago(5))
    store.write_sample("local", "g", "orders", 0, 20, 150, "Stable", 2, ts=_now_minutes_ago(2))
    rows = store.read_window("local", "g", 3600)
    assert len(rows) == 2
    assert rows[0].committed == 10
    assert rows[1].committed == 20
    assert isinstance(rows[0], SampleRow)


def test_read_window_filters_by_time_and_group(tmp_path) -> None:
    store = SampleStore(tmp_path / "s.db")
    store.write_sample("local", "g", "orders", 0, 10, 100, "Stable", 2, ts=_now_minutes_ago(10))
    store.write_sample("local", "g", "orders", 0, 20, 150, "Stable", 2, ts=_now_minutes_ago(50))
    store.write_sample("local", "other", "orders", 0, 99, 100, "Stable", 2, ts=_now_minutes_ago(5))
    rows = store.read_window("local", "g", 3600)
    assert len(rows) == 2
    assert all(row.group == "g" for row in rows)
    # a sample written now is within a 60-second window; older samples are not
    store.write_sample("local", "g", "orders", 0, 30, 200, "Stable", 2, ts=_now_minutes_ago(0))
    rows = store.read_window("local", "g", 60)
    assert len(rows) == 1
    assert rows[0].committed == 30


def test_prune_retention_removes_old_samples(tmp_path) -> None:
    store = SampleStore(tmp_path / "s.db")
    store.write_sample("local", "g", "orders", 0, 10, 100, "Stable", 2, ts=_now_minutes_ago(60 * 25))
    store.write_sample("local", "g", "orders", 0, 20, 150, "Stable", 2, ts=_now_minutes_ago(5))
    store.prune_retention(24)
    rows = store.read_window("local", "g", 86400 * 365)
    assert len(rows) == 1
    assert rows[0].committed == 20
