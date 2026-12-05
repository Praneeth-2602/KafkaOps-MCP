from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path


@dataclass(frozen=True)
class SampleRow:
    ts: str
    cluster: str
    group: str
    topic: str
    partition: int
    committed: int
    end_offset: int
    group_state: str
    member_count: int


_SCHEMA = """
CREATE TABLE IF NOT EXISTS samples (
    ts TEXT NOT NULL,
    cluster TEXT NOT NULL,
    group_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    partition INTEGER NOT NULL,
    committed INTEGER NOT NULL,
    end_offset INTEGER NOT NULL,
    group_state TEXT NOT NULL,
    member_count INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_samples_window ON samples(cluster, group_id, ts);

CREATE TABLE IF NOT EXISTS plans (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    hash TEXT NOT NULL,
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    state TEXT NOT NULL,
    payload_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS audit (
    ts TEXT NOT NULL,
    cluster TEXT,
    tool TEXT NOT NULL,
    arguments TEXT NOT NULL,
    status TEXT NOT NULL,
    plan_id TEXT,
    elapsed_ms REAL NOT NULL
);
"""


class SampleStore:
    """SQLite store for lag samples.

    Also creates the `plans` and `audit` tables used by later phases so the
    schema exists up front instead of migrating under time pressure.
    """

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.path), check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.executescript(_SCHEMA)
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()

    def write_sample(
        self,
        cluster: str,
        group: str,
        topic: str,
        partition: int,
        committed: int,
        end_offset: int,
        group_state: str,
        member_count: int,
        ts: str | None = None,
    ) -> None:
        if ts is None:
            ts = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        self._conn.execute(
            """
            INSERT INTO samples
            (ts, cluster, group_id, topic, partition, committed, end_offset, group_state, member_count)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (ts, cluster, group, topic, partition, committed, end_offset, group_state, member_count),
        )
        self._conn.commit()

    def read_window(self, cluster: str, group: str, window_seconds: int) -> list[SampleRow]:
        cutoff = (datetime.now(UTC) - timedelta(seconds=window_seconds)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        cursor = self._conn.execute(
            """
            SELECT ts, cluster, group_id, topic, partition, committed, end_offset, group_state, member_count
            FROM samples
            WHERE cluster = ? AND group_id = ? AND ts >= ?
            ORDER BY ts ASC, topic ASC, partition ASC
            """,
            (cluster, group, cutoff),
        )
        return [SampleRow(*row) for row in cursor.fetchall()]

    def read_window_all_groups(self, cluster: str, window_seconds: int) -> list[SampleRow]:
        cutoff = (datetime.now(UTC) - timedelta(seconds=window_seconds)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        cursor = self._conn.execute(
            """
            SELECT ts, cluster, group_id, topic, partition, committed, end_offset, group_state, member_count
            FROM samples
            WHERE cluster = ? AND ts >= ?
            ORDER BY ts ASC, topic ASC, group_id ASC, partition ASC
            """,
            (cluster, cutoff),
        )
        return [SampleRow(*row) for row in cursor.fetchall()]

    def prune_retention(self, retention_hours: int) -> None:
        cutoff = (datetime.now(UTC) - timedelta(hours=retention_hours)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        self._conn.execute("DELETE FROM samples WHERE ts < ?", (cutoff,))
        self._conn.commit()

    # --- plan persistence (Phase 5) -------------------------------------

    def write_plan(
        self,
        plan_id: str,
        kind: str,
        hash: str,
        created_at: str,
        expires_at: str,
        state: str,
        payload_json: str,
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO plans
            (id, kind, hash, created_at, expires_at, state, payload_json)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (plan_id, kind, hash, created_at, expires_at, state, payload_json),
        )
        self._conn.commit()

    def read_plan(self, plan_id: str) -> dict[str, object] | None:
        cursor = self._conn.execute(
            """
            SELECT id, kind, hash, created_at, expires_at, state, payload_json
            FROM plans WHERE id = ?
            """,
            (plan_id,),
        )
        row = cursor.fetchone()
        if row is None:
            return None
        return {
            "id": row[0],
            "kind": row[1],
            "hash": row[2],
            "created_at": row[3],
            "expires_at": row[4],
            "state": row[5],
            "payload_json": row[6],
        }

    def update_plan_state(self, plan_id: str, state: str) -> None:
        self._conn.execute("UPDATE plans SET state = ? WHERE id = ?", (state, plan_id))
        self._conn.commit()

    def delete_plan(self, plan_id: str) -> None:
        self._conn.execute("DELETE FROM plans WHERE id = ?", (plan_id,))
        self._conn.commit()
