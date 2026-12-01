"""Batch SQLite storage layer with WAL mode and time-series indexes.

Uses single-transaction batch inserts for high throughput while exposing
time-series queries for rolling metrics, raw logs, and incident lifecycles.
"""

from __future__ import annotations

import asyncio
import sqlite3
from typing import Any

from src.models import IncidentEvent, LogEvent, ServiceSnapshot

SQLITE_SCHEMA = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA temp_store = MEMORY;

CREATE TABLE IF NOT EXISTS raw_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    service_name TEXT NOT NULL,
    level TEXT NOT NULL,
    latency_ms REAL NOT NULL,
    status_code INTEGER NOT NULL,
    protocol TEXT NOT NULL,
    message TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_raw_logs_service_time
    ON raw_logs (service_name, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_raw_logs_time
    ON raw_logs (created_at DESC);

CREATE TABLE IF NOT EXISTS metric_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    service_name TEXT NOT NULL,
    bucket_time REAL NOT NULL,
    total_requests INTEGER NOT NULL,
    error_count INTEGER NOT NULL,
    error_rate REAL NOT NULL,
    rps REAL NOT NULL,
    p50_ms REAL NOT NULL,
    p95_ms REAL NOT NULL,
    p99_ms REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_metrics_service_time
    ON metric_snapshots (service_name, bucket_time DESC);

CREATE TABLE IF NOT EXISTS incidents (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    service_name TEXT NOT NULL,
    metric_type TEXT NOT NULL,
    status TEXT NOT NULL,
    observed_value REAL NOT NULL,
    threshold_value REAL NOT NULL,
    summary TEXT NOT NULL,
    opened_at REAL NOT NULL,
    resolved_at REAL
);

CREATE INDEX IF NOT EXISTS idx_incidents_status_time
    ON incidents (status, opened_at DESC);
"""


class LogStorage:
    """Thread-safe async wrapper over SQLite WAL batch writes and queries."""

    def __init__(self, db_path: str = "mini_datadog.db") -> None:
        self._db_path = db_path
        self._conn: sqlite3.Connection | None = None
        self._lock = asyncio.Lock()

    def init_sync(self) -> None:
        """Initialize connection, pragmas, and tables."""
        self._conn = sqlite3.connect(self._db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.executescript(SQLITE_SCHEMA)
        self._conn.commit()

    def close_sync(self) -> None:
        """Close the database connection cleanly."""
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def _require_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            self.init_sync()
        assert self._conn is not None
        return self._conn

    async def insert_logs_batch(self, events: list[LogEvent]) -> int:
        """Persist a batch of LogEvents in a single transaction."""
        if not events:
            return 0
        rows = [
            (
                e.service_name,
                e.level,
                e.latency_ms,
                e.status_code,
                e.protocol,
                e.message,
                e.timestamp,
            )
            for e in events
        ]
        async with self._lock:
            return await asyncio.to_thread(self._insert_logs_sync, rows)

    def _insert_logs_sync(self, rows: list[tuple[Any, ...]]) -> int:
        conn = self._require_conn()
        with conn:
            conn.executemany(
                """
                INSERT INTO raw_logs (
                    service_name, level, latency_ms, status_code, protocol, message, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
        return len(rows)

    async def insert_snapshots_and_incidents(
        self,
        snapshots: list[ServiceSnapshot],
        incidents: list[IncidentEvent],
        bucket_time: float,
    ) -> None:
        """Persist periodic telemetry snapshots and incident state transitions."""
        if not snapshots and not incidents:
            return
        async with self._lock:
            await asyncio.to_thread(
                self._insert_eval_sync, snapshots, incidents, bucket_time
            )

    def _insert_eval_sync(
        self,
        snapshots: list[ServiceSnapshot],
        incidents: list[IncidentEvent],
        bucket_time: float,
    ) -> None:
        conn = self._require_conn()
        with conn:
            if snapshots:
                conn.executemany(
                    """
                    INSERT INTO metric_snapshots (
                        service_name, bucket_time, total_requests, error_count,
                        error_rate, rps, p50_ms, p95_ms, p99_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (
                            s.service_name,
                            bucket_time,
                            s.total_requests,
                            s.error_count,
                            s.error_rate,
                            s.rps,
                            s.p50_ms,
                            s.p95_ms,
                            s.p99_ms,
                        )
                        for s in snapshots
                    ],
                )

            for inc in incidents:
                if inc.action == "OPEN":
                    conn.execute(
                        """
                        INSERT INTO incidents (
                            service_name, metric_type, status, observed_value,
                            threshold_value, summary, opened_at
                        ) VALUES (?, ?, 'OPEN', ?, ?, ?, ?)
                        """,
                        (
                            inc.service_name,
                            inc.metric_type,
                            inc.observed_value,
                            inc.threshold_value,
                            inc.summary,
                            inc.timestamp,
                        ),
                    )
                elif inc.action == "RESOLVE":
                    conn.execute(
                        """
                        UPDATE incidents
                        SET status = 'RESOLVED', resolved_at = ?
                        WHERE id = (
                            SELECT id FROM incidents
                            WHERE service_name = ? AND status = 'OPEN'
                            ORDER BY opened_at DESC
                            LIMIT 1
                        )
                        """,
                        (inc.timestamp, inc.service_name),
                    )

    async def get_recent_logs(
        self,
        limit: int = 50,
        service_name: str | None = None,
    ) -> list[dict[str, Any]]:
        """Query most recent ingested logs, optionally filtered by service."""
        async with self._lock:
            return await asyncio.to_thread(self._get_recent_logs_sync, limit, service_name)

    def _get_recent_logs_sync(
        self,
        limit: int,
        service_name: str | None,
    ) -> list[dict[str, Any]]:
        conn = self._require_conn()
        if service_name:
            cursor = conn.execute(
                """
                SELECT id, service_name, level, latency_ms, status_code, protocol, message, created_at
                FROM raw_logs
                WHERE service_name = ?
                ORDER BY created_at DESC, id DESC
                LIMIT ?
                """,
                (service_name, limit),
            )
        else:
            cursor = conn.execute(
                """
                SELECT id, service_name, level, latency_ms, status_code, protocol, message, created_at
                FROM raw_logs
                ORDER BY created_at DESC, id DESC
                LIMIT ?
                """,
                (limit,),
            )
        return [dict(row) for row in cursor.fetchall()]

    async def get_metrics_history(
        self,
        service_name: str | None = None,
        limit: int = 60,
    ) -> list[dict[str, Any]]:
        """Return recent metric snapshot rows ordered oldest-to-newest for charting."""
        async with self._lock:
            return await asyncio.to_thread(
                self._get_metrics_history_sync, service_name, limit
            )

    def _get_metrics_history_sync(
        self,
        service_name: str | None,
        limit: int,
    ) -> list[dict[str, Any]]:
        conn = self._require_conn()
        if service_name:
            cursor = conn.execute(
                """
                SELECT service_name, bucket_time, total_requests, error_count,
                       error_rate, rps, p50_ms, p95_ms, p99_ms
                FROM metric_snapshots
                WHERE service_name = ?
                ORDER BY bucket_time DESC, id DESC
                LIMIT ?
                """,
                (service_name, limit),
            )
        else:
            cursor = conn.execute(
                """
                SELECT service_name, bucket_time, total_requests, error_count,
                       error_rate, rps, p50_ms, p95_ms, p99_ms
                FROM metric_snapshots
                ORDER BY bucket_time DESC, id DESC
                LIMIT ?
                """,
                (limit,),
            )
        rows = [dict(row) for row in cursor.fetchall()]
        rows.reverse()
        return rows

    async def get_incidents(self, limit: int = 50) -> list[dict[str, Any]]:
        """Return recent open and resolved incidents."""
        async with self._lock:
            return await asyncio.to_thread(self._get_incidents_sync, limit)

    def _get_incidents_sync(self, limit: int) -> list[dict[str, Any]]:
        conn = self._require_conn()
        cursor = conn.execute(
            """
            SELECT id, service_name, metric_type, status, observed_value,
                   threshold_value, summary, opened_at, resolved_at
            FROM incidents
            ORDER BY opened_at DESC, id DESC
            LIMIT ?
            """,
            (limit,),
        )
        return [dict(row) for row in cursor.fetchall()]

    async def get_total_persisted_logs(self) -> int:
        """Return total persisted log count."""
        async with self._lock:
            return await asyncio.to_thread(self._count_logs_sync)

    def _count_logs_sync(self) -> int:
        conn = self._require_conn()
        row = conn.execute("SELECT COUNT(*) AS cnt FROM raw_logs").fetchone()
        return int(row["cnt"]) if row else 0
