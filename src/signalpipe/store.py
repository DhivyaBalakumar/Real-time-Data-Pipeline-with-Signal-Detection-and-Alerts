"""SQLite storage for scored events and alerts.

SQLite in WAL mode handles thousands of inserts a second on one node, needs no
server, and is enough for a single-node pipeline. Writes are batched: the
pipeline buffers rows and flushes them in one transaction. Swap this class for
TimescaleDB/ClickHouse when you outgrow one machine; nothing else changes.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

from .models import Alert, ScoredEvent

SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    ts REAL NOT NULL,
    workload_id TEXT NOT NULL,
    device TEXT NOT NULL,
    region TEXT,
    utilization_pct REAL,
    power_watts REAL,
    temperature_c REAL,
    intensity_g_per_kwh REAL,
    emissions_g REAL,
    score REAL,
    severity TEXT,
    signals TEXT
);
CREATE INDEX IF NOT EXISTS idx_events_wl_ts ON events (workload_id, ts);
CREATE INDEX IF NOT EXISTS idx_events_ts ON events (ts);

CREATE TABLE IF NOT EXISTS alerts (
    id TEXT NOT NULL,
    ts REAL NOT NULL,
    status TEXT NOT NULL,
    workload_id TEXT NOT NULL,
    device TEXT NOT NULL,
    severity TEXT NOT NULL,
    score REAL,
    title TEXT,
    payload TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_alerts_ts ON alerts (ts);
"""


class Store:
    def __init__(self, path: str = "data/signalpipe.db") -> None:
        if path != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.executescript(SCHEMA)
        self.lock = threading.Lock()

    def insert_events(self, events: list[ScoredEvent]) -> None:
        rows = []
        for s in events:
            t = s.event.telemetry
            rows.append((
                t.ts, t.workload_id, t.device, t.region, t.utilization_pct, t.power_watts,
                t.temperature_c, s.event.intensity_g_per_kwh, s.event.emissions_g, s.score,
                s.severity.name,
                json.dumps([{"name": g.name, "strength": round(g.strength, 3)}
                            for g in s.signals if g.strength > 0]),
            ))
        with self.lock, self.conn:
            self.conn.executemany("INSERT INTO events VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", rows)

    def insert_alert(self, alert: Alert) -> None:
        d = alert.to_dict()
        with self.lock, self.conn:
            self.conn.execute(
                "INSERT INTO alerts VALUES (?,?,?,?,?,?,?,?,?)",
                (alert.id, alert.ts, alert.status, alert.workload_id, alert.device,
                 alert.severity.name, alert.score, alert.title, json.dumps(d)),
            )

    def prune(self, retention_s: float, now: float | None = None) -> int:
        cutoff = (now or time.time()) - retention_s
        with self.lock, self.conn:
            cur = self.conn.execute("DELETE FROM events WHERE ts < ?", (cutoff,))
            self.conn.execute("DELETE FROM alerts WHERE ts < ?", (cutoff,))
        return cur.rowcount

    # ---------------------------------------------------------------- reads

    def _all(self, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
        with self.lock:
            return [dict(r) for r in self.conn.execute(sql, params).fetchall()]

    def recent_alerts(self, limit: int = 50) -> list[dict[str, Any]]:
        rows = self._all("SELECT payload FROM alerts ORDER BY ts DESC, rowid DESC LIMIT ?",
                         (limit,))
        return [json.loads(r["payload"]) for r in rows]

    def events(self, workload_id: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        if workload_id:
            rows = self._all("SELECT * FROM events WHERE workload_id = ? ORDER BY ts DESC "
                             "LIMIT ?", (workload_id, limit))
        else:
            rows = self._all("SELECT * FROM events ORDER BY ts DESC LIMIT ?", (limit,))
        for r in rows:
            r["signals"] = json.loads(r["signals"] or "[]")
        return rows

    def workload_summary(self, since_s: float = 3600, now: float | None = None
                         ) -> list[dict[str, Any]]:
        """Per workload/device totals over the last `since_s` seconds of event time."""
        latest = self._all("SELECT MAX(ts) AS t FROM events")[0]["t"]
        if latest is None:
            return []
        cutoff = (now or latest) - since_s
        return self._all(
            """SELECT workload_id, device, region, COUNT(*) AS samples,
                      ROUND(AVG(power_watts), 1) AS avg_power_watts,
                      ROUND(AVG(utilization_pct), 1) AS avg_utilization_pct,
                      ROUND(SUM(emissions_g), 2) AS emissions_g,
                      ROUND(MAX(score), 1) AS max_score
               FROM events WHERE ts >= ?
               GROUP BY workload_id, device ORDER BY emissions_g DESC""",
            (cutoff,),
        )

    def close(self) -> None:
        self.conn.close()
