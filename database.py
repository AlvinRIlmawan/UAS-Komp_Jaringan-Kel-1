"""Feeder/load stage dan entity grouping menggunakan SQLite (RDBMS)."""
from __future__ import annotations

import json
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from config import DATABASE_PATH
from transform import haversine_km, text_similarity


def connect(db_path: str | None = None) -> sqlite3.Connection:
    path = db_path or DATABASE_PATH
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def init_db(db_path: str | None = None) -> None:
    with connect(db_path) as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS batch_runs (
                batch_id TEXT PRIMARY KEY,
                provider TEXT NOT NULL,
                status TEXT NOT NULL,
                raw_count INTEGER NOT NULL DEFAULT 0,
                transformed_count INTEGER NOT NULL DEFAULT 0,
                load_summary_json TEXT,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS event_groups (
                group_id TEXT PRIMARY KEY,
                category TEXT NOT NULL,
                canonical_title TEXT NOT NULL,
                location_hint TEXT,
                first_seen TEXT NOT NULL,
                last_seen TEXT NOT NULL,
                record_count INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS records (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                batch_id TEXT,
                provider TEXT NOT NULL,
                source_id TEXT NOT NULL,
                event_time TEXT NOT NULL,
                title TEXT NOT NULL,
                description TEXT,
                clean_text TEXT,
                location TEXT,
                location_hint TEXT,
                latitude REAL,
                longitude REAL,
                magnitude REAL,
                category TEXT NOT NULL,
                severity TEXT,
                keywords_json TEXT,
                source_url TEXT,
                data_kind TEXT,
                group_id TEXT NOT NULL,
                raw_json TEXT,
                loaded_at TEXT NOT NULL,
                UNIQUE(provider, source_id),
                FOREIGN KEY(group_id) REFERENCES event_groups(group_id)
            );
            CREATE INDEX IF NOT EXISTS idx_records_event_time ON records(event_time);
            CREATE INDEX IF NOT EXISTS idx_records_category ON records(category);
            CREATE INDEX IF NOT EXISTS idx_records_group_id ON records(group_id);
            CREATE INDEX IF NOT EXISTS idx_records_batch_id ON records(batch_id);
            """
        )


def _parse_time(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _find_existing_group(conn: sqlite3.Connection, record: dict) -> str | None:
    """Entity matching: kedekatan spasial-waktu, lokasi/gazetteer, atau kemiripan teks."""
    event_time = _parse_time(record["event_time"])
    lower = (event_time - timedelta(days=2)).isoformat()
    upper = (event_time + timedelta(days=2)).isoformat()
    candidates = conn.execute(
        """SELECT group_id, event_time, title, location_hint, latitude, longitude
           FROM records WHERE category=? AND event_time BETWEEN ? AND ?
           ORDER BY ABS(julianday(event_time)-julianday(?)) LIMIT 300""",
        (record["category"], lower, upper, record["event_time"]),
    ).fetchall()

    for old in candidates:
        old_time = _parse_time(old["event_time"])
        time_delta_minutes = abs((event_time - old_time).total_seconds()) / 60
        # Sensor/geospatial: lokasi episenter maksimum 35 km dan waktu maksimum 30 menit.
        if (
            record.get("latitude") is not None and record.get("longitude") is not None
            and old["latitude"] is not None and old["longitude"] is not None
            and time_delta_minutes <= 30
        ):
            distance = haversine_km(
                record["latitude"], record["longitude"], old["latitude"], old["longitude"]
            )
            if distance <= 35:
                return old["group_id"]

        # Artikel tanpa koordinat: cocokkan gazetteer/lokasi dan rentang 24 jam.
        new_location = (record.get("location_hint") or "").strip().lower()
        old_location = (old["location_hint"] or "").strip().lower()
        hours = time_delta_minutes / 60
        if new_location and old_location and new_location == old_location and hours <= 24:
            return old["group_id"]

        # Fallback text matching untuk judul berita/rekaman yang berbeda format.
        if time_delta_minutes <= 24 * 60 and text_similarity(record["title"], old["title"]) >= 0.80:
            return old["group_id"]
    return None


def save_records(records: list[dict], batch_id: str, db_path: str | None = None) -> dict:
    init_db(db_path)
    inserted = 0
    duplicates = 0
    new_groups = 0
    matched_groups = 0
    loaded_at = datetime.now(timezone.utc).isoformat()

    with connect(db_path) as conn:
        for record in records:
            exists = conn.execute(
                "SELECT 1 FROM records WHERE provider=? AND source_id=?",
                (record["provider"], record["source_id"]),
            ).fetchone()
            if exists:
                duplicates += 1
                continue

            group_id = _find_existing_group(conn, record)
            if group_id:
                matched_groups += 1
            else:
                group_id = str(uuid.uuid4())
                new_groups += 1
                conn.execute(
                    """INSERT INTO event_groups
                       (group_id, category, canonical_title, location_hint, first_seen, last_seen, record_count)
                       VALUES (?, ?, ?, ?, ?, ?, 0)""",
                    (
                        group_id, record["category"], record["title"], record.get("location_hint"),
                        record["event_time"], record["event_time"],
                    ),
                )

            conn.execute(
                """INSERT OR IGNORE INTO records (
                    batch_id, provider, source_id, event_time, title, description, clean_text,
                    location, location_hint, latitude, longitude, magnitude, category, severity,
                    keywords_json, source_url, data_kind, group_id, raw_json, loaded_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    batch_id, record["provider"], record["source_id"], record["event_time"],
                    record["title"], record.get("description"), record.get("clean_text"),
                    record.get("location"), record.get("location_hint"), record.get("latitude"),
                    record.get("longitude"), record.get("magnitude"), record["category"],
                    record.get("severity"), json.dumps(record.get("keywords", []), ensure_ascii=False),
                    record.get("source_url"), record.get("data_kind"), group_id,
                    json.dumps(record.get("raw_payload", {}), ensure_ascii=False, default=str), loaded_at,
                ),
            )
            conn.execute(
                """UPDATE event_groups SET
                       record_count = (SELECT COUNT(*) FROM records WHERE group_id=?),
                       last_seen = CASE WHEN last_seen < ? THEN ? ELSE last_seen END
                   WHERE group_id=?""",
                (group_id, record["event_time"], record["event_time"], group_id),
            )
            inserted += 1

    return {
        "batch_id": batch_id,
        "received": len(records),
        "inserted": inserted,
        "duplicates_skipped": duplicates,
        "new_groups": new_groups,
        "matched_to_existing_group": matched_groups,
        "database": db_path or DATABASE_PATH,
    }


def get_stats(db_path: str | None = None) -> dict:
    init_db(db_path)
    with connect(db_path) as conn:
        total = conn.execute("SELECT COUNT(*) FROM records").fetchone()[0]
        groups = conn.execute("SELECT COUNT(*) FROM event_groups").fetchone()[0]
        batches = [dict(row) for row in conn.execute(
            "SELECT batch_id, provider, status, raw_count, transformed_count, updated_at FROM batch_runs ORDER BY updated_at DESC LIMIT 10"
        )]
        providers = [dict(row) for row in conn.execute(
            "SELECT provider, COUNT(*) AS total FROM records GROUP BY provider ORDER BY total DESC"
        )]
        categories = [dict(row) for row in conn.execute(
            "SELECT category, COUNT(*) AS total FROM records GROUP BY category ORDER BY total DESC"
        )]
        recent = [dict(row) for row in conn.execute(
            "SELECT provider, event_time, category, title, location, severity, group_id "
            "FROM records ORDER BY event_time DESC LIMIT 10"
        )]
    return {"total_records": total, "total_event_groups": groups, "recent_batches": batches,
            "by_provider": providers, "by_category": categories, "recent_records": recent}


def register_batch(batch_id: str, provider: str, raw_count: int, status: str, db_path: str | None = None) -> None:
    init_db(db_path)
    now = datetime.now(timezone.utc).isoformat()
    with connect(db_path) as conn:
        conn.execute(
            """INSERT INTO batch_runs (batch_id, provider, status, raw_count, transformed_count, load_summary_json, updated_at)
               VALUES (?, ?, ?, ?, 0, NULL, ?)
               ON CONFLICT(batch_id) DO UPDATE SET provider=excluded.provider, status=excluded.status,
               raw_count=excluded.raw_count, updated_at=excluded.updated_at""",
            (batch_id, provider, status, raw_count, now),
        )


def update_batch_status(batch_id: str, status: str, transformed_count: int | None = None,
                        load_summary: dict | None = None, db_path: str | None = None) -> None:
    init_db(db_path)
    now = datetime.now(timezone.utc).isoformat()
    with connect(db_path) as conn:
        conn.execute(
            """UPDATE batch_runs SET status=?,
               transformed_count=COALESCE(?, transformed_count),
               load_summary_json=COALESCE(?, load_summary_json), updated_at=?
               WHERE batch_id=?""",
            (status, transformed_count,
             json.dumps(load_summary, ensure_ascii=False, default=str) if load_summary is not None else None,
             now, batch_id),
        )


def get_batch_status(batch_id: str, db_path: str | None = None) -> dict | None:
    init_db(db_path)
    with connect(db_path) as conn:
        row = conn.execute("SELECT * FROM batch_runs WHERE batch_id=?", (batch_id,)).fetchone()
    if row is None:
        return None
    result = dict(row)
    if result.get("load_summary_json"):
        result["load_summary"] = json.loads(result.pop("load_summary_json"))
    else:
        result.pop("load_summary_json", None)
    return result


def get_batch_count(batch_id: str, db_path: str | None = None) -> int:
    init_db(db_path)
    with connect(db_path) as conn:
        return int(conn.execute("SELECT COUNT(*) FROM records WHERE batch_id=?", (batch_id,)).fetchone()[0])
