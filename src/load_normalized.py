"""
load_normalized.py - Week 4: load raw landing-zone JSON into the 3NF tables.

    python src/load_normalized.py                 # loads every new file
    python src/load_normalized.py --db data/x.db  # choose database file

Local development uses SQLite (built into Python, nothing to install).
On Databricks the same logic runs as Delta MERGE statements in
src/databricks/02_silver_3nf.py.

Deduplication (see docs/dedup_strategy.md):
  1. File level: a file whose path + SHA-256 was already loaded is skipped,
     so re-running the loader is always safe (idempotent).
  2. Batch level: if the same event appears more than once among the new
     files, only the copy with the latest `updated` timestamp is kept.
  3. Table level: UPSERT on event_id. An existing row is only overwritten
     when the incoming `updated` is newer. Older or identical versions are
     ignored, so a late-arriving stale file can't overwrite newer data.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
LANDING_ZONE = Path(os.getenv("LANDING_ZONE", REPO_ROOT / "landing_zone"))
DB_PATH = Path(os.getenv("DB_PATH", REPO_ROOT / "data" / "earthquakes.db"))
SQL_DIR = REPO_ROOT / "sql"

log = logging.getLogger("load")


# --------------------------------------------------------------------------
# helpers
# --------------------------------------------------------------------------
def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def ms_to_iso(ms: int | float | None) -> str | None:
    if ms is None:
        return None
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat(timespec="seconds")


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def connect(db_path: Path = DB_PATH) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.executescript((SQL_DIR / "create_tables.sql").read_text())
    conn.executescript((SQL_DIR / "seed_reference.sql").read_text())
    return conn


def register_file(conn, path: Path, source: str, record_count: int) -> int | None:
    """Return a new file_id, or None if this exact file was already loaded."""
    digest = sha256(path)
    row = conn.execute("SELECT file_sha256 FROM ingested_file WHERE file_path = ?",
                       (str(path),)).fetchone()
    if row and row[0] == digest:
        return None
    if row:  # same name, different content: reload it
        conn.execute("DELETE FROM ingested_file WHERE file_path = ?", (str(path),))
    cur = conn.execute(
        "INSERT INTO ingested_file (file_path, source, file_sha256, record_count, loaded_at_utc) "
        "VALUES (?, ?, ?, ?, ?)", (str(path), source, digest, record_count, utc_now()))
    return cur.lastrowid


def reject(conn, file_id: int, key: str | None, reason: str, raw) -> None:
    conn.execute(
        "INSERT INTO load_reject (source_file_id, record_key, reason, raw_record, rejected_at_utc) "
        "VALUES (?, ?, ?, ?, ?)", (file_id, key, reason, json.dumps(raw)[:4000], utc_now()))


# --------------------------------------------------------------------------
# Data-quality rules for one GeoJSON feature
# --------------------------------------------------------------------------
def check_feature(f: dict) -> str | None:
    """Return a reason string if the feature is invalid, else None."""
    p = f.get("properties") or {}
    c = (f.get("geometry") or {}).get("coordinates") or []
    if not f.get("id"):
        return "missing id"
    if p.get("time") is None or p.get("updated") is None:
        return "missing time/updated"
    if len(c) < 2 or c[0] is None or c[1] is None:
        return "missing coordinates"
    if not (-180 <= c[0] <= 180 and -90 <= c[1] <= 90):
        return f"coordinates out of range {c[:2]}"
    if len(c) > 2 and c[2] is not None and not (-10 <= c[2] <= 800):
        return f"depth out of range {c[2]}"
    mag = p.get("mag")
    if mag is not None and not (-2 <= mag <= 10.5):
        return f"magnitude out of range {mag}"
    if not p.get("net"):
        return "missing network"
    if not p.get("type"):
        return "missing event type"
    return None


# --------------------------------------------------------------------------
# Earthquakes
# --------------------------------------------------------------------------
UPSERT_EVENT = """
INSERT INTO earthquake_event (
    event_id, network_code, event_type_id, mag_type_code, magnitude, place,
    event_time_utc, updated_time_utc, latitude, longitude, depth_km,
    review_status, alert_level, tsunami_flag, significance, felt_reports,
    cdi, mmi, station_count, azimuthal_gap, rms, detail_url,
    source_file_id, first_seen_utc, last_loaded_utc)
VALUES (:event_id, :network_code, :event_type_id, :mag_type_code, :magnitude, :place,
    :event_time_utc, :updated_time_utc, :latitude, :longitude, :depth_km,
    :review_status, :alert_level, :tsunami_flag, :significance, :felt_reports,
    :cdi, :mmi, :station_count, :azimuthal_gap, :rms, :detail_url,
    :source_file_id, :now, :now)
ON CONFLICT(event_id) DO UPDATE SET
    network_code = excluded.network_code, event_type_id = excluded.event_type_id,
    mag_type_code = excluded.mag_type_code, magnitude = excluded.magnitude,
    place = excluded.place, event_time_utc = excluded.event_time_utc,
    updated_time_utc = excluded.updated_time_utc, latitude = excluded.latitude,
    longitude = excluded.longitude, depth_km = excluded.depth_km,
    review_status = excluded.review_status, alert_level = excluded.alert_level,
    tsunami_flag = excluded.tsunami_flag, significance = excluded.significance,
    felt_reports = excluded.felt_reports, cdi = excluded.cdi, mmi = excluded.mmi,
    station_count = excluded.station_count, azimuthal_gap = excluded.azimuthal_gap,
    rms = excluded.rms, detail_url = excluded.detail_url,
    source_file_id = excluded.source_file_id, last_loaded_utc = excluded.last_loaded_utc
WHERE excluded.updated_time_utc > earthquake_event.updated_time_utc
"""


def event_type_id(conn, name: str) -> int:
    conn.execute("INSERT OR IGNORE INTO event_type (event_type) VALUES (?)", (name,))
    return conn.execute("SELECT event_type_id FROM event_type WHERE event_type = ?", (name,)).fetchone()[0]


def load_earthquake_files(conn, files: list[Path]) -> dict:
    stats = {"files": 0, "skipped_files": 0, "rows_in": 0, "inserted": 0,
             "updated": 0, "unchanged": 0, "rejected": 0, "batch_duplicates": 0}
    # Step 1+2: read new files and keep only the newest version of each event.
    latest: dict[str, tuple[dict, int]] = {}
    for path in files:
        data = json.loads(path.read_text(encoding="utf-8"))
        features = data.get("features", [])
        file_id = register_file(conn, path, "earthquakes", len(features))
        if file_id is None:
            stats["skipped_files"] += 1
            continue
        stats["files"] += 1
        for f in features:
            stats["rows_in"] += 1
            reason = check_feature(f)
            if reason:
                reject(conn, file_id, f.get("id"), reason, f)
                stats["rejected"] += 1
                continue
            prev = latest.get(f["id"])
            if prev:
                stats["batch_duplicates"] += 1
                if prev[0]["properties"]["updated"] >= f["properties"]["updated"]:
                    continue
            latest[f["id"]] = (f, file_id)

    # Step 3: upsert, only overwriting when the incoming version is newer.
    now = utc_now()
    for event_id, (f, file_id) in latest.items():
        p, c = f["properties"], f["geometry"]["coordinates"]
        conn.execute("INSERT OR IGNORE INTO seismic_network (network_code) VALUES (?)", (p["net"],))
        mag_type = (p.get("magType") or "").lower() or None
        if mag_type:
            conn.execute("INSERT OR IGNORE INTO magnitude_type (mag_type_code) VALUES (?)", (mag_type,))
        existed = conn.execute("SELECT 1 FROM earthquake_event WHERE event_id = ?", (event_id,)).fetchone()
        cur = conn.execute(UPSERT_EVENT, {
            "event_id": event_id,
            "network_code": p["net"],
            "event_type_id": event_type_id(conn, p["type"]),
            "mag_type_code": mag_type,
            "magnitude": p.get("mag"),
            "place": p.get("place"),
            "event_time_utc": ms_to_iso(p["time"]),
            "updated_time_utc": ms_to_iso(p["updated"]),
            "latitude": c[1], "longitude": c[0],
            "depth_km": c[2] if len(c) > 2 else None,
            "review_status": p.get("status"),
            "alert_level": p.get("alert"),
            "tsunami_flag": int(bool(p.get("tsunami"))),
            "significance": p.get("sig"),
            "felt_reports": p.get("felt"),
            "cdi": p.get("cdi"), "mmi": p.get("mmi"),
            "station_count": p.get("nst"), "azimuthal_gap": p.get("gap"),
            "rms": p.get("rms"), "detail_url": p.get("url"),
            "source_file_id": file_id, "now": now,
        })
        if not existed:
            stats["inserted"] += 1
        elif cur.rowcount:
            stats["updated"] += 1
        else:
            stats["unchanged"] += 1
    return stats


# --------------------------------------------------------------------------
# Weather: reshape hourly arrays -> rows, keep the hour nearest the quake
# --------------------------------------------------------------------------
def hourly_rows(hourly: dict) -> list[dict]:
    """{'time': [t1, t2], 'temp': [a, b]} -> [{'time': t1, 'temp': a}, {'time': t2, 'temp': b}]"""
    keys = list(hourly.keys())
    return [dict(zip(keys, values)) for values in zip(*(hourly[k] for k in keys))]


def nearest_hour(rows: list[dict], event_time_ms: int) -> dict | None:
    if not rows:
        return None
    def distance(r):
        t = datetime.fromisoformat(r["time"]).replace(tzinfo=timezone.utc)
        return abs(t.timestamp() * 1000 - event_time_ms)
    best = min(rows, key=distance)
    return best if distance(best) <= 90 * 60 * 1000 else None  # within 1.5 h


UPSERT_WEATHER = """
INSERT INTO weather_observation (
    event_id, observation_time_utc, grid_latitude, grid_longitude, elevation_m,
    temperature_c, relative_humidity_pct, precipitation_mm, surface_pressure_hpa,
    wind_speed_kmh, wind_direction_deg, weather_code, fetched_at_utc, source_file_id)
VALUES (:event_id, :obs_time, :glat, :glon, :elev, :temp, :rh, :precip, :pressure,
    :wind, :wind_dir, :code, :fetched_at, :file_id)
ON CONFLICT(event_id) DO UPDATE SET
    observation_time_utc = excluded.observation_time_utc,
    temperature_c = excluded.temperature_c, relative_humidity_pct = excluded.relative_humidity_pct,
    precipitation_mm = excluded.precipitation_mm, surface_pressure_hpa = excluded.surface_pressure_hpa,
    wind_speed_kmh = excluded.wind_speed_kmh, wind_direction_deg = excluded.wind_direction_deg,
    weather_code = excluded.weather_code, fetched_at_utc = excluded.fetched_at_utc,
    source_file_id = excluded.source_file_id
WHERE excluded.fetched_at_utc > weather_observation.fetched_at_utc
"""


def load_weather_files(conn, files: list[Path]) -> dict:
    stats = {"files": 0, "skipped_files": 0, "rows_in": 0, "loaded": 0, "rejected": 0}
    for path in files:
        data = json.loads(path.read_text(encoding="utf-8"))
        records = data.get("records", [])
        file_id = register_file(conn, path, "weather", len(records))
        if file_id is None:
            stats["skipped_files"] += 1
            continue
        stats["files"] += 1
        for rec in records:
            stats["rows_in"] += 1
            eid = rec.get("event_id")
            if not conn.execute("SELECT 1 FROM earthquake_event WHERE event_id = ?", (eid,)).fetchone():
                reject(conn, file_id, eid, "weather for unknown event", {"event_id": eid})
                stats["rejected"] += 1
                continue
            resp = rec.get("response") or {}
            hour = nearest_hour(hourly_rows(resp.get("hourly") or {}), rec["event_time_ms"])
            if hour is None:
                reject(conn, file_id, eid, "no hourly weather near event time", {"event_id": eid})
                stats["rejected"] += 1
                continue
            code = hour.get("weather_code")
            if code is not None and not conn.execute(
                    "SELECT 1 FROM weather_condition WHERE weather_code = ?", (code,)).fetchone():
                conn.execute("INSERT INTO weather_condition VALUES (?, ?, ?)", (code, f"WMO code {code}", "Other"))
            conn.execute(UPSERT_WEATHER, {
                "event_id": eid,
                "obs_time": hour["time"] + ":00+00:00",
                "glat": resp.get("latitude"), "glon": resp.get("longitude"),
                "elev": resp.get("elevation"),
                "temp": hour.get("temperature_2m"), "rh": hour.get("relative_humidity_2m"),
                "precip": hour.get("precipitation"), "pressure": hour.get("surface_pressure"),
                "wind": hour.get("wind_speed_10m"), "wind_dir": hour.get("wind_direction_10m"),
                "code": code, "fetched_at": data.get("fetched_at", utc_now()), "file_id": file_id,
            })
            stats["loaded"] += 1
    return stats


# --------------------------------------------------------------------------
def run(db_path: Path = DB_PATH, landing: Path = LANDING_ZONE) -> dict:
    conn = connect(db_path)
    try:
        with conn:  # one transaction: all or nothing
            eq = load_earthquake_files(conn, sorted(landing.glob("earthquakes/*/*.geojson")))
            wx = load_weather_files(conn, sorted(landing.glob("weather/*/*.json")))
        totals = {t: conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
                  for t in ("earthquake_event", "weather_observation", "seismic_network",
                            "event_type", "magnitude_type", "load_reject")}
    finally:
        conn.close()
    return {"earthquakes": eq, "weather": wx, "table_counts": totals}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Load landing-zone JSON into 3NF tables")
    parser.add_argument("--db", type=Path, default=DB_PATH)
    parser.add_argument("--landing", type=Path, default=LANDING_ZONE)
    args = parser.parse_args(argv)
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
    print(json.dumps(run(args.db, args.landing), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
