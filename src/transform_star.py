"""
transform_star.py - Week 5: build the star schema (Gold) from the 3NF tables.

    python src/transform_star.py

Runs sql/star_schema.sql inside one transaction, then data-quality checks
that fail loudly if the Gold layer doesn't reconcile with Silver.
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
DB_PATH = Path(os.getenv("DB_PATH", REPO_ROOT / "data" / "earthquakes.db"))

GOLD_TABLES = ["dim_date", "dim_location", "dim_network", "dim_magnitude_type",
               "dim_magnitude_class", "dim_weather_condition", "fact_earthquake"]


def region_of(place: str | None) -> str:
    """'12 km SE of Kissamos, Greece' -> 'Greece'; 'Fiji region' -> 'Fiji region'."""
    if not place or not place.strip():
        return "Unknown"
    tail = place.rsplit(",", 1)[-1].strip()
    if " of " in tail and "," not in place:  # e.g. '100 km S of the Fiji Islands'
        tail = tail.split(" of ", 1)[1].strip()
    return tail or "Unknown"


class QualityCheckError(AssertionError):
    pass


def quality_checks(conn: sqlite3.Connection) -> None:
    q = lambda sql: conn.execute(sql).fetchone()[0]  # noqa: E731
    expected = q("SELECT COUNT(*) FROM earthquake_event WHERE COALESCE(review_status,'') <> 'deleted'")
    actual = q("SELECT COUNT(*) FROM fact_earthquake")
    checks = {
        "fact row count matches non-deleted Silver events": expected == actual,
        "no duplicate event_id in fact": q("SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM fact_earthquake") == 0,
        "every fact row has a date": q("SELECT COUNT(*) FROM fact_earthquake f LEFT JOIN dim_date d "
                                       "USING(date_key) WHERE d.date_key IS NULL") == 0,
        "magnitudes in plausible range": q("SELECT COUNT(*) FROM fact_earthquake "
                                           "WHERE magnitude NOT BETWEEN -2 AND 10.5") == 0,
    }
    failed = [name for name, ok in checks.items() if not ok]
    if failed:
        raise QualityCheckError(f"Gold quality checks failed: {failed}")


def run(db_path: Path = DB_PATH) -> dict:
    conn = sqlite3.connect(db_path)
    conn.create_function("region_of", 1, region_of, deterministic=True)
    try:
        sql = (REPO_ROOT / "sql" / "star_schema.sql").read_text()
        conn.executescript("BEGIN;\n" + sql)  # transaction stays open until commit
        quality_checks(conn)
        conn.commit()
        return {t: conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in GOLD_TABLES}
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    print(json.dumps(run(Path(sys.argv[1]) if len(sys.argv) > 1 else DB_PATH), indent=2))
