"""Run with:  python -m pytest -q"""
import json
import sqlite3
import sys
from pathlib import Path

import pytest
import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import ingest  # noqa: E402
import load_normalized as ln  # noqa: E402
import transform_star as ts  # noqa: E402


def feature(eid="us1", mag=4.0, updated=2000, status="automatic", lon=10.0, lat=20.0):
    return {"type": "Feature", "id": eid,
            "geometry": {"type": "Point", "coordinates": [lon, lat, 10.0]},
            "properties": {"mag": mag, "place": "5 km N of Town, Chile", "time": 1_000_000,
                           "updated": updated, "status": status, "net": "us",
                           "magType": "mb", "type": "earthquake", "tsunami": 0, "sig": 300}}


def write_quakes(landing: Path, name: str, features):
    p = landing / "earthquakes" / "dt=2026-01-01" / name
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps({"type": "FeatureCollection", "features": features}))
    return p


def event_row(db, eid):
    with sqlite3.connect(db) as c:
        return c.execute("SELECT magnitude, review_status FROM earthquake_event WHERE event_id=?",
                         (eid,)).fetchone()


# ---------------------------------------------------------------- dedup
def test_reload_same_file_is_idempotent(tmp_path):
    db, landing = tmp_path / "t.db", tmp_path / "lz"
    write_quakes(landing, "a.geojson", [feature()])
    ln.run(db, landing)
    second = ln.run(db, landing)
    assert second["earthquakes"]["skipped_files"] == 1
    assert second["table_counts"]["earthquake_event"] == 1


def test_newer_version_wins_and_older_is_ignored(tmp_path):
    db, landing = tmp_path / "t.db", tmp_path / "lz"
    write_quakes(landing, "a.geojson", [feature(mag=4.0, updated=2000)])
    ln.run(db, landing)
    write_quakes(landing, "b.geojson", [feature(mag=4.3, updated=3000, status="reviewed")])
    ln.run(db, landing)
    assert event_row(db, "us1") == (4.3, "reviewed")
    write_quakes(landing, "c.geojson", [feature(mag=3.9, updated=1000)])  # late, stale file
    out = ln.run(db, landing)
    assert out["earthquakes"]["unchanged"] == 1
    assert event_row(db, "us1") == (4.3, "reviewed")


def test_duplicates_inside_one_batch(tmp_path):
    db, landing = tmp_path / "t.db", tmp_path / "lz"
    write_quakes(landing, "a.geojson", [feature(mag=4.0, updated=2000)])
    write_quakes(landing, "b.geojson", [feature(mag=4.5, updated=5000)])
    out = ln.run(db, landing)
    assert out["table_counts"]["earthquake_event"] == 1
    assert event_row(db, "us1")[0] == 4.5


def test_bad_records_are_quarantined(tmp_path):
    db, landing = tmp_path / "t.db", tmp_path / "lz"
    write_quakes(landing, "a.geojson", [feature(), feature(eid="bad", lat=123.0)])
    out = ln.run(db, landing)
    assert out["earthquakes"]["rejected"] == 1
    assert out["table_counts"]["load_reject"] == 1


# ---------------------------------------------------------------- weather reshape
def test_hourly_arrays_become_rows_and_nearest_hour_is_picked():
    hourly = {"time": ["1970-01-01T00:00", "1970-01-01T01:00"], "temperature_2m": [1.0, 2.0]}
    rows = ln.hourly_rows(hourly)
    assert rows == [{"time": "1970-01-01T00:00", "temperature_2m": 1.0},
                    {"time": "1970-01-01T01:00", "temperature_2m": 2.0}]
    assert ln.nearest_hour(rows, 50 * 60 * 1000)["temperature_2m"] == 2.0


# ---------------------------------------------------------------- star schema
def test_star_schema_builds(tmp_path):
    db, landing = tmp_path / "t.db", tmp_path / "lz"
    write_quakes(landing, "a.geojson", [feature(), feature(eid="us2", status="deleted")])
    ln.run(db, landing)
    counts = ts.run(db)
    assert counts["fact_earthquake"] == 1  # deleted event excluded
    with sqlite3.connect(db) as c:
        assert c.execute("SELECT region FROM dim_location").fetchone()[0] == "Chile"


# ---------------------------------------------------------------- retries
class FakeResp:
    def __init__(self, status, body=None, headers=None):
        self.status_code, self._body, self.headers, self.text = status, body, headers or {}, ""

    def json(self):
        return self._body


class FakeSession:
    def __init__(self, responses):
        self.responses, self.calls = list(responses), 0

    def get(self, *a, **k):
        self.calls += 1
        r = self.responses.pop(0)
        if isinstance(r, Exception):
            raise r
        return r


def test_retries_on_429_and_timeout_then_succeeds(monkeypatch):
    sleeps = []
    monkeypatch.setattr(ingest.time, "sleep", sleeps.append)
    s = FakeSession([FakeResp(429, headers={"Retry-After": "2"}),
                     requests.Timeout(), FakeResp(200, {"ok": True})])
    assert ingest.get_json(s, "http://x") == {"ok": True}
    assert s.calls == 3 and sleeps[0] == 2.0  # honored Retry-After


def test_client_errors_fail_fast(monkeypatch):
    monkeypatch.setattr(ingest.time, "sleep", lambda _: None)
    s = FakeSession([FakeResp(404)])
    with pytest.raises(ingest.FetchError):
        ingest.get_json(s, "http://x")
    assert s.calls == 1


def test_gives_up_after_max_retries(monkeypatch):
    monkeypatch.setattr(ingest.time, "sleep", lambda _: None)
    s = FakeSession([FakeResp(503)] * 3)
    with pytest.raises(ingest.FetchError):
        ingest.get_json(s, "http://x", max_retries=3)
