"""
ingest.py - Week 4: API ingestion into the landing zone.

Pulls live earthquakes from the USGS GeoJSON feed, then looks up the weather
at every epicenter with the Open-Meteo Forecast API, and writes both raw
responses (unchanged) into landing_zone/.

    python src/ingest.py                      # default feed: M2.5+ past day
    python src/ingest.py --feed all_hour      # any USGS summary feed name
    python src/ingest.py --max-events 5       # small test run
    python src/ingest.py --skip-weather

Features:
  * Retries with exponential backoff + jitter on timeouts, connection errors,
    HTTP 429 and 5xx. Honors the Retry-After header on rate limits.
  * Weather lookups are batched (many coordinates per request) so we stay well
    under Open-Meteo's free-tier limits, with a polite pause between batches.
  * Light schema validation: features missing required fields are counted and
    logged; NEW fields that USGS adds are logged (schema evolution) but never
    break ingestion - the raw file always keeps everything.
  * Files are written atomically (tmp file + rename) into date partitions,
    and every run is appended to landing_zone/_manifest.jsonl.
  * All settings come from environment variables (see .env.example), so no
    URLs or secrets are hard-coded.
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import os
import random
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

# --------------------------------------------------------------------------
# Configuration (overridable with environment variables)
# --------------------------------------------------------------------------
REPO_ROOT = Path(__file__).resolve().parents[1]

USGS_FEED_URL = os.getenv(
    "USGS_FEED_URL",
    "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/{feed}.geojson",
)
OPEN_METEO_URL = os.getenv("OPEN_METEO_URL", "https://api.open-meteo.com/v1/forecast")
# Open-Meteo needs no key; if you use a paid/commercial endpoint, put the key in
# the environment (or a Databricks secret) - never in code.
OPEN_METEO_API_KEY = os.getenv("OPEN_METEO_API_KEY")

LANDING_ZONE = Path(os.getenv("LANDING_ZONE", REPO_ROOT / "landing_zone"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "5"))
BACKOFF_BASE_SECONDS = float(os.getenv("BACKOFF_BASE_SECONDS", "1.0"))
BACKOFF_MAX_SECONDS = float(os.getenv("BACKOFF_MAX_SECONDS", "60"))
REQUEST_TIMEOUT_SECONDS = float(os.getenv("REQUEST_TIMEOUT_SECONDS", "30"))
WEATHER_BATCH_SIZE = int(os.getenv("WEATHER_BATCH_SIZE", "50"))
WEATHER_PAUSE_SECONDS = float(os.getenv("WEATHER_PAUSE_SECONDS", "1.0"))

HOURLY_WEATHER_VARS = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "surface_pressure",
    "wind_speed_10m",
    "wind_direction_10m",
    "weather_code",
]

RETRYABLE_STATUS = {429, 500, 502, 503, 504}

# Fields we model downstream. Anything else that shows up is "new schema".
REQUIRED_PROPERTIES = {"mag", "time", "updated", "place", "type"}
KNOWN_PROPERTIES = {
    "mag", "place", "time", "updated", "tz", "url", "detail", "felt", "cdi",
    "mmi", "alert", "status", "tsunami", "sig", "net", "code", "ids",
    "sources", "types", "nst", "dmin", "rms", "gap", "magType", "type", "title",
}

log = logging.getLogger("ingest")


class FetchError(RuntimeError):
    """Raised when an API call fails permanently or runs out of retries."""


# --------------------------------------------------------------------------
# HTTP with retries / backoff
# --------------------------------------------------------------------------
def _parse_retry_after(value: str | None) -> float | None:
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        return None  # HTTP-date form is rare for these APIs; fall back to backoff


def backoff_delay(attempt: int, base: float = BACKOFF_BASE_SECONDS,
                  cap: float = BACKOFF_MAX_SECONDS) -> float:
    """Exponential backoff with full jitter: random between 0 and base*2^(n-1)."""
    return random.uniform(0, min(cap, base * 2 ** (attempt - 1))) + base / 2


def get_json(session: requests.Session, url: str, params: dict | None = None,
             max_retries: int = MAX_RETRIES) -> Any:
    """GET a URL and return parsed JSON, retrying transient failures."""
    for attempt in range(1, max_retries + 1):
        retry_after = None
        try:
            resp = session.get(url, params=params, timeout=REQUEST_TIMEOUT_SECONDS)
        except (requests.ConnectionError, requests.Timeout) as exc:
            reason = f"{type(exc).__name__}"
        else:
            if resp.status_code == 200:
                try:
                    return resp.json()
                except ValueError:
                    reason = "response was not valid JSON"
            elif resp.status_code in RETRYABLE_STATUS:
                reason = f"HTTP {resp.status_code}"
                retry_after = _parse_retry_after(resp.headers.get("Retry-After"))
            else:
                # 400/401/404 etc. will not fix themselves - fail fast.
                raise FetchError(f"HTTP {resp.status_code} from {url}: {resp.text[:300]}")

        if attempt == max_retries:
            raise FetchError(f"Giving up on {url} after {max_retries} attempts ({reason})")
        delay = retry_after if retry_after is not None else backoff_delay(attempt)
        log.warning("Attempt %d/%d failed (%s); retrying in %.1fs", attempt, max_retries, reason, delay)
        time.sleep(delay)
    raise FetchError("unreachable")


# --------------------------------------------------------------------------
# Validation / schema evolution
# --------------------------------------------------------------------------
def validate_features(features: list[dict]) -> tuple[list[dict], list[str], set[str]]:
    """Return (valid_features, problems, new_property_names)."""
    valid, problems, new_fields = [], [], set()
    for f in features:
        fid = f.get("id", "<no id>")
        props = f.get("properties") or {}
        coords = (f.get("geometry") or {}).get("coordinates") or []
        missing = REQUIRED_PROPERTIES - props.keys()
        if not f.get("id"):
            problems.append("feature without id")
        elif missing:
            problems.append(f"{fid}: missing {sorted(missing)}")
        elif len(coords) < 2 or coords[0] is None or coords[1] is None:
            problems.append(f"{fid}: missing coordinates")
        else:
            valid.append(f)
        new_fields |= set(props.keys()) - KNOWN_PROPERTIES
    return valid, problems, new_fields


# --------------------------------------------------------------------------
# Landing zone writers
# --------------------------------------------------------------------------
def write_json_atomic(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False)
    try:
        tmp.replace(path)  # atomic on the same filesystem: readers never see half a file
    except OSError:
        # Some object-store mounts (e.g. older Databricks Volume clients) can't rename.
        path.write_text(tmp.read_text(encoding="utf-8"), encoding="utf-8")
        tmp.unlink(missing_ok=True)


def landing_path(source: str, run_ts: datetime, ext: str) -> Path:
    return (LANDING_ZONE / source / f"dt={run_ts:%Y-%m-%d}"
            / f"{source}_{run_ts:%Y%m%dT%H%M%SZ}.{ext}")


# --------------------------------------------------------------------------
# Sources
# --------------------------------------------------------------------------
def fetch_earthquakes(session: requests.Session, feed: str) -> dict:
    url = USGS_FEED_URL.format(feed=feed)
    log.info("Fetching USGS feed %s", url)
    data = get_json(session, url)
    if data.get("type") != "FeatureCollection" or "features" not in data:
        raise FetchError("USGS response is not a GeoJSON FeatureCollection")
    return data


def fetch_weather(session: requests.Session, features: list[dict]) -> list[dict]:
    """Hourly weather around each epicenter. Returns one record per event."""
    records: list[dict] = []
    now_ms = time.time() * 1000
    for start in range(0, len(features), WEATHER_BATCH_SIZE):
        batch = features[start:start + WEATHER_BATCH_SIZE]
        oldest_ms = min(f["properties"]["time"] for f in batch)
        # Enough history to cover the oldest quake in the batch (API max 92 days).
        past_days = min(92, max(1, math.ceil((now_ms - oldest_ms) / 86_400_000) + 1))
        params = {
            "latitude": ",".join(f"{f['geometry']['coordinates'][1]:.4f}" for f in batch),
            "longitude": ",".join(f"{f['geometry']['coordinates'][0]:.4f}" for f in batch),
            "hourly": ",".join(HOURLY_WEATHER_VARS),
            "past_days": past_days,
            "forecast_days": 1,
            "timezone": "GMT",
        }
        if OPEN_METEO_API_KEY:
            params["apikey"] = OPEN_METEO_API_KEY
        log.info("Fetching weather for events %d-%d of %d", start + 1, start + len(batch), len(features))
        resp = get_json(session, OPEN_METEO_URL, params=params)
        responses = resp if isinstance(resp, list) else [resp]  # 1 location -> dict
        if len(responses) != len(batch):
            raise FetchError(f"Open-Meteo returned {len(responses)} results for {len(batch)} locations")
        for f, w in zip(batch, responses):
            records.append({
                "event_id": f["id"],
                "event_time_ms": f["properties"]["time"],
                "latitude": f["geometry"]["coordinates"][1],
                "longitude": f["geometry"]["coordinates"][0],
                "response": w,
            })
        if start + WEATHER_BATCH_SIZE < len(features):
            time.sleep(WEATHER_PAUSE_SECONDS)
    return records


# --------------------------------------------------------------------------
# Orchestration
# --------------------------------------------------------------------------
def run(feed: str = "2.5_day", max_events: int | None = None, skip_weather: bool = False) -> dict:
    run_id = str(uuid.uuid4())
    run_ts = datetime.now(timezone.utc).replace(microsecond=0)
    summary: dict[str, Any] = {"run_id": run_id, "started_at": run_ts.isoformat(), "feed": feed}

    with requests.Session() as session:
        session.headers["User-Agent"] = "data-platform-student-project/1.0"

        quakes = fetch_earthquakes(session, feed)
        quake_file = landing_path("earthquakes", run_ts, "geojson")
        write_json_atomic(quake_file, quakes)  # raw, unmodified
        features = quakes["features"]
        valid, problems, new_fields = validate_features(features)
        for p in problems:
            log.warning("Invalid feature skipped for weather lookup: %s", p)
        if new_fields:
            log.warning("Schema evolution: USGS sent new properties %s (kept in raw file)", sorted(new_fields))
        log.info("Saved %d earthquakes (%d valid) -> %s", len(features), len(valid), quake_file)
        summary.update(earthquake_file=str(quake_file), earthquake_count=len(features),
                       invalid_count=len(problems), new_fields=sorted(new_fields))

        if not skip_weather and valid:
            targets = valid[:max_events] if max_events else valid
            weather = fetch_weather(session, targets)
            weather_file = landing_path("weather", run_ts, "json")
            write_json_atomic(weather_file, {
                "run_id": run_id,
                "fetched_at": run_ts.isoformat(),
                "hourly_variables": HOURLY_WEATHER_VARS,
                "records": weather,
            })
            log.info("Saved weather for %d events -> %s", len(weather), weather_file)
            summary.update(weather_file=str(weather_file), weather_count=len(weather))

    summary["finished_at"] = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    try:
        LANDING_ZONE.mkdir(parents=True, exist_ok=True)
        with (LANDING_ZONE / "_manifest.jsonl").open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(summary) + "\n")
    except OSError as exc:  # Databricks Volumes don't support appends
        log.warning("Could not append to run manifest (%s); continuing", exc)
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--feed", default=os.getenv("USGS_FEED", "2.5_day"),
                        help="USGS summary feed, e.g. all_hour, 2.5_day, 4.5_week")
    parser.add_argument("--max-events", type=int, default=None,
                        help="Only look up weather for the first N events (testing)")
    parser.add_argument("--skip-weather", action="store_true")
    args = parser.parse_args(argv)

    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        summary = run(args.feed, args.max_events, args.skip_weather)
    except FetchError as exc:
        log.error("Ingestion failed: %s", exc)
        return 1
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
