-- =====================================================================
-- create_tables.sql  -  Normalized (3NF) schema for the Silver layer
-- Runs as-is on SQLite (local dev). The Databricks/Delta version of the
-- same model is created in src/databricks/02_silver_3nf.py.
--
-- 3NF reasoning
--   * Every table has a single-column key and every non-key column depends
--     on the whole key and only the key.
--   * Values that repeat and have their own attributes (network name,
--     magnitude-type description, WMO weather description) live in lookup
--     tables, so they are stored once (no transitive dependencies such as
--     event -> network_code -> network_name).
--   * Weather is a separate entity (1 earthquake : 0..1 observation) because
--     it comes from a different source, on a different schedule.
-- =====================================================================

PRAGMA foreign_keys = ON;

-- ---------- Lineage: every raw file that was loaded --------------------
CREATE TABLE IF NOT EXISTS ingested_file (
    file_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    file_path      TEXT    NOT NULL UNIQUE,
    source         TEXT    NOT NULL CHECK (source IN ('earthquakes', 'weather')),
    file_sha256    TEXT    NOT NULL,
    record_count   INTEGER NOT NULL,
    loaded_at_utc  TEXT    NOT NULL
);

-- ---------- Lookup / reference entities --------------------------------
CREATE TABLE IF NOT EXISTS seismic_network (
    network_code   TEXT PRIMARY KEY,          -- e.g. 'us', 'ci', 'ak'
    network_name   TEXT                       -- e.g. 'USGS National Earthquake Information Center'
);

CREATE TABLE IF NOT EXISTS event_type (
    event_type_id  INTEGER PRIMARY KEY AUTOINCREMENT,
    event_type     TEXT NOT NULL UNIQUE       -- 'earthquake', 'quarry blast', 'explosion', ...
);

CREATE TABLE IF NOT EXISTS magnitude_type (
    mag_type_code  TEXT PRIMARY KEY,          -- 'ml', 'mb', 'mww', ...
    description    TEXT
);

CREATE TABLE IF NOT EXISTS weather_condition (
    weather_code   INTEGER PRIMARY KEY,       -- WMO code from Open-Meteo
    description    TEXT NOT NULL,
    category       TEXT NOT NULL              -- Clear / Cloudy / Fog / Rain / Snow / Storm
);

-- ---------- Core entities ----------------------------------------------
CREATE TABLE IF NOT EXISTS earthquake_event (
    event_id         TEXT    PRIMARY KEY,     -- USGS id, stable across updates (natural key)
    network_code     TEXT    NOT NULL REFERENCES seismic_network(network_code),
    event_type_id    INTEGER NOT NULL REFERENCES event_type(event_type_id),
    mag_type_code    TEXT             REFERENCES magnitude_type(mag_type_code),
    magnitude        REAL,
    place            TEXT,
    event_time_utc   TEXT    NOT NULL,        -- ISO-8601
    updated_time_utc TEXT    NOT NULL,        -- drives deduplication (latest wins)
    latitude         REAL    NOT NULL CHECK (latitude  BETWEEN -90  AND 90),
    longitude        REAL    NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    depth_km         REAL,
    review_status    TEXT    CHECK (review_status IN ('automatic', 'reviewed', 'deleted')),
    alert_level      TEXT    CHECK (alert_level IN ('green', 'yellow', 'orange', 'red')),
    tsunami_flag     INTEGER NOT NULL DEFAULT 0 CHECK (tsunami_flag IN (0, 1)),
    significance     INTEGER,
    felt_reports     INTEGER,
    cdi              REAL,                    -- community intensity
    mmi              REAL,                    -- instrumental intensity
    station_count    INTEGER,
    azimuthal_gap    REAL,
    rms              REAL,
    detail_url       TEXT,
    source_file_id   INTEGER NOT NULL REFERENCES ingested_file(file_id),
    first_seen_utc   TEXT    NOT NULL,
    last_loaded_utc  TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS weather_observation (
    observation_id       INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id             TEXT    NOT NULL UNIQUE REFERENCES earthquake_event(event_id),
    observation_time_utc TEXT    NOT NULL,    -- the hour closest to the quake
    grid_latitude        REAL    NOT NULL,    -- Open-Meteo grid cell actually used
    grid_longitude       REAL    NOT NULL,
    elevation_m          REAL,
    temperature_c        REAL,
    relative_humidity_pct REAL,
    precipitation_mm     REAL,
    surface_pressure_hpa REAL,
    wind_speed_kmh       REAL,
    wind_direction_deg   REAL,
    weather_code         INTEGER REFERENCES weather_condition(weather_code),
    fetched_at_utc       TEXT    NOT NULL,
    source_file_id       INTEGER NOT NULL REFERENCES ingested_file(file_id)
);

-- ---------- Data-quality quarantine ------------------------------------
CREATE TABLE IF NOT EXISTS load_reject (
    reject_id      INTEGER PRIMARY KEY AUTOINCREMENT,
    source_file_id INTEGER NOT NULL REFERENCES ingested_file(file_id),
    record_key     TEXT,
    reason         TEXT NOT NULL,
    raw_record     TEXT,
    rejected_at_utc TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_event_time    ON earthquake_event(event_time_utc);
CREATE INDEX IF NOT EXISTS ix_event_network ON earthquake_event(network_code);
