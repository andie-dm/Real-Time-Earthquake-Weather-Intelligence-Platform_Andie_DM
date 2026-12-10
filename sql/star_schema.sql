-- =====================================================================
-- star_schema.sql  -  Gold layer (analytics) built from the 3NF tables.
-- Grain of the fact table: ONE ROW PER EARTHQUAKE (latest version,
-- deleted events excluded), with the weather at its epicenter.
-- Rebuilt completely on each run, so it is always consistent with Silver.
-- Needs the SQL function region_of(place), which src/transform_star.py
-- registers. In Databricks the same logic is in 03_gold_star_schema.py.
-- =====================================================================

DROP TABLE IF EXISTS fact_earthquake;
DROP TABLE IF EXISTS dim_date;
DROP TABLE IF EXISTS dim_location;
DROP TABLE IF EXISTS dim_network;
DROP TABLE IF EXISTS dim_magnitude_type;
DROP TABLE IF EXISTS dim_magnitude_class;
DROP TABLE IF EXISTS dim_weather_condition;

-- ---------------- Dimensions ----------------
CREATE TABLE dim_date (
    date_key     INTEGER PRIMARY KEY,   -- yyyymmdd
    full_date    TEXT NOT NULL,
    year         INTEGER, quarter INTEGER, month INTEGER, month_name TEXT,
    day_of_month INTEGER, day_of_week INTEGER, day_name TEXT, is_weekend INTEGER
);
INSERT INTO dim_date
SELECT DISTINCT
    CAST(strftime('%Y%m%d', event_time_utc) AS INTEGER),
    date(event_time_utc),
    CAST(strftime('%Y', event_time_utc) AS INTEGER),
    (CAST(strftime('%m', event_time_utc) AS INTEGER) + 2) / 3,
    CAST(strftime('%m', event_time_utc) AS INTEGER),
    CASE strftime('%m', event_time_utc) WHEN '01' THEN 'January' WHEN '02' THEN 'February'
        WHEN '03' THEN 'March' WHEN '04' THEN 'April' WHEN '05' THEN 'May' WHEN '06' THEN 'June'
        WHEN '07' THEN 'July' WHEN '08' THEN 'August' WHEN '09' THEN 'September'
        WHEN '10' THEN 'October' WHEN '11' THEN 'November' ELSE 'December' END,
    CAST(strftime('%d', event_time_utc) AS INTEGER),
    CAST(strftime('%w', event_time_utc) AS INTEGER),
    CASE strftime('%w', event_time_utc) WHEN '0' THEN 'Sunday' WHEN '1' THEN 'Monday'
        WHEN '2' THEN 'Tuesday' WHEN '3' THEN 'Wednesday' WHEN '4' THEN 'Thursday'
        WHEN '5' THEN 'Friday' ELSE 'Saturday' END,
    CASE WHEN strftime('%w', event_time_utc) IN ('0', '6') THEN 1 ELSE 0 END
FROM earthquake_event;

CREATE TABLE dim_location (
    location_key INTEGER PRIMARY KEY AUTOINCREMENT,
    region       TEXT NOT NULL UNIQUE   -- e.g. 'Alaska', 'Japan', 'CA'
);
INSERT INTO dim_location (region)
SELECT DISTINCT region_of(place) FROM earthquake_event;

CREATE TABLE dim_network (
    network_key  INTEGER PRIMARY KEY AUTOINCREMENT,
    network_code TEXT NOT NULL UNIQUE,
    network_name TEXT
);
INSERT INTO dim_network (network_code, network_name)
SELECT network_code, COALESCE(network_name, 'Network ' || upper(network_code)) FROM seismic_network;

CREATE TABLE dim_magnitude_type (
    mag_type_key  INTEGER PRIMARY KEY AUTOINCREMENT,
    mag_type_code TEXT NOT NULL UNIQUE,
    description   TEXT
);
INSERT INTO dim_magnitude_type (mag_type_code, description)
SELECT mag_type_code, COALESCE(description, 'Unknown') FROM magnitude_type
UNION ALL SELECT 'n/a', 'Not reported';

CREATE TABLE dim_magnitude_class (
    magnitude_class_key INTEGER PRIMARY KEY,
    class_name   TEXT NOT NULL,
    min_mag      REAL, max_mag REAL,     -- [min, max)
    typical_effect TEXT
);
INSERT INTO dim_magnitude_class VALUES
 (0, 'Unknown',  NULL, NULL, 'No magnitude reported'),
 (1, 'Micro',    -2,   2,   'Not felt'),
 (2, 'Minor',     2,   4,   'Often felt, rarely causes damage'),
 (3, 'Light',     4,   5,   'Noticeable shaking, little damage'),
 (4, 'Moderate',  5,   6,   'Damage to poorly built structures'),
 (5, 'Strong',    6,   7,   'Damage in populated areas'),
 (6, 'Major',     7,   8,   'Serious damage over large areas'),
 (7, 'Great',     8,   11,  'Severe damage, can destroy communities');

CREATE TABLE dim_weather_condition (
    weather_key  INTEGER PRIMARY KEY,   -- WMO code, -1 = no weather data
    description  TEXT NOT NULL,
    category     TEXT NOT NULL
);
INSERT INTO dim_weather_condition
SELECT weather_code, description, category FROM weather_condition
UNION ALL SELECT -1, 'No weather data', 'Unknown';

-- ---------------- Fact ----------------
CREATE TABLE fact_earthquake (
    event_id            TEXT PRIMARY KEY,                 -- degenerate dimension
    date_key            INTEGER NOT NULL REFERENCES dim_date(date_key),
    location_key        INTEGER NOT NULL REFERENCES dim_location(location_key),
    network_key         INTEGER NOT NULL REFERENCES dim_network(network_key),
    mag_type_key        INTEGER NOT NULL REFERENCES dim_magnitude_type(mag_type_key),
    magnitude_class_key INTEGER NOT NULL REFERENCES dim_magnitude_class(magnitude_class_key),
    weather_key         INTEGER NOT NULL REFERENCES dim_weather_condition(weather_key),
    event_hour_utc      INTEGER,
    event_type          TEXT,
    depth_class         TEXT,          -- Shallow (<70 km) / Intermediate / Deep (>300 km)
    review_status       TEXT,
    latitude            REAL, longitude REAL,
    -- measures
    magnitude           REAL,
    depth_km            REAL,
    significance        INTEGER,
    felt_reports        INTEGER,
    tsunami_flag        INTEGER,
    temperature_c       REAL,
    relative_humidity_pct REAL,
    precipitation_mm    REAL,
    surface_pressure_hpa REAL,
    wind_speed_kmh      REAL
);

INSERT INTO fact_earthquake
SELECT
    e.event_id,
    CAST(strftime('%Y%m%d', e.event_time_utc) AS INTEGER),
    l.location_key,
    n.network_key,
    mt.mag_type_key,
    COALESCE(mc.magnitude_class_key, 0),
    COALESCE(w.weather_code, -1),
    CAST(strftime('%H', e.event_time_utc) AS INTEGER),
    et.event_type,
    CASE WHEN e.depth_km IS NULL THEN 'Unknown'
         WHEN e.depth_km < 70 THEN 'Shallow'
         WHEN e.depth_km < 300 THEN 'Intermediate' ELSE 'Deep' END,
    e.review_status,
    e.latitude, e.longitude,
    e.magnitude, e.depth_km, e.significance, e.felt_reports, e.tsunami_flag,
    w.temperature_c, w.relative_humidity_pct, w.precipitation_mm,
    w.surface_pressure_hpa, w.wind_speed_kmh
FROM earthquake_event e
JOIN event_type et              ON et.event_type_id = e.event_type_id
JOIN dim_location l             ON l.region = region_of(e.place)
JOIN dim_network n              ON n.network_code = e.network_code
JOIN dim_magnitude_type mt      ON mt.mag_type_code = COALESCE(e.mag_type_code, 'n/a')
LEFT JOIN dim_magnitude_class mc ON e.magnitude >= mc.min_mag AND e.magnitude < mc.max_mag
LEFT JOIN weather_observation w ON w.event_id = e.event_id
WHERE COALESCE(e.review_status, '') <> 'deleted';
