# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold: star schema for analytics
# MAGIC Fact grain is **one row per earthquake**: its latest version, with deleted events excluded,
# MAGIC and the weather at the epicenter. The same model is in `sql/star_schema.sql` and `docs/star_schema.md`.
# MAGIC Tables are rebuilt with `CREATE OR REPLACE`. This is atomic in Delta, so dashboards never see
# MAGIC a half-built table, and the previous version stays available through time travel.
# MAGIC Surrogate keys use `xxhash64` of the natural key, so they stay stable across rebuilds.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
catalog = dbutils.widgets.get("catalog")
S, G = f"{catalog}.quake_silver", f"{catalog}.quake_gold"
spark.conf.set("spark.sql.session.timeZone", "UTC")

# Same rule as transform_star.region_of(): '12 km SE of Kissamos, Greece' -> 'Greece'
REGION = """COALESCE(NULLIF(CASE
    WHEN place IS NULL THEN NULL
    WHEN instr(place, ',') > 0 THEN trim(element_at(split(place, ','), -1))
    WHEN instr(place, ' of ') > 0 THEN trim(substr(place, instr(place, ' of ') + 4))
    ELSE trim(place) END, ''), 'Unknown')"""

statements = {
"dim_date": f"""
  CREATE OR REPLACE TABLE {G}.dim_date AS
  WITH days AS (
    SELECT explode(sequence(min(to_date(event_time_utc)), max(to_date(event_time_utc)))) AS d
    FROM {S}.earthquake_event)
  SELECT CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key, d AS full_date,
         year(d) AS year, quarter(d) AS quarter, month(d) AS month,
         date_format(d, 'MMMM') AS month_name, dayofmonth(d) AS day_of_month,
         dayofweek(d) AS day_of_week, date_format(d, 'EEEE') AS day_name,
         dayofweek(d) IN (1, 7) AS is_weekend
  FROM days""",

"dim_location": f"""
  CREATE OR REPLACE TABLE {G}.dim_location AS
  SELECT xxhash64(region) AS location_key, region
  FROM (SELECT DISTINCT {REGION} AS region FROM {S}.earthquake_event)""",

"dim_network": f"""
  CREATE OR REPLACE TABLE {G}.dim_network AS
  SELECT xxhash64(network_code) AS network_key, network_code,
         COALESCE(network_name, concat('Network ', upper(network_code))) AS network_name
  FROM {S}.seismic_network""",

"dim_magnitude_type": f"""
  CREATE OR REPLACE TABLE {G}.dim_magnitude_type AS
  SELECT xxhash64(mag_type_code) AS mag_type_key, mag_type_code,
         COALESCE(description, 'Unknown') AS description FROM {S}.magnitude_type
  UNION ALL SELECT xxhash64('n/a'), 'n/a', 'Not reported'""",

"dim_magnitude_class": f"""
  CREATE OR REPLACE TABLE {G}.dim_magnitude_class AS
  SELECT * FROM VALUES
    (0, 'Unknown',  CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE), 'No magnitude reported'),
    (1, 'Micro',    -2.0,  2.0, 'Not felt'),
    (2, 'Minor',     2.0,  4.0, 'Often felt, rarely causes damage'),
    (3, 'Light',     4.0,  5.0, 'Noticeable shaking, little damage'),
    (4, 'Moderate',  5.0,  6.0, 'Damage to poorly built structures'),
    (5, 'Strong',    6.0,  7.0, 'Damage in populated areas'),
    (6, 'Major',     7.0,  8.0, 'Serious damage over large areas'),
    (7, 'Great',     8.0, 11.0, 'Severe damage, can destroy communities')
  AS t(magnitude_class_key, class_name, min_mag, max_mag, typical_effect)""",

"dim_weather_condition": f"""
  CREATE OR REPLACE TABLE {G}.dim_weather_condition AS
  SELECT weather_code AS weather_key, description, category FROM {S}.weather_condition
  UNION ALL SELECT -1, 'No weather data', 'Unknown'""",

"fact_earthquake": f"""
  CREATE OR REPLACE TABLE {G}.fact_earthquake AS
  SELECT
    e.event_id,
    CAST(date_format(e.event_time_utc, 'yyyyMMdd') AS INT)   AS date_key,
    xxhash64({REGION.replace('place', 'e.place')})           AS location_key,
    xxhash64(e.network_code)                                 AS network_key,
    xxhash64(COALESCE(e.mag_type_code, 'n/a'))               AS mag_type_key,
    COALESCE(mc.magnitude_class_key, 0)                      AS magnitude_class_key,
    COALESCE(w.weather_code, -1)                             AS weather_key,
    hour(e.event_time_utc)                                   AS event_hour_utc,
    et.event_type,
    CASE WHEN e.depth_km IS NULL THEN 'Unknown' WHEN e.depth_km < 70 THEN 'Shallow'
         WHEN e.depth_km < 300 THEN 'Intermediate' ELSE 'Deep' END AS depth_class,
    e.review_status, e.event_time_utc, e.latitude, e.longitude,
    e.magnitude, e.depth_km, e.significance, e.felt_reports, e.tsunami_flag,
    w.temperature_c, w.relative_humidity_pct, w.precipitation_mm,
    w.surface_pressure_hpa, w.wind_speed_kmh
  FROM {S}.earthquake_event e
  JOIN {S}.event_type et ON et.event_type_id = e.event_type_id
  LEFT JOIN {G}.dim_magnitude_class mc ON e.magnitude >= mc.min_mag AND e.magnitude < mc.max_mag
  LEFT JOIN {S}.weather_observation w ON w.event_id = e.event_id
  WHERE COALESCE(e.review_status, '') <> 'deleted'""",
}

for name, sql in statements.items():
    spark.sql(sql)
    print(f"built {G}.{name}")

# COMMAND ----------

# MAGIC %md ## Data-quality checks: fail the job if Gold doesn't reconcile with Silver

# COMMAND ----------

def scalar(sql):
    return spark.sql(sql).first()[0]

checks = {
    "fact rows == non-deleted silver events":
        scalar(f"SELECT COUNT(*) FROM {G}.fact_earthquake") ==
        scalar(f"SELECT COUNT(*) FROM {S}.earthquake_event WHERE COALESCE(review_status,'') <> 'deleted'"),
    "no duplicate event_id in fact":
        scalar(f"SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM {G}.fact_earthquake") == 0,
    "every fact row joins to every dimension":
        scalar(f"""SELECT COUNT(*) FROM {G}.fact_earthquake f
                   LEFT JOIN {G}.dim_date d USING (date_key)
                   LEFT JOIN {G}.dim_location l USING (location_key)
                   LEFT JOIN {G}.dim_network n USING (network_key)
                   LEFT JOIN {G}.dim_magnitude_type m USING (mag_type_key)
                   LEFT JOIN {G}.dim_weather_condition w USING (weather_key)
                   WHERE d.date_key IS NULL OR l.location_key IS NULL OR n.network_key IS NULL
                      OR m.mag_type_key IS NULL OR w.weather_key IS NULL""") == 0,
}
for name, ok in checks.items():
    print(("PASS " if ok else "FAIL ") + name)
assert all(checks.values()), "Gold data-quality checks failed"

# COMMAND ----------

display(spark.sql(f"""
  SELECT l.region, COUNT(*) AS quakes, ROUND(MAX(f.magnitude), 1) AS max_mag,
         ROUND(AVG(f.temperature_c), 1) AS avg_temp_c
  FROM {G}.fact_earthquake f JOIN {G}.dim_location l USING (location_key)
  GROUP BY l.region ORDER BY quakes DESC LIMIT 10"""))
