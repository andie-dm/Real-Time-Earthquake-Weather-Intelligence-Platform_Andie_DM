# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup: schemas, volume and Silver (3NF) tables
# MAGIC Run once (it is safe to re-run). Creates the medallion schemas in Unity Catalog:
# MAGIC
# MAGIC | Layer | Schema | Contents |
# MAGIC |---|---|---|
# MAGIC | Landing | `quake_bronze.landing_zone` (Volume) | raw JSON files written by `ingest.py` |
# MAGIC | Bronze | `quake_bronze` | one row per raw file, never modified (append-only) |
# MAGIC | Silver | `quake_silver` | cleaned, deduplicated, **3NF** tables |
# MAGIC | Gold | `quake_gold` | **star schema** for the dashboard |

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")  # Free Edition's default catalog; use "main" elsewhere
catalog = dbutils.widgets.get("catalog")

for schema in ["quake_bronze", "quake_silver", "quake_gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.quake_bronze.landing_zone")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.quake_bronze.checkpoints")
print(f"Landing zone: /Volumes/{catalog}/quake_bronze/landing_zone")

# COMMAND ----------

# MAGIC %md ## Silver tables: the same 3NF model as `sql/create_tables.sql`, as Delta tables

# COMMAND ----------

S = f"{catalog}.quake_silver"
ddl = [
    f"""CREATE TABLE IF NOT EXISTS {S}.ingested_file (
          file_path STRING NOT NULL, source STRING NOT NULL, file_sha256 STRING NOT NULL,
          record_count INT, loaded_at_utc TIMESTAMP) USING DELTA""",
    f"""CREATE TABLE IF NOT EXISTS {S}.seismic_network (
          network_code STRING NOT NULL, network_name STRING) USING DELTA""",
    f"""CREATE TABLE IF NOT EXISTS {S}.event_type (
          event_type_id BIGINT NOT NULL, event_type STRING NOT NULL) USING DELTA""",
    f"""CREATE TABLE IF NOT EXISTS {S}.magnitude_type (
          mag_type_code STRING NOT NULL, description STRING) USING DELTA""",
    f"""CREATE TABLE IF NOT EXISTS {S}.weather_condition (
          weather_code INT NOT NULL, description STRING NOT NULL, category STRING NOT NULL) USING DELTA""",
    f"""CREATE TABLE IF NOT EXISTS {S}.earthquake_event (
          event_id STRING NOT NULL, network_code STRING NOT NULL, event_type_id BIGINT NOT NULL,
          mag_type_code STRING, magnitude DOUBLE, place STRING,
          event_time_utc TIMESTAMP NOT NULL, updated_time_utc TIMESTAMP NOT NULL,
          latitude DOUBLE NOT NULL, longitude DOUBLE NOT NULL, depth_km DOUBLE,
          review_status STRING, alert_level STRING, tsunami_flag INT, significance INT,
          felt_reports INT, cdi DOUBLE, mmi DOUBLE, station_count INT, azimuthal_gap DOUBLE,
          rms DOUBLE, detail_url STRING, source_file STRING,
          first_seen_utc TIMESTAMP, last_loaded_utc TIMESTAMP) USING DELTA""",
    f"""CREATE TABLE IF NOT EXISTS {S}.weather_observation (
          event_id STRING NOT NULL, observation_time_utc TIMESTAMP NOT NULL,
          grid_latitude DOUBLE, grid_longitude DOUBLE, elevation_m DOUBLE,
          temperature_c DOUBLE, relative_humidity_pct DOUBLE, precipitation_mm DOUBLE,
          surface_pressure_hpa DOUBLE, wind_speed_kmh DOUBLE, wind_direction_deg DOUBLE,
          weather_code INT, fetched_at_utc TIMESTAMP, source_file STRING) USING DELTA""",
    f"""CREATE TABLE IF NOT EXISTS {S}.load_reject (
          source_file STRING, record_key STRING, reason STRING, raw_record STRING,
          rejected_at_utc TIMESTAMP) USING DELTA""",
]
for stmt in ddl:
    spark.sql(stmt)

# Delta CHECK constraints enforce data quality at write time.
def add_constraint(table, name, expr):
    existing = spark.sql(f"SHOW TBLPROPERTIES {table}").filter(f"key = 'delta.constraints.{name}'").count()
    if not existing:
        spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT {name} CHECK ({expr})")

add_constraint(f"{S}.earthquake_event", "valid_lat", "latitude BETWEEN -90 AND 90")
add_constraint(f"{S}.earthquake_event", "valid_lon", "longitude BETWEEN -180 AND 180")
add_constraint(f"{S}.earthquake_event", "valid_mag", "magnitude IS NULL OR magnitude BETWEEN -2 AND 10.5")

# COMMAND ----------

# MAGIC %md ## Seed reference data (MERGE, so re-running never duplicates)

# COMMAND ----------

networks = [
    ("us", "USGS National Earthquake Information Center"), ("ak", "Alaska Earthquake Center"),
    ("ci", "California Integrated Seismic Network: Southern California"),
    ("nc", "California Integrated Seismic Network: Northern California"),
    ("hv", "Hawaiian Volcano Observatory"), ("nn", "Nevada Seismological Laboratory"),
    ("uw", "Pacific Northwest Seismic Network"), ("uu", "University of Utah Seismograph Stations"),
    ("mb", "Montana Bureau of Mines and Geology"), ("nm", "New Madrid Seismic Network"),
    ("se", "Center for Earthquake Research and Information"), ("pr", "Puerto Rico Seismic Network"),
    ("ok", "Oklahoma Seismic Network"), ("tx", "Texas Seismological Network"),
    ("av", "Alaska Volcano Observatory"), ("ld", "Lamont-Doherty Cooperative Seismographic Network"),
]
mag_types = [
    ("ml", "Local (Richter) magnitude"), ("md", "Duration magnitude"),
    ("mb", "Short-period body-wave magnitude"), ("ms", "Surface-wave magnitude"),
    ("mw", "Moment magnitude"), ("mww", "Moment magnitude (W-phase)"),
    ("mwr", "Moment magnitude (regional)"), ("mwb", "Moment magnitude (body wave)"),
    ("mwc", "Moment magnitude (centroid)"), ("mb_lg", "Lg-wave magnitude"), ("mh", "Hand-assigned magnitude"),
]
wmo = [
    (0, "Clear sky", "Clear"), (1, "Mainly clear", "Clear"), (2, "Partly cloudy", "Cloudy"),
    (3, "Overcast", "Cloudy"), (45, "Fog", "Fog"), (48, "Depositing rime fog", "Fog"),
    (51, "Light drizzle", "Rain"), (53, "Moderate drizzle", "Rain"), (55, "Dense drizzle", "Rain"),
    (56, "Light freezing drizzle", "Rain"), (57, "Dense freezing drizzle", "Rain"),
    (61, "Slight rain", "Rain"), (63, "Moderate rain", "Rain"), (65, "Heavy rain", "Rain"),
    (66, "Light freezing rain", "Rain"), (67, "Heavy freezing rain", "Rain"),
    (71, "Slight snow fall", "Snow"), (73, "Moderate snow fall", "Snow"), (75, "Heavy snow fall", "Snow"),
    (77, "Snow grains", "Snow"), (80, "Slight rain showers", "Rain"), (81, "Moderate rain showers", "Rain"),
    (82, "Violent rain showers", "Rain"), (85, "Slight snow showers", "Snow"),
    (86, "Heavy snow showers", "Snow"), (95, "Thunderstorm", "Storm"),
    (96, "Thunderstorm with slight hail", "Storm"), (99, "Thunderstorm with heavy hail", "Storm"),
]

def seed(table, key, rows, columns):
    spark.createDataFrame(rows, columns).createOrReplaceTempView("seed_rows")
    spark.sql(f"""MERGE INTO {table} t USING seed_rows s ON t.{key} = s.{key}
                  WHEN NOT MATCHED THEN INSERT *""")

seed(f"{S}.seismic_network", "network_code", networks, ["network_code", "network_name"])
seed(f"{S}.magnitude_type", "mag_type_code", mag_types, ["mag_type_code", "description"])
seed(f"{S}.weather_condition", "weather_code", wmo, "weather_code int, description string, category string")
display(spark.sql(f"SHOW TABLES IN {S}"))
