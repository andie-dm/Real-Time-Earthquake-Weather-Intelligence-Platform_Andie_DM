# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver: clean, validate, deduplicate into 3NF tables
# MAGIC * Parses only Bronze files **not yet loaded** (tracked in `quake_silver.ingested_file`).
# MAGIC * Flattens the nested GeoJSON (`features[] → properties / geometry.coordinates[]`).
# MAGIC * **Data quality:** invalid rows are routed to `load_reject` instead of failing the run.
# MAGIC * **Dedup:** keeps the latest `updated` version per event, then runs a `MERGE` that only
# MAGIC   overwrites when the incoming version is newer (see `docs/dedup_strategy.md`).
# MAGIC * **Weather:** reshapes Open-Meteo's parallel hourly arrays into rows (`arrays_zip` + `explode`)
# MAGIC   and keeps the hour closest to each earthquake.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
catalog = dbutils.widgets.get("catalog")
B, S = f"{catalog}.quake_bronze", f"{catalog}.quake_silver"
spark.conf.set("spark.sql.session.timeZone", "UTC")  # all timestamps are UTC

from pyspark.sql import functions as F, Window
from pyspark.sql.types import (ArrayType, DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType)

def new_files(bronze_table: str):
    """Bronze rows whose (path, sha256) has not been loaded into Silver yet."""
    loaded = spark.table(f"{S}.ingested_file").select(
        F.col("file_path").alias("lf_path"), F.col("file_sha256").alias("lf_sha"))
    return (spark.table(bronze_table)
            .dropDuplicates(["source_file", "file_sha256"])
            .join(loaded, (F.col("source_file") == F.col("lf_path")) &
                          (F.col("file_sha256") == F.col("lf_sha")), "left_anti"))

def record_files(df, source: str, count_col):
    (df.select(F.col("source_file").alias("file_path"), F.lit(source).alias("source"),
               "file_sha256", count_col.cast("int").alias("record_count"),
               F.current_timestamp().alias("loaded_at_utc"))
       .write.mode("append").saveAsTable(f"{S}.ingested_file"))

# COMMAND ----------

# MAGIC %md ## Earthquakes

# COMMAND ----------

props = StructType([
    StructField("mag", DoubleType()), StructField("place", StringType()),
    StructField("time", LongType()), StructField("updated", LongType()),
    StructField("url", StringType()), StructField("felt", IntegerType()),
    StructField("cdi", DoubleType()), StructField("mmi", DoubleType()),
    StructField("alert", StringType()), StructField("status", StringType()),
    StructField("tsunami", IntegerType()), StructField("sig", IntegerType()),
    StructField("net", StringType()), StructField("nst", IntegerType()),
    StructField("rms", DoubleType()), StructField("gap", DoubleType()),
    StructField("magType", StringType()), StructField("type", StringType()),
])
fc_schema = StructType([StructField("features", ArrayType(StructType([
    StructField("id", StringType()),
    StructField("properties", props),
    StructField("geometry", StructType([StructField("coordinates", ArrayType(DoubleType()))])),
])))])

eq_files = new_files(f"{B}.earthquakes_raw").withColumn("fc", F.from_json("raw_json", fc_schema))

features = (
    eq_files.select("source_file", F.explode("fc.features").alias("f"))
    .select(
        "source_file",
        F.to_json("f").alias("raw_record"),
        F.col("f.id").alias("event_id"),
        F.col("f.properties.net").alias("network_code"),
        F.col("f.properties.type").alias("event_type"),
        F.lower("f.properties.magType").alias("mag_type_code"),
        F.col("f.properties.mag").alias("magnitude"),
        F.col("f.properties.place").alias("place"),
        F.expr("timestamp_millis(f.properties.time)").alias("event_time_utc"),
        F.expr("timestamp_millis(f.properties.updated)").alias("updated_time_utc"),
        F.expr("try_element_at(f.geometry.coordinates, 2)").alias("latitude"),
        F.expr("try_element_at(f.geometry.coordinates, 1)").alias("longitude"),
        F.expr("try_element_at(f.geometry.coordinates, 3)").alias("depth_km"),
        F.col("f.properties.status").alias("review_status"),
        F.col("f.properties.alert").alias("alert_level"),
        F.coalesce(F.col("f.properties.tsunami"), F.lit(0)).alias("tsunami_flag"),
        F.col("f.properties.sig").alias("significance"),
        F.col("f.properties.felt").alias("felt_reports"),
        F.col("f.properties.cdi").alias("cdi"),
        F.col("f.properties.mmi").alias("mmi"),
        F.col("f.properties.nst").alias("station_count"),
        F.col("f.properties.gap").alias("azimuthal_gap"),
        F.col("f.properties.rms").alias("rms"),
        F.col("f.properties.url").alias("detail_url"),
    )
)

# ---- Data-quality rules (same as load_normalized.check_feature) ----
c = F.col
dq_reason = (
    F.when(c("event_id").isNull(), "missing id")
    .when(c("event_time_utc").isNull() | c("updated_time_utc").isNull(), "missing time/updated")
    .when(c("latitude").isNull() | c("longitude").isNull(), "missing coordinates")
    .when(~c("latitude").between(-90, 90) | ~c("longitude").between(-180, 180), "coordinates out of range")
    .when(c("depth_km").isNotNull() & ~c("depth_km").between(-10, 800), "depth out of range")
    .when(c("magnitude").isNotNull() & ~c("magnitude").between(-2, 10.5), "magnitude out of range")
    .when(c("network_code").isNull(), "missing network")
    .when(c("event_type").isNull(), "missing event type")
)
checked = features.withColumn("dq_reason", dq_reason)

rejects = checked.filter(c("dq_reason").isNotNull()).select(
    "source_file", c("event_id").alias("record_key"), c("dq_reason").alias("reason"),
    "raw_record", F.current_timestamp().alias("rejected_at_utc"))
rejects.write.mode("append").saveAsTable(f"{S}.load_reject")

# ---- Dedup inside this batch: newest `updated` wins ----
latest = Window.partitionBy("event_id").orderBy(c("updated_time_utc").desc(), c("source_file").desc())
valid = (checked.filter(c("dq_reason").isNull())
         .withColumn("rn", F.row_number().over(latest)).filter("rn = 1")
         .drop("rn", "dq_reason", "raw_record"))
valid.createOrReplaceTempView("valid_events")

# COMMAND ----------

# ---- Lookup tables first (new codes are added automatically) ----
spark.sql(f"""MERGE INTO {S}.seismic_network t
  USING (SELECT DISTINCT network_code FROM valid_events) s ON t.network_code = s.network_code
  WHEN NOT MATCHED THEN INSERT (network_code, network_name) VALUES (s.network_code, NULL)""")
spark.sql(f"""MERGE INTO {S}.magnitude_type t
  USING (SELECT DISTINCT mag_type_code FROM valid_events WHERE mag_type_code IS NOT NULL) s
  ON t.mag_type_code = s.mag_type_code
  WHEN NOT MATCHED THEN INSERT (mag_type_code, description) VALUES (s.mag_type_code, NULL)""")
spark.sql(f"""MERGE INTO {S}.event_type t
  USING (SELECT DISTINCT event_type FROM valid_events) s ON t.event_type = s.event_type
  WHEN NOT MATCHED THEN INSERT (event_type_id, event_type)
       VALUES (xxhash64(s.event_type), s.event_type)""")  # stable surrogate key

# ---- Upsert events: insert new, update only if the incoming version is newer ----
spark.sql(f"""
  CREATE OR REPLACE TEMP VIEW event_updates AS
  SELECT v.event_id, v.network_code, et.event_type_id, v.mag_type_code, v.magnitude, v.place,
         v.event_time_utc, v.updated_time_utc, v.latitude, v.longitude, v.depth_km,
         v.review_status, v.alert_level, v.tsunami_flag, v.significance, v.felt_reports,
         v.cdi, v.mmi, v.station_count, v.azimuthal_gap, v.rms, v.detail_url, v.source_file,
         current_timestamp() AS first_seen_utc, current_timestamp() AS last_loaded_utc
  FROM valid_events v JOIN {S}.event_type et ON et.event_type = v.event_type""")

update_cols = [col for col in spark.table("event_updates").columns
               if col not in ("event_id", "first_seen_utc")]       # first_seen is never overwritten
merge_result = spark.sql(f"""
  MERGE INTO {S}.earthquake_event t USING event_updates s ON t.event_id = s.event_id
  WHEN MATCHED AND s.updated_time_utc > t.updated_time_utc THEN
    UPDATE SET {", ".join(f"t.{col} = s.{col}" for col in update_cols)}
  WHEN NOT MATCHED THEN INSERT *""")
display(merge_result)   # num_inserted_rows / num_updated_rows: evidence for the demo

record_files(eq_files, "earthquakes", F.size("fc.features"))

# COMMAND ----------

# MAGIC %md ## Weather: arrays → rows (`arrays_zip` + `explode`)

# COMMAND ----------

HOURLY = ["temperature_2m", "relative_humidity_2m", "precipitation", "surface_pressure",
          "wind_speed_10m", "wind_direction_10m", "weather_code"]
wx_schema = StructType([
    StructField("fetched_at", StringType()),
    StructField("records", ArrayType(StructType([
        StructField("event_id", StringType()),
        StructField("event_time_ms", LongType()),
        StructField("response", StructType([
            StructField("latitude", DoubleType()), StructField("longitude", DoubleType()),
            StructField("elevation", DoubleType()),
            StructField("hourly", StructType(
                [StructField("time", ArrayType(StringType()))] +
                [StructField(v, ArrayType(DoubleType())) for v in HOURLY])),
        ])),
    ]))),
])

wx_files = new_files(f"{B}.weather_raw").withColumn("wx", F.from_json("raw_json", wx_schema))

records = (wx_files
    .select("source_file", F.col("wx.fetched_at").cast("timestamp").alias("fetched_at_utc"),
            F.explode("wx.records").alias("r"))
    .select("source_file", "fetched_at_utc",
            c("r.event_id").alias("event_id"),
            F.expr("timestamp_millis(r.event_time_ms)").alias("event_ts"),
            c("r.response.latitude").alias("grid_latitude"),
            c("r.response.longitude").alias("grid_longitude"),
            c("r.response.elevation").alias("elevation_m"),
            *[c(f"r.response.hourly.{v}").alias(v) for v in ["time"] + HOURLY]))

# One row per (event, hour): zip the parallel arrays together, then explode.
hourly = (records
    .withColumn("h", F.explode(F.arrays_zip(*[c(v) for v in ["time"] + HOURLY])))
    .withColumn("observation_time_utc", F.to_timestamp("h.time", "yyyy-MM-dd'T'HH:mm"))
    .withColumn("gap_s", F.abs(F.unix_timestamp("observation_time_utc") - F.unix_timestamp("event_ts"))))

nearest = Window.partitionBy("event_id", "source_file").orderBy("gap_s")
newest_fetch = Window.partitionBy("event_id").orderBy(c("fetched_at_utc").desc(), c("source_file").desc())
weather = (hourly
    .withColumn("rn", F.row_number().over(nearest)).filter("rn = 1 AND gap_s <= 5400")
    .withColumn("rn", F.row_number().over(newest_fetch)).filter("rn = 1")
    .select("event_id", "observation_time_utc", "grid_latitude", "grid_longitude", "elevation_m",
            c("h.temperature_2m").alias("temperature_c"),
            c("h.relative_humidity_2m").alias("relative_humidity_pct"),
            c("h.precipitation").alias("precipitation_mm"),
            c("h.surface_pressure").alias("surface_pressure_hpa"),
            c("h.wind_speed_10m").alias("wind_speed_kmh"),
            c("h.wind_direction_10m").alias("wind_direction_deg"),
            c("h.weather_code").cast("int").alias("weather_code"),
            "fetched_at_utc", "source_file"))

# Weather for events that are not in Silver (e.g. rejected quakes) goes to quarantine.
events = spark.table(f"{S}.earthquake_event").select("event_id")
(weather.join(events, "event_id", "left_anti")
    .select("source_file", c("event_id").alias("record_key"),
            F.lit("weather for unknown event").alias("reason"), F.lit(None).cast("string").alias("raw_record"),
            F.current_timestamp().alias("rejected_at_utc"))
    .write.mode("append").saveAsTable(f"{S}.load_reject"))
weather.join(events, "event_id", "left_semi").createOrReplaceTempView("weather_updates")

spark.sql(f"""MERGE INTO {S}.weather_condition t
  USING (SELECT DISTINCT weather_code FROM weather_updates WHERE weather_code IS NOT NULL) s
  ON t.weather_code = s.weather_code
  WHEN NOT MATCHED THEN INSERT (weather_code, description, category)
       VALUES (s.weather_code, concat('WMO code ', s.weather_code), 'Other')""")

display(spark.sql(f"""
  MERGE INTO {S}.weather_observation t USING weather_updates s ON t.event_id = s.event_id
  WHEN MATCHED AND s.fetched_at_utc > t.fetched_at_utc THEN UPDATE SET *
  WHEN NOT MATCHED THEN INSERT *"""))

record_files(wx_files, "weather", F.size("wx.records"))

# COMMAND ----------

# MAGIC %md ## Silver summary

# COMMAND ----------

display(spark.sql(f"""
  SELECT 'earthquake_event' AS table_name, COUNT(*) AS row_count FROM {S}.earthquake_event
  UNION ALL SELECT 'weather_observation', COUNT(*) FROM {S}.weather_observation
  UNION ALL SELECT 'seismic_network', COUNT(*) FROM {S}.seismic_network
  UNION ALL SELECT 'event_type', COUNT(*) FROM {S}.event_type
  UNION ALL SELECT 'magnitude_type', COUNT(*) FROM {S}.magnitude_type
  UNION ALL SELECT 'load_reject', COUNT(*) FROM {S}.load_reject
  UNION ALL SELECT 'ingested_file', COUNT(*) FROM {S}.ingested_file"""))

dupes = spark.sql(f"SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM {S}.earthquake_event").first()[0]
assert dupes == 0, f"{dupes} duplicate event_ids in Silver"
