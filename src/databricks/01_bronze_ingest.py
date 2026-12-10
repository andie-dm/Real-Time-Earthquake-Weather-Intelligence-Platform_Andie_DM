# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze: ingest live API data
# MAGIC 1. Runs the same `src/ingest.py` used locally. It calls USGS and Open-Meteo with retries and
# MAGIC    backoff, and writes the raw JSON into the Unity Catalog **Volume** (the landing zone).
# MAGIC 2. **Auto Loader** (`cloudFiles`) picks up only the *new* files and appends them to Bronze Delta
# MAGIC    tables, storing the raw text exactly as received plus lineage columns. Bronze is never updated
# MAGIC    or deleted, so any later layer can be rebuilt from it.
# MAGIC
# MAGIC The raw payload is stored as a string rather than an inferred schema. This means a new field
# MAGIC from USGS (schema evolution) can never break Bronze. Silver parses the fields it knows about.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("feed", "2.5_day")  # all_hour, all_day, 2.5_day, 4.5_week, ...
catalog = dbutils.widgets.get("catalog")
feed = dbutils.widgets.get("feed")

landing = f"/Volumes/{catalog}/quake_bronze/landing_zone"
checkpoints = f"/Volumes/{catalog}/quake_bronze/checkpoints"

# COMMAND ----------

import os, sys

os.environ["LANDING_ZONE"] = landing          # must be set before importing ingest
# Optional: a key stored in a Databricks secret scope, never in code:
# os.environ["OPEN_METEO_API_KEY"] = dbutils.secrets.get("quake", "open_meteo_api_key")

# This notebook lives in <repo>/src/databricks, and ingest.py lives in <repo>/src
sys.path.insert(0, os.path.abspath(".."))
import importlib, ingest
importlib.reload(ingest)

summary = ingest.run(feed=feed)
summary

# COMMAND ----------

from pyspark.sql import functions as F

def load_to_bronze(source: str, table: str):
    """Incrementally copy new landing files into a Bronze Delta table (exactly-once via checkpoint)."""
    query = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "binaryFile")
        .option("pathGlobFilter", "*.geojson" if source == "earthquakes" else "*.json")
        .option("recursiveFileLookup", "true")
        .load(f"{landing}/{source}")
        .select(
            F.col("path").alias("source_file"),
            F.col("content").cast("string").alias("raw_json"),
            F.sha2(F.col("content"), 256).alias("file_sha256"),
            F.col("length").alias("file_bytes"),
            F.col("modificationTime").alias("file_modified_at"),
            F.current_timestamp().alias("ingested_at"),
        )
        .writeStream
        .option("checkpointLocation", f"{checkpoints}/{table}")
        .trigger(availableNow=True)          # process everything new, then stop (batch-style)
        .toTable(f"{catalog}.quake_bronze.{table}")
    )
    query.awaitTermination()
    return spark.table(f"{catalog}.quake_bronze.{table}").count()

print("bronze.earthquakes_raw rows:", load_to_bronze("earthquakes", "earthquakes_raw"))
print("bronze.weather_raw rows:    ", load_to_bronze("weather", "weather_raw"))

# COMMAND ----------

display(spark.sql(f"""
  SELECT source_file, file_bytes, ingested_at
  FROM {catalog}.quake_bronze.earthquakes_raw ORDER BY ingested_at DESC LIMIT 5"""))
