# Star Schema (Gold Layer)

**Business questions it answers:** Where and when are earthquakes happening?
How strong and how deep are they? Which networks report them? What was the
weather at the epicenter?

**Fact grain:** one row per earthquake (its latest version), excluding events
USGS has deleted.

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_EARTHQUAKE : date_key
    DIM_LOCATION ||--o{ FACT_EARTHQUAKE : location_key
    DIM_NETWORK ||--o{ FACT_EARTHQUAKE : network_key
    DIM_MAGNITUDE_TYPE ||--o{ FACT_EARTHQUAKE : mag_type_key
    DIM_MAGNITUDE_CLASS ||--o{ FACT_EARTHQUAKE : magnitude_class_key
    DIM_WEATHER_CONDITION ||--o{ FACT_EARTHQUAKE : weather_key

    FACT_EARTHQUAKE {
        string event_id "degenerate dimension"
        int date_key FK
        bigint location_key FK
        bigint network_key FK
        bigint mag_type_key FK
        int magnitude_class_key FK
        int weather_key FK
        int event_hour_utc
        string depth_class
        string review_status
        double latitude
        double longitude
        double magnitude "measure"
        double depth_km "measure"
        int significance "measure"
        int felt_reports "measure"
        int tsunami_flag "measure"
        double temperature_c "measure"
        double relative_humidity_pct "measure"
        double precipitation_mm "measure"
        double surface_pressure_hpa "measure"
        double wind_speed_kmh "measure"
    }
    DIM_DATE {
        int date_key PK "yyyymmdd"
        date full_date
        int year
        int quarter
        int month
        string month_name
        string day_name
        boolean is_weekend
    }
    DIM_LOCATION {
        bigint location_key PK
        string region "e.g. Alaska, Japan, CA"
    }
    DIM_NETWORK {
        bigint network_key PK
        string network_code
        string network_name
    }
    DIM_MAGNITUDE_TYPE {
        bigint mag_type_key PK
        string mag_type_code
        string description
    }
    DIM_MAGNITUDE_CLASS {
        int magnitude_class_key PK
        string class_name "Minor, Light, Moderate..."
        double min_mag
        double max_mag
        string typical_effect
    }
    DIM_WEATHER_CONDITION {
        int weather_key PK "WMO code, -1 = none"
        string description
        string category
    }
```

## Design decisions
* **Weather is folded into the fact table.** Each quake has at most one
  weather reading, so its numeric values become measures on the fact row,
  and its WMO code points to `dim_weather_condition`. A separate weather fact
  would need a join for every dashboard question.
* **Surrogate keys** in Databricks are `xxhash64(natural_key)`. They stay the
  same across full rebuilds, so a dashboard filter saved yesterday still
  works today. The `-1` weather key and the `n/a` magnitude type are "unknown"
  members, so fact rows never have NULL foreign keys.
* **`dim_magnitude_class`** is a banding dimension. It lets the dashboard
  group by "Moderate" or "Strong" without hard-coding thresholds in every
  chart.
* **`event_id` stays on the fact** as a degenerate dimension, so you can
  click through to the USGS event page.

## How it is built
* Locally: `python src/transform_star.py` runs `sql/star_schema.sql` against
  the SQLite 3NF tables.
* Databricks: `src/databricks/03_gold_star_schema.py` runs `CREATE OR REPLACE
  TABLE ... AS SELECT` from Silver into the `quake_gold` schema.
* Both runs end with reconciliation checks. The fact row count must equal the
  number of non-deleted Silver events, with no duplicate keys and no orphan
  foreign keys. If any check fails, the run fails.
