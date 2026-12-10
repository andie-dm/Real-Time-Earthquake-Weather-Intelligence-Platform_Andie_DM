# ER Diagram: Normalized (3NF) Silver Schema

GitHub renders this diagram automatically. To get a PNG for slides, paste the
code block into <https://mermaid.live> and export it.

```mermaid
erDiagram
    INGESTED_FILE ||--o{ EARTHQUAKE_EVENT : "last loaded from"
    INGESTED_FILE ||--o{ WEATHER_OBSERVATION : "loaded from"
    INGESTED_FILE ||--o{ LOAD_REJECT : "rejected from"
    SEISMIC_NETWORK ||--o{ EARTHQUAKE_EVENT : "reports"
    EVENT_TYPE ||--o{ EARTHQUAKE_EVENT : "classifies"
    MAGNITUDE_TYPE |o--o{ EARTHQUAKE_EVENT : "measures"
    EARTHQUAKE_EVENT ||--o| WEATHER_OBSERVATION : "has weather at epicenter"
    WEATHER_CONDITION |o--o{ WEATHER_OBSERVATION : "describes"

    INGESTED_FILE {
        int file_id PK
        text file_path UK
        text source
        text file_sha256
        int record_count
        text loaded_at_utc
    }
    SEISMIC_NETWORK {
        text network_code PK
        text network_name
    }
    EVENT_TYPE {
        int event_type_id PK
        text event_type UK
    }
    MAGNITUDE_TYPE {
        text mag_type_code PK
        text description
    }
    WEATHER_CONDITION {
        int weather_code PK
        text description
        text category
    }
    EARTHQUAKE_EVENT {
        text event_id PK "USGS natural key"
        text network_code FK
        int event_type_id FK
        text mag_type_code FK
        real magnitude
        text place
        text event_time_utc
        text updated_time_utc "dedup version"
        real latitude
        real longitude
        real depth_km
        text review_status
        text alert_level
        int tsunami_flag
        int significance
        int felt_reports
        int source_file_id FK
    }
    WEATHER_OBSERVATION {
        int observation_id PK
        text event_id FK,UK
        text observation_time_utc
        real grid_latitude
        real grid_longitude
        real temperature_c
        real relative_humidity_pct
        real precipitation_mm
        real surface_pressure_hpa
        real wind_speed_kmh
        real wind_direction_deg
        int weather_code FK
        int source_file_id FK
    }
    LOAD_REJECT {
        int reject_id PK
        int source_file_id FK
        text record_key
        text reason
        text raw_record
    }
```

## Why this is in Third Normal Form

| Rule | How the schema satisfies it |
|---|---|
| **1NF**: atomic values, no repeating groups | The GeoJSON `coordinates` array becomes `latitude`, `longitude` and `depth_km`. Open-Meteo's hourly arrays are reshaped into rows, and only the hour closest to the quake is kept. |
| **2NF**: no partial dependency on part of a key | Every table has a single-column key, so there is no composite key to depend on only partly. |
| **3NF**: no transitive dependency | `network_name` depends on `network_code`, not on the event, so it lives in `SEISMIC_NETWORK`. The same goes for magnitude-type descriptions and WMO weather descriptions. |

## Cardinalities
* Each **earthquake** is reported by exactly one network and has one event type. It has 0 or 1 magnitude types, because USGS sometimes leaves that field empty.
* Each **earthquake** has **zero or one** weather observation. Weather is only looked up for events that pass validation, and the lookup can fail without failing the run.
* Each **raw file** can produce many events, observations and rejects. This gives lineage: every row can be traced back to the file it came from.
