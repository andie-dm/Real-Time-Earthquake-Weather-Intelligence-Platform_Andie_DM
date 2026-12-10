# Architecture

```mermaid
flowchart LR
    subgraph APIs["Public APIs"]
        USGS["USGS Earthquake<br/>GeoJSON feed"]
        OM["Open-Meteo<br/>Forecast API"]
    end

    subgraph Ingest["ingest.py (retries, backoff, validation)"]
        I1["1 · fetch quakes"] --> I2["2 · batch weather lookups<br/>at each epicenter"]
    end

    subgraph DBX["Databricks Lakehouse (Unity Catalog, Delta Lake)"]
        LZ[("Landing zone<br/>UC Volume<br/>raw .geojson / .json")]
        BR["Bronze<br/>earthquakes_raw, weather_raw<br/>(Auto Loader, append-only)"]
        SI["Silver (3NF)<br/>earthquake_event, weather_observation,<br/>seismic_network, event_type, magnitude_type,<br/>weather_condition, load_reject, ingested_file"]
        GO["Gold (star)<br/>fact_earthquake + 6 dimensions"]
        DB["AI/BI Dashboard"]
    end

    USGS --> I1
    OM --> I2
    I1 --> LZ
    I2 --> LZ
    LZ --> BR -->|"parse, DQ checks,<br/>dedup + MERGE"| SI -->|"CREATE OR REPLACE<br/>+ reconciliation checks"| GO --> DB

    JOB{{"Databricks Job (hourly)<br/>bronze → silver → gold<br/>retries + failure alerts"}} -.orchestrates.-> Ingest
    JOB -.-> BR
    JOB -.-> SI
    JOB -.-> GO
```

## Layers

| Layer | Where | What happens | Why |
|---|---|---|---|
| Landing | `landing_zone/` locally, UC Volume on Databricks | Raw API responses saved exactly as received, partitioned by `dt=YYYY-MM-DD` | Replay and debugging: we can always see what the API actually sent |
| Bronze | `quake_bronze.*_raw` | Auto Loader appends each *new* file once (checkpointed), with path, SHA-256 and ingest time | Immutable history; any later layer can be rebuilt from it |
| Silver | `quake_silver.*` (3NF) | Explicit schema, flatten nested JSON, arrays to rows, DQ rules, quarantine, dedup, `MERGE` | Clean single source of truth with no redundancy |
| Gold | `quake_gold.*` (star) | Dimensions and fact table, reconciliation checks | Fast, simple queries for the dashboard |

## Handling the hard parts
* **Rate limits and errors.** Calls are retried with exponential backoff and
  jitter on 429, 5xx, timeouts and connection errors, and `Retry-After` is
  honored. 4xx errors fail fast. Weather lookups are batched 50 locations per
  request with a pause between batches. The job also retries a failed task
  after 2 minutes.
* **Schema evolution.** Bronze stores the raw text, so new fields can never
  break ingestion. `ingest.py` logs any new USGS properties. Silver parses an
  explicit schema: new fields are ignored until we choose to model them, and
  missing fields become NULL.
* **Data quality.**
  * Validation rules cover coordinates, depth, magnitude range and required
    fields.
  * Bad rows go to `load_reject` with a reason, instead of failing the run.
  * Delta `CHECK` constraints are a second line of defense.
  * Gold reconciliation asserts fail the job if the numbers don't add up.
* **Deduplication.** See [dedup_strategy.md](dedup_strategy.md).
* **Secrets.** Neither API needs a key. All configuration comes from
  environment variables (`.env.example`). The code shows where a key would
  come from: `dbutils.secrets.get(...)` on Databricks, an environment
  variable locally. Keys are never committed: `.env` is in `.gitignore`.
* **Idempotency.** Every step can be re-run safely. Files are tracked by hash,
  writes use MERGE, and Gold is rebuilt atomically.
