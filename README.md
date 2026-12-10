# Real-Time-Earthquake-Weather-Intelligence-Platform_Andie_DM

**Track A: Earthquake & Weather Alerts (geospatial)** on **Databricks** (Delta Lake, PySpark,
medallion architecture).

The platform pulls live earthquakes from the [USGS feed](https://earthquake.usgs.gov/earthquakes/feed/v1.0/),
looks up the weather at every epicenter with [Open-Meteo](https://open-meteo.com/en/docs), and stores the raw
responses in a landing zone. It then cleans the data into a normalized (3NF) model and builds a star schema
for a dashboard. A Databricks Job runs the whole pipeline every hour.

See [docs/architecture.md](docs/architecture.md) for the pipeline diagram.

## Repository structure
```
├── src/
│   ├── ingest.py                 # Week 4 · API ingestion (retries, backoff, validation)
│   ├── load_normalized.py        # Week 4 · raw JSON -> 3NF tables (dedup/upsert)
│   ├── transform_star.py         # Week 5 · 3NF -> star schema + quality checks
│   └── databricks/               # Week 5 · the same pipeline on Databricks
│       ├── 00_setup.py           #   schemas, volume, Silver tables, reference data
│       ├── 01_bronze_ingest.py   #   ingest.py -> UC Volume -> Auto Loader -> Bronze
│       ├── 02_silver_3nf.py      #   parse, DQ, dedup, MERGE -> Silver (3NF)
│       ├── 03_gold_star_schema.py#   star schema + reconciliation checks -> Gold
│       └── job.json              #   hourly Databricks Workflow (bronze → silver → gold)
├── sql/
│   ├── create_tables.sql         # 3NF DDL
│   ├── seed_reference.sql        # lookup data (networks, magnitude types, WMO codes)
│   ├── star_schema.sql           # star schema DDL + transforms
│   └── dashboard_queries.sql     # datasets for the AI/BI dashboard
├── docs/
│   ├── architecture.md           # pipeline diagram + design decisions
│   ├── er_diagram.md             # 3NF ER diagram (Mermaid) + normalization notes
│   ├── star_schema.md            # star schema diagram (Mermaid) + design decisions
│   ├── dedup_strategy.md         # how recurring/updated events are handled
│   └── demo_video_script.md      # 5-minute video outline
├── landing_zone/
│   └── sample/                   # sample ingested GeoJSON + weather JSON
├── tests/test_pipeline.py        # retries, dedup, quarantine, reshaping, star schema
├── requirements.txt
└── .env.example
```

## Run it locally (about 2 minutes)
```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python src/ingest.py                # live USGS + Open-Meteo -> landing_zone/
python src/load_normalized.py       # -> data/earthquakes.db (3NF tables)
python src/transform_star.py        # -> star schema in the same DB
python -m pytest -q                 # 9 tests
```
Useful flags: `python src/ingest.py --feed all_hour`, `--max-events 5` for a quick test, `--skip-weather`.
Explore the database with `sqlite3 data/earthquakes.db` or any SQLite viewer.

## Run it on Databricks
1. **Sign up** for [Databricks Free Edition](https://www.databricks.com/learn/free-edition) (or use your course workspace).
2. **Push this repo to GitHub**, then in Databricks go to *Workspace → Create → Git folder* and paste the repo URL.
3. Open `src/databricks/00_setup.py` and click **Run all**. This creates the `quake_bronze`, `quake_silver`
   and `quake_gold` schemas, the landing-zone Volume and the Silver tables. Change the `catalog` widget if
   your catalog isn't called `workspace`.
4. Run `01_bronze_ingest`, then `02_silver_3nf`, then `03_gold_star_schema` once by hand to check everything.
5. **Automate:** go to *Jobs & Pipelines → Create → Job*. Either add the three notebooks as dependent tasks
   in the UI, or edit `git_url` in `src/databricks/job.json` and create the job with
   `databricks jobs create --json @src/databricks/job.json`. The schedule runs it hourly.
6. **Dashboard:** go to *Dashboards → Create dashboard*. Add each query from `sql/dashboard_queries.sql` as a
   dataset, then add the visualization named in its comment (map, bar, scatter, counters…).

## Assignment checklist
| Requirement | Where |
|---|---|
| Python ingestion script | `src/ingest.py` |
| Error handling, retries, backoff, rate limits | `get_json()` / `backoff_delay()` in `src/ingest.py`, tests in `tests/` |
| Raw JSON/GeoJSON in landing zone | `landing_zone/` (samples in `landing_zone/sample/`) |
| requirements.txt + sample ingested JSON | `requirements.txt`, `landing_zone/sample/` |
| ER diagram (3NF) | `docs/er_diagram.md` |
| create_tables.sql | `sql/create_tables.sql` |
| Script to load raw JSON into tables | `src/load_normalized.py` (local), `02_silver_3nf.py` (Databricks) |
| Deduplication strategy | `docs/dedup_strategy.md` |
| Star schema diagram | `docs/star_schema.md` |
| Transformations to star schema | `sql/star_schema.sql`, `src/transform_star.py`, `03_gold_star_schema.py` |
| Databricks: Medallion + Delta + PySpark | `src/databricks/` |
| Data quality checks | DQ rules + `load_reject` quarantine, Delta CHECK constraints, Gold reconciliation asserts |
| Secrets / config handled safely | `.env.example`, `.gitignore`, `dbutils.secrets` example in `01_bronze_ingest.py` |
| Orchestration | `src/databricks/job.json` (hourly, retries) |
| Dashboard | `sql/dashboard_queries.sql` |
| Demo video | outline in `docs/demo_video_script.md` |
