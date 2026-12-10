# Real-Time-Earthquake-Weather-Intelligence-Platform_Andie_DM
End-to-end data platform using real-world data from a public API. Earthquake &amp; Weather Alerts (geospatial) on Databricks (Delta Lake, PySpark, medallion architecture).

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
