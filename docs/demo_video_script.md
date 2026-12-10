# 5-Minute Demo Video: Outline

Record your screen (on a Mac, QuickTime → File → New Screen Recording, or
press Cmd+Shift+5). Talk through it in your own words. The bullet points are
cues, not a script to read.

| Time | Show | Say (key points) |
|---|---|---|
| 0:00–0:30 | `docs/architecture.md` diagram | Track A: live earthquakes from USGS, enriched with weather from Open-Meteo. Medallion architecture on Databricks. |
| 0:30–1:30 | Terminal: `python src/ingest.py --max-events 10`, then open the new file in `landing_zone/` | It hits the live API right now. Point out the retry/backoff function, batching of weather calls, and the raw file saved unchanged into a date partition. |
| 1:30–2:15 | `docs/er_diagram.md` + `sql/create_tables.sql`, then run `python src/load_normalized.py` **twice** | The 3NF design (lookup tables, no transitive dependencies). Second run: `skipped_files`, which shows idempotency. Explain "newest `updated` wins". |
| 2:15–3:30 | Databricks: the Job's run graph (bronze → silver → gold, green), then Catalog Explorer showing the three schemas | Auto Loader picks up only new files. Silver `MERGE` output (rows inserted/updated). `load_reject` quarantine. Gold reconciliation checks printing PASS. |
| 3:30–4:30 | The AI/BI dashboard | Map of quakes, most active regions, magnitude vs depth, weather at the epicenter. Name one or two real insights from *your* data that day. |
| 4:30–5:00 | `docs/star_schema.md` | Fact grain is one row per quake. Weather is folded in as measures. Close with what you'd add next (alerting on M6+, SCD2 history). |

**Tip:** run the Databricks job once *before* recording so the dashboard has
data, then trigger a fresh run during the video to show it working live.
