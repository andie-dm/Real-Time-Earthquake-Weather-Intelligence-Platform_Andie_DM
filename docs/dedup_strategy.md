# Deduplication Strategy

## The problem
The USGS summary feeds use **rolling windows**: "past hour", "past day" and "past week".
If the pipeline runs every hour against the past-day feed, the same earthquake
shows up in about 24 consecutive files. USGS also **revises** events after they
first appear. A seismologist reviews the event (status goes from `automatic` to
`reviewed`), and the magnitude or location can change. Some events are later
`deleted`. Every revision bumps the `updated` timestamp, but the `id` never
changes.

## Keys we rely on
| Entity | Natural key | Version column |
|---|---|---|
| Earthquake | `id` (e.g. `us6000uhdn`) | `properties.updated` (epoch ms) |
| Weather observation | `event_id` (one per quake) | `fetched_at` of the ingestion run |
| Raw file | file path + SHA-256 of contents | n/a |

## Three layers of protection

1. **File level (idempotent loads).** Every loaded file is recorded in
   `ingested_file` with its SHA-256. Running the loader twice loads nothing
   the second time. If a file with the same name comes back with different
   bytes, it is reloaded.

2. **Within a batch.** When several new files contain the same event, we keep
   only the copy with the greatest `updated`. Locally this is a dictionary
   keyed by `id`. In Spark it is
   `row_number() OVER (PARTITION BY id ORDER BY updated DESC) = 1`.

3. **Against the table (upsert / MERGE).**
   ```sql
   -- SQLite (local)
   INSERT ... ON CONFLICT(event_id) DO UPDATE SET ...
   WHERE excluded.updated_time_utc > earthquake_event.updated_time_utc;

   -- Delta Lake (Databricks)
   MERGE INTO silver.earthquake_event t USING updates s ON t.event_id = s.event_id
   WHEN MATCHED AND s.updated_time_utc > t.updated_time_utc THEN UPDATE SET *
   WHEN NOT MATCHED THEN INSERT *;
   ```
   * A **new** event is inserted.
   * A **revised** event (newer `updated`) overwrites the old row, so we
     always hold the latest magnitude and review status.
   * A **stale or duplicate** copy (same or older `updated`) is ignored. A
     late-arriving old file can never roll data backwards.

## Updated and deleted events
* `first_seen_utc` is set once and never overwritten. `last_loaded_utc` and
  `source_file_id` show which file supplied the current version.
* Events whose `review_status` becomes `deleted` are kept in Silver, which
  preserves history. They are filtered out of the Gold star schema
  (`WHERE review_status <> 'deleted'`) so dashboards never count them.
* Bronze is append-only and keeps every raw version. If we ever need full
  history (SCD Type 2), it can be rebuilt from Bronze.

## Weather
One observation per event (`UNIQUE(event_id)`). If an event's weather is
fetched again in a later run, the newer fetch wins. Open-Meteo replaces
forecast values with observed and reanalysis values over time, so the later
fetch is the more accurate one.

## Evidence it works
`tests/test_load.py` loads the same file twice, loads a revised version of an
event, and loads an older version after a newer one. It then asserts the
table ends up with exactly one row per event, holding the latest values.
