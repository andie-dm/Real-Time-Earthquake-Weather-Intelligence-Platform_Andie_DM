# Landing zone

`ingest.py` writes raw API responses here, unchanged:

```
landing_zone/
├── earthquakes/dt=YYYY-MM-DD/earthquakes_<UTC timestamp>.geojson   # USGS FeatureCollection
├── weather/dt=YYYY-MM-DD/weather_<UTC timestamp>.json              # Open-Meteo hourly arrays per event
├── _manifest.jsonl                                                  # one line per ingestion run
└── sample/                                                          # committed examples for grading
```

Only `sample/` is committed to Git (see `.gitignore`). The live files are
regenerated on every run.
