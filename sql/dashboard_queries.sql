-- =====================================================================
-- dashboard_queries.sql  -  datasets for the Databricks AI/BI Dashboard
-- In Databricks: Dashboards -> Create dashboard -> Data -> "Create from SQL",
-- paste one query per dataset, then add the suggested visualization.
-- Replace `workspace` if your catalog has a different name.
-- =====================================================================

-- 1) KPI counters  (Visualization: Counter x4)
SELECT COUNT(*)                         AS total_quakes,
       ROUND(MAX(magnitude), 1)         AS strongest_magnitude,
       SUM(tsunami_flag)                AS tsunami_warnings,
       ROUND(AVG(depth_km), 0)          AS avg_depth_km
FROM workspace.quake_gold.fact_earthquake;

-- 2) Map of earthquakes  (Visualization: Point map, lat/lon, size = magnitude, color = class)
SELECT f.latitude, f.longitude, f.magnitude, c.class_name, l.region,
       f.depth_km, f.temperature_c, f.event_time_utc
FROM workspace.quake_gold.fact_earthquake f
JOIN workspace.quake_gold.dim_magnitude_class c USING (magnitude_class_key)
JOIN workspace.quake_gold.dim_location l USING (location_key);

-- 3) Most active regions  (Visualization: Bar)
SELECT l.region, COUNT(*) AS quakes, ROUND(MAX(f.magnitude), 1) AS max_magnitude
FROM workspace.quake_gold.fact_earthquake f
JOIN workspace.quake_gold.dim_location l USING (location_key)
GROUP BY l.region ORDER BY quakes DESC LIMIT 15;

-- 4) Quakes per hour (UTC) by magnitude class  (Visualization: Stacked bar / line)
SELECT d.full_date, f.event_hour_utc, c.class_name, COUNT(*) AS quakes
FROM workspace.quake_gold.fact_earthquake f
JOIN workspace.quake_gold.dim_date d USING (date_key)
JOIN workspace.quake_gold.dim_magnitude_class c USING (magnitude_class_key)
GROUP BY ALL ORDER BY d.full_date, f.event_hour_utc;

-- 5) Magnitude vs depth  (Visualization: Scatter, color = depth_class)
SELECT magnitude, depth_km, depth_class
FROM workspace.quake_gold.fact_earthquake WHERE magnitude IS NOT NULL;

-- 6) Weather at the epicenter  (Visualization: Pie or bar by category)
SELECT w.category AS weather, COUNT(*) AS quakes,
       ROUND(AVG(f.temperature_c), 1) AS avg_temp_c,
       ROUND(AVG(f.wind_speed_kmh), 1) AS avg_wind_kmh
FROM workspace.quake_gold.fact_earthquake f
JOIN workspace.quake_gold.dim_weather_condition w USING (weather_key)
GROUP BY w.category ORDER BY quakes DESC;

-- 7) Which networks report the most  (Visualization: Table)
SELECT n.network_code, n.network_name, COUNT(*) AS quakes,
       ROUND(AVG(f.magnitude), 2) AS avg_magnitude
FROM workspace.quake_gold.fact_earthquake f
JOIN workspace.quake_gold.dim_network n USING (network_key)
GROUP BY ALL ORDER BY quakes DESC;

-- 8) Pipeline health  (Visualization: Table) - shows the data-quality layer working
SELECT source, COUNT(*) AS files_loaded, SUM(record_count) AS records, MAX(loaded_at_utc) AS last_load
FROM workspace.quake_silver.ingested_file GROUP BY source
UNION ALL
SELECT concat('REJECTED: ', reason), COUNT(*), NULL, MAX(rejected_at_utc)
FROM workspace.quake_silver.load_reject GROUP BY reason;
