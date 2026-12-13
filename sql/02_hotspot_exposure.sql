-- FireLine step 2: every ~2 km heat site within 10 km of a real substation, per 6-hour window
-- (about one satellite pass), with the wind at that time and whether it pushes the fire toward the asset.
--
-- 1. Window first, straight on the satellite feed: hotspots grouped by 0.02 degree site and 6-hour window.
-- 2. heat_days_7d: on how many of the past 7 days this site was hot.
--    Steel mills, gas plants and landfills are hot every day; a new bushfire is not.
-- 3. Temporal join: the weather that was true in that 0.5 degree cell at the end of the window.
-- 4. Grid join: the site's 0.1 degree cell and its 8 neighbours, then the exact distance (haversine).
-- 5. Downwind: the site-to-asset bearing is within 45 degrees of where the wind blows to.
-- Windowing before the joins matters: every row of a window carries the same time, so the joins
-- cannot release rows out of time order and nothing downstream is dropped as late.
CREATE TABLE `hotspot_exposure` (
  WATERMARK FOR `window_time` AS `window_time`
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted')
AS
WITH site_windows AS (
  SELECT
    `site_cell`,
    MAX(`weather_cell`) AS `weather_cell`,
    MAX(`cell_lat`) AS `cell_lat`,
    MAX(`cell_lon`) AS `cell_lon`,
    AVG(`latitude`) AS `fire_lat`,
    AVG(`longitude`) AS `fire_lon`,
    COUNT(*) AS `hotspot_count`,
    MAX(`frp_mw`) AS `max_frp_mw`,
    SUM(`frp_mw`) AS `total_frp_mw`,
    MIN(`detected_at`) AS `first_seen`,
    MAX(`detected_at`) AS `last_seen`,
    window_start, window_end, window_time
  FROM TABLE(TUMBLE(TABLE `fire_hotspots`, DESCRIPTOR(`detected_at`), INTERVAL '6' HOUR))
  GROUP BY `site_cell`, window_start, window_end, window_time
),
persistence AS (
  SELECT
    s.*,
    COUNT(DISTINCT DATE_FORMAT(s.window_start, 'yyyy-MM-dd')) OVER (
      PARTITION BY s.`site_cell` ORDER BY s.window_time
      RANGE BETWEEN INTERVAL '7' DAY PRECEDING AND CURRENT ROW
    ) AS `heat_days_7d`
  FROM site_windows AS s
),
with_weather AS (
  SELECT
    p.*,
    w.`wind_speed_kmh`, w.`wind_from_deg`, w.`wind_gust_kmh`, w.`temperature_c`, w.`humidity_pct`
  FROM persistence AS p
  LEFT JOIN `fire_weather` FOR SYSTEM_TIME AS OF p.window_time AS w
    ON w.`weather_cell` = p.`weather_cell`
),
near_assets AS (
  SELECT
    a.`asset_id`, a.`name` AS `asset_name`, a.`operator`, a.`voltage_kv`,
    a.`latitude` AS `asset_lat`, a.`longitude` AS `asset_lon`,
    x.`site_cell`, x.`fire_lat`, x.`fire_lon`, x.`hotspot_count`, x.`max_frp_mw`, x.`total_frp_mw`,
    x.`heat_days_7d`, x.`first_seen`, x.`last_seen`,
    x.`wind_speed_kmh`, x.`wind_from_deg`, x.`wind_gust_kmh`, x.`temperature_c`, x.`humidity_pct`,
    CAST(x.window_time AS TIMESTAMP_LTZ(3)) AS `window_time`,
    12742 * ASIN(SQRT(
      POWER(SIN(RADIANS(a.`latitude` - x.`fire_lat`) / 2), 2)
      + COS(RADIANS(x.`fire_lat`)) * COS(RADIANS(a.`latitude`))
        * POWER(SIN(RADIANS(a.`longitude` - x.`fire_lon`) / 2), 2)
    )) AS `distance_km`,
    DEGREES(ATAN2(
      SIN(RADIANS(a.`longitude` - x.`fire_lon`)) * COS(RADIANS(a.`latitude`)),
      COS(RADIANS(x.`fire_lat`)) * SIN(RADIANS(a.`latitude`))
        - SIN(RADIANS(x.`fire_lat`)) * COS(RADIANS(a.`latitude`)) * COS(RADIANS(a.`longitude` - x.`fire_lon`))
    )) AS `raw_bearing`
  FROM with_weather AS x
  CROSS JOIN UNNEST(ARRAY[-1, 0, 1]) AS dlat(`d`)
  CROSS JOIN UNNEST(ARRAY[-1, 0, 1]) AS dlon(`d`)
  JOIN `grid_assets` AS a
    ON a.`cell_lat` = x.`cell_lat` + dlat.`d` AND a.`cell_lon` = x.`cell_lon` + dlon.`d`
),
bearings AS (
  SELECT
    n.*,
    CASE WHEN n.`raw_bearing` < 0 THEN n.`raw_bearing` + 360 ELSE n.`raw_bearing` END AS `bearing_to_asset_deg`,
    CASE WHEN n.`wind_from_deg` >= 180 THEN n.`wind_from_deg` - 180 ELSE n.`wind_from_deg` + 180 END AS `wind_to_deg`
  FROM near_assets AS n
  WHERE n.`distance_km` <= 10
)
SELECT
  `asset_id`, `asset_name`, `operator`, `voltage_kv`, `asset_lat`, `asset_lon`,
  `site_cell`, `fire_lat`, `fire_lon`, `hotspot_count`, `max_frp_mw`, ROUND(`total_frp_mw`, 1) AS `total_frp_mw`,
  `heat_days_7d`,
  ROUND(`distance_km`, 2) AS `distance_km`,
  ROUND(`bearing_to_asset_deg`, 0) AS `bearing_to_asset_deg`,
  `wind_speed_kmh`, `wind_from_deg`, `wind_gust_kmh`, `temperature_c`, `humidity_pct`,
  CASE
    WHEN `wind_from_deg` IS NULL THEN CAST(NULL AS BOOLEAN)
    WHEN ABS(`bearing_to_asset_deg` - `wind_to_deg`) <= 45 OR ABS(`bearing_to_asset_deg` - `wind_to_deg`) >= 315 THEN TRUE
    ELSE FALSE
  END AS `downwind`,
  `first_seen`, `last_seen`, `window_time`
FROM bearings;
