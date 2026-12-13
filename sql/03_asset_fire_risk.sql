-- FireLine step 3: one row per substation per 6-hour window, with a transparent rule score
-- the operator can check by hand.
--
-- Score (0 to 10):
--   nearest heat site <= 2 km: +3, <= 5 km: +2, <= 10 km: +1
--   at least one heat site is upwind of the asset (wind pushes fire toward it): +2
--   gusts >= 40 km/h: +1    humidity <= 25 %: +1    temperature >= 32 C: +1
--   3 or more hotspots near the asset in the window: +1
--   every heat site near the asset was hot on 3 or more of the past 7 days (likely industrial heat): -3
CREATE TABLE `asset_fire_risk` (
  WATERMARK FOR `window_time` AS `window_time`
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted')
AS
WITH exposure AS (
  SELECT
    `asset_id`, `asset_name`, `operator`, `voltage_kv`, `asset_lat`, `asset_lon`, `hotspot_count`,
    `distance_km`, `max_frp_mw`, `total_frp_mw`, `downwind`, `heat_days_7d`, `wind_speed_kmh`,
    `wind_gust_kmh`, `wind_from_deg`, `humidity_pct`, `temperature_c`, `first_seen`, `last_seen`,
    `window_time` AS `seen_at`
  FROM `hotspot_exposure`
),
windowed AS (
  SELECT
    `asset_id`,
    MAX(`asset_name`) AS `asset_name`,
    MAX(`operator`) AS `operator`,
    MAX(`voltage_kv`) AS `voltage_kv`,
    MAX(`asset_lat`) AS `asset_lat`,
    MAX(`asset_lon`) AS `asset_lon`,
    COUNT(*) AS `heat_sites`,
    SUM(`hotspot_count`) AS `hotspot_count`,
    MIN(`distance_km`) AS `nearest_km`,
    MAX(`max_frp_mw`) AS `max_frp_mw`,
    ROUND(SUM(`total_frp_mw`), 1) AS `total_frp_mw`,
    SUM(CASE WHEN `downwind` THEN `hotspot_count` ELSE 0 END) AS `downwind_count`,
    MAX(`heat_days_7d`) AS `max_heat_days_7d`,
    MIN(`heat_days_7d`) AS `min_heat_days_7d`,
    MAX(`wind_speed_kmh`) AS `wind_speed_kmh`,
    MAX(`wind_gust_kmh`) AS `wind_gust_kmh`,
    MAX(`wind_from_deg`) AS `wind_from_deg`,
    MIN(`humidity_pct`) AS `humidity_pct`,
    MAX(`temperature_c`) AS `temperature_c`,
    MIN(`first_seen`) AS `first_seen`,
    MAX(`last_seen`) AS `last_seen`,
    window_start, window_end, window_time
  FROM TABLE(TUMBLE(TABLE exposure, DESCRIPTOR(`seen_at`), INTERVAL '6' HOUR))
  GROUP BY `asset_id`, window_start, window_end, window_time
)
SELECT
  `asset_id`, `asset_name`, `operator`, `voltage_kv`, `asset_lat`, `asset_lon`,
  `heat_sites`, `hotspot_count`, `nearest_km`, `max_frp_mw`, `total_frp_mw`, `downwind_count`,
  `max_heat_days_7d`, `min_heat_days_7d`,
  `wind_speed_kmh`, `wind_gust_kmh`, `wind_from_deg`, `humidity_pct`, `temperature_c`,
  CASE WHEN `min_heat_days_7d` >= 3 THEN TRUE ELSE FALSE END AS `likely_industrial`,
  GREATEST(0,
      CASE WHEN `nearest_km` <= 2 THEN 3 WHEN `nearest_km` <= 5 THEN 2 ELSE 1 END
    + CASE WHEN `downwind_count` > 0 THEN 2 ELSE 0 END
    + CASE WHEN `wind_gust_kmh` >= 40 THEN 1 ELSE 0 END
    + CASE WHEN `humidity_pct` <= 25 THEN 1 ELSE 0 END
    + CASE WHEN `temperature_c` >= 32 THEN 1 ELSE 0 END
    + CASE WHEN `hotspot_count` >= 3 THEN 1 ELSE 0 END
    - CASE WHEN `min_heat_days_7d` >= 3 THEN 3 ELSE 0 END
  ) AS `risk_score`,
  `first_seen`, `last_seen`,
  DATE_FORMAT(window_end, 'yyyy-MM-dd HH:mm') AS `window_end`,
  window_time
FROM windowed;
