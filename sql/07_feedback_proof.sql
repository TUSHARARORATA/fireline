-- FireLine step 7: prove the feedback loop. After the control room dismissed the 8 Dec 18:00 windows of six
-- substations beside the Port Kembla steelworks (operator_decisions), run the same agent again on their 10 Dec 18:00 window.
-- The heat memory had not yet learned the steelworks on 10 Dec; the operator's decision is what the agent can use instead.
CREATE TABLE `fire_actions_after_feedback` DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted')
AS
SELECT
  r.`asset_id`, r.`asset_name`, r.`window_end`, r.`risk_score`, r.`hotspot_count`, r.`nearest_km`, r.`likely_industrial`,
  TRIM(REGEXP_EXTRACT(CAST(a.response AS STRING), 'ACTION:\s*([^\n]+)', 1)) AS `action`,
  TRIM(REGEXP_EXTRACT(CAST(a.response AS STRING), 'EVIDENCE:\s*([^\n]+)', 1)) AS `evidence`,
  CAST(a.response AS STRING) AS `raw_response`
FROM `asset_fire_risk` AS r,
LATERAL TABLE(AI_RUN_AGENT(
  'fireline_agent',
  CONCAT(
    'substation=', COALESCE(r.`asset_name`, 'unnamed substation'), ' (', r.`asset_id`, ')',
    '; operator=', COALESCE(r.`operator`, 'unknown'),
    '; voltage_kv=', COALESCE(CAST(r.`voltage_kv` AS STRING), 'unknown'),
    '; window_end_utc=', r.`window_end`,
    '; hotspots_within_10km=', CAST(r.`hotspot_count` AS STRING),
    '; nearest_hotspot_km=', CAST(r.`nearest_km` AS STRING),
    '; hotspots_upwind_of_asset=', CAST(r.`downwind_count` AS STRING),
    '; max_fire_radiative_power_mw=', COALESCE(CAST(r.`max_frp_mw` AS STRING), 'unknown'),
    '; wind_kmh=', COALESCE(CAST(r.`wind_speed_kmh` AS STRING), 'unknown'),
    '; gust_kmh=', COALESCE(CAST(r.`wind_gust_kmh` AS STRING), 'unknown'),
    '; wind_from_deg=', COALESCE(CAST(r.`wind_from_deg` AS STRING), 'unknown'),
    '; humidity_pct=', COALESCE(CAST(r.`humidity_pct` AS STRING), 'unknown'),
    '; temperature_c=', COALESCE(CAST(r.`temperature_c` AS STRING), 'unknown'),
    '; likely_industrial=', CAST(r.`likely_industrial` AS STRING),
    '; gate_close_and_upwind=', CASE WHEN r.`nearest_km` <= 3 AND r.`downwind_count` > 0 THEN 'TRUE' ELSE 'FALSE' END,
    '; gate_dangerous_weather=', CASE WHEN r.`wind_gust_kmh` >= 40 OR r.`humidity_pct` <= 25 THEN 'TRUE' ELSE 'FALSE' END,
    '; rule_score=', CAST(r.`risk_score` AS STRING),
    '; incidents_query=SELECT * FROM `agency_incidents` WHERE latitude >= ', CAST(r.`asset_lat` - 0.14 AS STRING),
    ' AND latitude <= ', CAST(r.`asset_lat` + 0.14 AS STRING),
    ' AND longitude >= ', CAST(r.`asset_lon` - 0.17 AS STRING),
    ' AND longitude <= ', CAST(r.`asset_lon` + 0.17 AS STRING), ' LIMIT 10',
    '; decisions_query=SELECT * FROM `operator_decisions` WHERE asset_id = ''', r.`asset_id`, ''' LIMIT 10'
  ),
  CONCAT(r.`asset_id`, '|', r.`window_end`, '|after-feedback')
)) AS a(agent_status, response)
WHERE r.`window_end` = '2026-12-10 18:00'
  AND r.`asset_id` IN ('osm-way-263921943', 'osm-way-255998114', 'osm-way-261770824',
                       'osm-way-255775138', 'osm-way-261770853', 'osm-way-263921937');
