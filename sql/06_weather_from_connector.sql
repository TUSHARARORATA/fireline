-- FireLine step 6: live weather from the managed HTTP Source connector.
-- connectors/open-meteo-weather.json polls Open-Meteo every 15 minutes for every 0.5 degree cell
-- that has had fire activity, into `weather_raw` (JSON Schema). This statement keeps `fire_weather`
-- (the versioned table that step 2 joins against) current. The 7-day history came from the feed
-- reader, because the connector only fetches the current reading.
INSERT INTO `fire_weather`
SELECT
  CONCAT(CAST(CAST(FLOOR(`latitude` * 2) AS INT) AS STRING), '_', CAST(CAST(FLOOR(`longitude` * 2) AS INT) AS STRING)) AS `weather_cell`,
  CAST(`current`.`wind_speed_10m` AS DOUBLE) AS `wind_speed_kmh`,
  CAST(`current`.`wind_direction_10m` AS DOUBLE) AS `wind_from_deg`,
  CAST(`current`.`wind_gusts_10m` AS DOUBLE) AS `wind_gust_kmh`,
  CAST(`current`.`temperature_2m` AS DOUBLE) AS `temperature_c`,
  CAST(`current`.`relative_humidity_2m` AS DOUBLE) AS `humidity_pct`,
  CAST(TO_TIMESTAMP(REPLACE(`current`.`time`, 'T', ' '), 'yyyy-MM-dd HH:mm') AS TIMESTAMP_LTZ(3)) AS `observed_at`
FROM `weather_raw`
WHERE `current`.`time` IS NOT NULL;
