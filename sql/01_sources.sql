-- FireLine step 1: the four real feeds, as Flink tables (each one is a Kafka topic with an Avro schema).
-- feeds/fireline_feeds.py writes into them. One bucket each, so one quiet partition never holds back time.

-- NASA FIRMS VIIRS satellite hotspots (NOAA-20 and NOAA-21), New South Wales + Victoria + ACT.
CREATE TABLE IF NOT EXISTS `fire_hotspots` (
  `hotspot_id`   STRING NOT NULL,
  `latitude`     DOUBLE NOT NULL,
  `longitude`    DOUBLE NOT NULL,
  `frp_mw`       DOUBLE,
  `confidence`   STRING,
  `satellite`    STRING,
  `daynight`     STRING,
  `cell_lat`     INT NOT NULL,      -- FLOOR(latitude * 10): the 0.1 degree grid cell used to find nearby assets
  `cell_lon`     INT NOT NULL,
  `site_cell`    STRING NOT NULL,   -- 0.02 degree (about 2 km) cell, to spot heat that comes back day after day
  `weather_cell` STRING NOT NULL,   -- 0.5 degree cell, the key of fire_weather
  `detected_at`  TIMESTAMP_LTZ(3) NOT NULL,
  WATERMARK FOR `detected_at` AS `detected_at` - INTERVAL '10' MINUTE
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted');

-- Real substations and terminal stations from OpenStreetMap (power=substation), with their operator.
-- cell_lat / cell_lon are a 0.1 degree grid (about 11 km), so Flink can join a hotspot to nearby assets.
CREATE TABLE IF NOT EXISTS `grid_assets` (
  `asset_id`    STRING NOT NULL,
  `name`        STRING,
  `operator`    STRING,
  `voltage_kv`  DOUBLE,
  `latitude`    DOUBLE NOT NULL,
  `longitude`   DOUBLE NOT NULL,
  `cell_lat`    INT NOT NULL,
  `cell_lon`    INT NOT NULL
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted');

-- Hourly wind, temperature and humidity from Open-Meteo for each 0.5 degree cell that has fire activity.
-- A versioned table: Flink looks up the weather that was true at the moment of each hotspot.
CREATE TABLE IF NOT EXISTS `fire_weather` (
  `weather_cell`        STRING NOT NULL,
  `wind_speed_kmh`      DOUBLE,
  `wind_from_deg`       DOUBLE,
  `wind_gust_kmh`       DOUBLE,
  `temperature_c`       DOUBLE,
  `humidity_pct`        DOUBLE,
  `observed_at`         TIMESTAMP_LTZ(3) NOT NULL,
  PRIMARY KEY (`weather_cell`) NOT ENFORCED,
  WATERMARK FOR `observed_at` AS `observed_at`
) DISTRIBUTED BY (`weather_cell`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'kafka.consumer.isolation-level' = 'read-uncommitted');

-- Official fire incidents from NSW Rural Fire Service and VIC Emergency (the ground truth the agent checks).
CREATE TABLE IF NOT EXISTS `agency_incidents` (
  `incident_id`  STRING NOT NULL,
  `agency`       STRING NOT NULL,
  `title`        STRING,
  `fire_type`    STRING,
  `alert_level`  STRING,
  `status`       STRING,
  `size_ha`      DOUBLE,
  `latitude`     DOUBLE NOT NULL,
  `longitude`    DOUBLE NOT NULL,
  `reported_at`  TIMESTAMP_LTZ(3),
  `updated_at`   TIMESTAMP_LTZ(3) NOT NULL
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted');

-- What the grid operator decided about each recommendation (written by the dashboard).
CREATE TABLE IF NOT EXISTS `operator_decisions` (
  `asset_id`    STRING NOT NULL,
  `window_end`  STRING NOT NULL,
  `decision`    STRING NOT NULL,
  `reason`      STRING,
  `operator`    STRING,
  `decided_at`  STRING NOT NULL
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted');
