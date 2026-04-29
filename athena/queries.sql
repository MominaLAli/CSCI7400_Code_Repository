-- Create database
CREATE DATABASE IF NOT EXISTS energy_db;

-- Create 1-year table
CREATE EXTERNAL TABLE IF NOT EXISTS energy_db.pjm_1year ( ... )
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
LOCATION 's3://energy-load-forecasting-mtsu/raw/pjm_1year/';

-- Latency benchmark query
SELECT
  SUBSTRING(period, 1, 10) AS demand_date,
  AVG(value) AS avg_demand_mwh,
  MAX(value) AS max_demand_mwh,
  MIN(value) AS min_demand_mwh
FROM pjm_4year
GROUP BY SUBSTRING(period, 1, 10)
ORDER BY demand_date;
