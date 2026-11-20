# fleet-health-pipeline

fleet health is a simple ETL pipeline is a simple cleaning IoT sensor telemetry, cleans it, and does root-cause analysis on why devices fail.
The system uses Docker for containerisation, PySpark to handle the dataset loading, PostgresSQL to handle data storage and dbt to handle data transforms.

The goal of this repo is to process the ~2.3 million sensor readings from 54 Mica2Dot sensors
(Timestamp, epoch, mote ID, temperature (°C), humidity (0–100%), light (Lux), and voltage (2–3V), plus sensor coordinates and network connectivity/topology data)
and identify any anomalies, sensor drift, missing-value, and then perform time-series forecasting.