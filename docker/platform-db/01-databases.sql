-- Runs once, when the platform-db volume is first created.
-- airflow:         Airflow's own metadata.
-- pipeline:        pipeline control tables (batch_log, publish_log).
-- iceberg_catalog: the Iceberg catalog, which records each table's current version.
CREATE DATABASE airflow;
CREATE DATABASE pipeline;
CREATE DATABASE iceberg_catalog;
