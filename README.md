# Real-Time Crime Data Analysis

Course project pipeline using Kafka, Apache NiFi, Spark Structured Streaming, and PostgreSQL.

## Dataset
Chicago Crimes — 2001 to Present (official City of Chicago Data Portal):
https://data.cityofchicago.org/Public-Safety/Crimes-2001-to-Present/ijzp-q8t2

## Pipeline
CSV dataset -> Python Producer -> Kafka (`crime_raw`) -> NiFi ETL -> Kafka (`crime_clean`) -> Spark Structured Streaming -> PostgreSQL

Historical records will be published progressively to Kafka to simulate streaming ingestion. This is a simulation, not a live crime feed.

## Project structure
- `data/raw/`: downloaded source CSV (not committed)
- `producer/`: CSV reader and Kafka producer
- `nifi/`: flow exports and ETL notes
- `spark/`: streaming processing and analytics
- `database/`: SQL scripts and schema
- `tests/`: test evidence/scripts
- `docs/`: architecture and documentation

## Initial scope
Start with a small sample (1,000 records), validate the pipeline, then scale the record count as resources allow.
