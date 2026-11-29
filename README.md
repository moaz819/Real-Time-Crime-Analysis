# Real-Time Crime Data Analysis

A Big Data course project that implements a real-time crime data processing pipeline using Apache Kafka, Apache NiFi, Apache Spark Structured Streaming, and PostgreSQL.

## Dataset

**Dataset:** Chicago Crimes – 2001 to Present  
**Source:** City of Chicago Data Portal

https://data.cityofchicago.org/Public-Safety/Crimes-2001-to-Present/ijzp-q8t2

The project uses a historical extract containing crime records from 2020 to simulate real-time data ingestion.

### Dataset Statistics

- Original records processed: 213,099
- Crime categories: 33
- Distinct IDs: 213,099

A separate synthetic record was used to validate real-time processing.

## System Architecture

```text
CSV Dataset
    |
Python Kafka Producer
    |
Kafka Topic: crime_raw
    |
Apache NiFi (ETL Processing)
    |
Kafka Topic: crime_clean
    |
Apache Spark Structured Streaming
    |
PostgreSQL Database
    |
SQL Analytics
```

## Technologies

- Python 3.10
- Apache Kafka 4.3.2
- Apache NiFi 2.13.0
- Apache Spark 4.0.1
- PostgreSQL
- SQL

## Data Processing Pipeline

1. Read historical crime records from the CSV dataset.
2. Publish raw records to Kafka using a Python Producer.
3. Consume raw records using Apache NiFi.
4. Transform JSON records using JoltTransformJSON.
5. Publish transformed records to the `crime_clean` Kafka topic.
6. Consume and process records using Spark Structured Streaming.
7. Store processed crime records in PostgreSQL.
8. Perform streaming aggregations and SQL analytics.

## Database

The project uses PostgreSQL with two main tables:

- `crimes`: Stores processed crime records.
- `crime_streaming_analytics`: Stores aggregated streaming results.

## Analytics

The project includes:

- Crime distribution by type.
- Crime distribution by district.
- Arrest statistics.
- Domestic crime statistics.
- Crime distribution by hour.
- Crime distribution by weekday.
- Monthly crime trends.
- Real-time crime aggregations.

## Project Structure

```text
crime-project/
│
├── data/
│   └── raw/
│       └── Crimes_-_2020_20261128.csv
│
├── producer/
│   └── producer.py
│
├── nifi/
│   └── NiFi_Flow.json
│
├── spark/
│   ├── streaming.py
│   └── analytics_streaming.py
│
├── sql/
│   ├── create_tables.sql
│   ├── create_views.sql
│   └── analysis_queries.sql
│
├── screenshots/
│   ├── kafka/
│   ├── nifi/
│   ├── spark/
│   └── postgreSQL/
│
├── tests/
├── docs/
├── requirements.txt
├── test_kafka.py
├── .gitignore
└── README.md
```

## Installation and Requirements

Install the Python dependencies:

```bash
py -3.10 -m pip install -r requirements.txt
```

The project also requires Apache Kafka, Apache NiFi, Apache Spark, Java, and PostgreSQL to be installed and configured separately.

## Execution

1. Start the PostgreSQL database.
2. Start the Kafka broker.
3. Start the NiFi service and activate the configured ETL flow.
4. Run the Python Producer:

```bash
py -3.10 producer/producer.py
```

5. Run the main Spark streaming application:

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,org.postgresql:postgresql:42.7.8 spark/streaming.py
```

6. Run the streaming analytics application in a separate terminal:

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,org.postgresql:postgresql:42.7.8 spark/analytics_streaming.py
```

Set the `PG_PASSWORD` environment variable before running the Spark applications.

The Kafka topics used by the pipeline are:

- `crime_raw`
- `crime_clean`

## Important Notes

- The project simulates real-time streaming by progressively publishing historical records through Kafka.
- It is not connected to a live crime reporting system.
- Spark checkpoint directories are runtime state and are excluded from version control.
- The original CSV dataset is excluded from Git through `.gitignore`.