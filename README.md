# Batch + Real-Time Data Lakehouse with Delta Architecture

End to end **lakehouse** project combining batch and streaming ETL into **Delta Lake**,
orchestrated by Airflow and designed to run on **Databricks** with **AWS S3** as storage.

## Tech Stack

- Databricks (jobs and notebooks, PySpark)
- PySpark with Delta Lake
- AWS S3 (or MinIO for local dev)
- Apache Airflow (orchestration)
- SQL (analytics queries on gold layer)
- Docker & Docker Compose (local Airflow + MinIO)

## High-Level Architecture

```text
                 +-----------------------------+
                 |      Batch Source (CSV)     |
                 +-----------------------------+
                               |
                               v
                        S3 landing / raw
                               |
                     (Databricks batch job)
                               v
                    Bronze Delta Table (raw)
                               |
                        (transform job)
                               v
                    Silver Delta Table (clean)
                               |
                        (aggregation job)
                               v
                    Gold Delta Tables (marts)
                               |
                               v
                    BI / SQL analytics layer


Real-time:
  Event stream (JSON files landing in S3 or Auto Loader)
           |
           v
  Databricks Structured Streaming
  -> Append into Bronze Delta (streaming)
  -> Upsert into Silver Delta
```

## Repository Structure

```text
.
├── airflow/
│   ├── dags/
│   │   └── lakehouse_batch_realtime_dag.py   # Airflow DAG to trigger Databricks jobs
│   └── requirements.txt                      # Airflow extras (Databricks provider)
├── databricks_jobs/
│   ├── bronze_stream_ingest.py               # Streaming ingest into bronze Delta
│   ├── silver_transform.py                   # Batch transform bronze -> silver
│   └── gold_agg_mart.py                      # Aggregate silver -> gold
├── sql/
│   ├── sample_queries.sql                    # Example analytics on gold tables
├── data/
│   ├── sample_orders_batch.csv               # Sample batch data
│   └── sample_orders_stream.json             # Sample streaming events
├── docker-compose.yml                        # Airflow + MinIO for local simulation
├── LICENSE
└── README.md
```

## How This Would Run On Databricks

1. Store data in **AWS S3** (paths like `s3://your-bucket/lakehouse/bronze/...`).
2. Create Databricks jobs for each script in `databricks_jobs/`:
   - `bronze_stream_ingest.py` (streaming job)
   - `silver_transform.py`
   - `gold_agg_mart.py`
3. Configure cluster with Delta Lake enabled (standard Databricks runtime).
4. Use Airflow (either MWAA or self-hosted) and the Databricks provider to
   trigger these jobs on schedule or on demand.

## Local Simulation

This repo also includes `docker-compose.yml` to spin up:

- Airflow (webserver + scheduler)
- MinIO (S3 compatible object store)

You cannot run Databricks locally, but you can:

- Use the PySpark scripts as reference Databricks notebooks.
- Replace S3 paths with `s3a://` MinIO endpoints when experimenting with open-source Spark.

## How To Talk About This Project

Example for resume or LinkedIn:

> Designed and implemented a batch plus real-time data lakehouse on Databricks,
> using Delta Lake on AWS S3 with bronze, silver and gold layers, orchestrated via
> Airflow. Implemented both structured streaming and batch ETL in PySpark, and
> exposed curated gold tables for analytics with SQL.

Update this README with your name and GitHub profile to personalize it.
