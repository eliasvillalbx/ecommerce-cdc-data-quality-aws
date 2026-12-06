# E-Commerce Incremental CDC & Automated Data Quality Pipeline

![CI Status](https://github.com/eliasvillalbx/ecommerce-cdc-data-quality-aws/actions/workflows/ci.yml/badge.svg)
![Python](https://img.shields.io/badge/Python-3.11%2B-blue)
![PySpark](https://img.shields.io/badge/PySpark-3.5.3-orange)
![AWS Ready](https://img.shields.io/badge/AWS-S3%20%7C%20Glue%20%7C%20SNS-232F3E)

An incremental **Change Data Capture (CDC)** and **Automated Data Quality** pipeline built with **PySpark**. Designed to ingest daily transactional batches, enforce strict schema and business-rule validation gates before writing to storage, and perform idempotent **Upsert (Merge)** operations on columnar Parquet datasets.

---

## Architecture Overview

```text
Daily JSON Batches (S3 / Local)
       │
       ▼
[1. Schema Enforcement] ──► Strict StructType validation (avoids inferSchema)
       │
       ▼
[2. Data Quality Gate]  ──► Blocks null PKs, negative amounts, invalid statuses
       │                    (Raises ValueError -> triggers AWS SNS alert in prod)
       ▼
[3. CDC Upsert Engine]  ──► Union existing master table + incoming batch
       │                    Deduplicate via Window(order_id).orderBy(updated_at DESC)
       ▼
Master Lakehouse Table (Parquet)
```

---

## Key Engineering Features

* **Idempotent Upserts (Merge) on Parquet:** Handles late-arriving updates (e.g., `PENDING` → `SHIPPED` or `CANCELLED`) without duplicating historical records by partitioning over `order_id` and ordering by `updated_at DESC`.
* **Fail-Fast Data Quality Gate:** Halts pipeline execution immediately if incoming batches violate integrity constraints (`amount <= 0`, null primary keys, or invalid order statuses), preventing downstream data corruption.
* **Strict Schema Enforcement:** Uses explicit `StructType` definitions on ingestion rather than `inferSchema` to prevent silent data-type drift.
* **AWS Glue & S3 Compatible:** Modular path configuration ready to run on AWS Glue 4.0 with Amazon S3 and Amazon SNS failure notifications.
* **Automated CI Testing:** Unit test coverage with `pytest` executed automatically on every push via GitHub Actions.

---

## Project Structure

```text
ecommerce-cdc-data-quality-aws/
├── .github/
│   └── workflows/
│       └── ci.yml                       # GitHub Actions CI pipeline (Java 17 + PySpark + pytest)
├── data/
│   ├── incoming/                        # Simulated daily CDC JSON batches (gitignored)
│   └── lakehouse/                       # Master Parquet table output (gitignored)
├── src/
│   ├── 01_generate_cdc_batches.py       # Generates Day 1 (initial) & Day 2 (CDC updates) batches
│   └── 02_cdc_upsert_pipeline.py        # Data Quality Gate + PySpark Upsert engine
├── tests/
│   └── test_cdc_pipeline.py             # Unit tests for Upsert logic & Data Quality failures
├── .gitignore
├── requirements.txt
└── README.md
```

---

## Quickstart (Local Execution)

### 1. Prerequisites
* **Python 3.10+**
* **Java OpenJDK 17** (required by Apache Spark)

### 2. Clone & Set Up Environment
```bash
git clone https://github.com/eliasvillalbx/ecommerce-cdc-data-quality-aws.git
cd ecommerce-cdc-data-quality-aws

python -m venv venv
source venv/bin/activate        # On Windows PowerShell: .\venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 3. Generate Simulated CDC Batches
Creates Day 1 (initial load of 3 orders) and Day 2 (2 status updates for existing orders + 2 new orders):
```bash
python src/01_generate_cdc_batches.py
```

### 4. Run the Incremental Upsert Pipeline
Processes Day 1 and Day 2 sequentially, showing the updated master table in console:
```bash
python src/02_cdc_upsert_pipeline.py
```

### 5. Run Automated Unit Tests
```bash
pytest -v
```

---

## Production AWS Deployment Notes
To run this pipeline in **AWS Glue 4.0**:
1. Replace local paths (`data/incoming/...` and `data/lakehouse/...`) with Amazon S3 URIs (`s3://<bucket-name>/incoming/...` and `s3://<bucket-name>/lakehouse/orders_master`).
2. Wrap the `SparkSession` with `GlueContext` and `Job` from `awsglue.context` and `awsglue.job`.
3. Configure an **Amazon EventBridge** rule listening to `Glue Job State Change (FAILED)` connected to an **Amazon SNS** topic to receive instant email/Slack alerts whenever the Data Quality Gate aborts a corrupted batch.