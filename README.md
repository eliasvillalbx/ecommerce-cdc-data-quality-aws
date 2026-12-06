# E-Commerce Incremental CDC & Automated Data Quality Pipeline

![CI Status](https://github.com/eliasvillalbx/ecommerce-cdc-data-quality-aws/actions/workflows/ci.yml/badge.svg)
![Python](https://img.shields.io/badge/Python-3.10%20%7C%203.11-blue)
![PySpark](https://img.shields.io/badge/PySpark-3.5.3-orange)
![AWS Ready](https://img.shields.io/badge/AWS-S3%20%7C%20Glue%20%7C%20SNS%20%7C%20Athena-232F3E)

An end-to-end **Change Data Capture (CDC)** and **Automated Data Quality** data engineering pipeline built with **PySpark**. This project demonstrates how production data platforms ingest daily incremental batches, enforce strict schemas, block corrupted records via a fail-fast Data Quality Gate, and perform idempotent **Upsert (Merge)** operations on columnar **Parquet** datasets without duplicating historical records.

---

## Table of Contents
1. [Business Problem & Solution](#business-problem--solution)
2. [Architecture Overview](#architecture-overview)
3. [Data Dictionary & CDC Mechanics](#data-dictionary--cdc-mechanics)
4. [Prerequisites & OS Setup (Windows / Linux / macOS)](#prerequisites--os-setup-windows--linux--macos)
5. [Step-by-Step Execution Guide](#step-by-step-execution-guide)
6. [Running Automated Unit Tests](#running-automated-unit-tests)
7. [AWS Cloud Deployment Architecture](#aws-cloud-deployment-architecture)

---

## Business Problem & Solution

In real-world transactional systems (e-commerce, fintech, logistics), overwriting entire tables every night is slow and expensive. However, standard Apache Parquet files in object storage (Amazon S3) are immutable and do not natively support SQL `UPDATE` statements.

**How this pipeline solves it:**
* **Incremental Upsert (Merge) Engine:** Combines existing master Parquet records with daily incoming CDC batches (`unionByName`) and deduplicates by primary key (`order_id`) using Spark **Window Functions** ordered by `updated_at DESC`.
* **Fail-Fast Data Quality Gate:** Validates every incoming batch before persistence. If null keys, negative amounts, or invalid order statuses are detected, the pipeline aborts immediately (`ValueError`) to prevent poisoning downstream analytics.
* **Strict Schema Enforcement:** Uses explicit `StructType` schemas on read instead of `inferSchema` to guarantee type safety and prevent silent schema drift.

---

## Architecture Overview

```text
Incoming Daily Batches (JSON Lines / S3 Raw Zone)
       │
       ▼
┌──────────────────────────────────────────────────────────┐
│ 1. Strict Schema Ingestion (StructType)                  │
│    - Enforces types & casts ISO timestamps               │
└─────────────────────────┬────────────────────────────────┘
                          │
                          ▼
┌──────────────────────────────────────────────────────────┐
│ 2. Automated Data Quality Gate                           │
│    - Checks: non-null PKs, amount > 0, valid status enum │
│    - On Failure: Raises ValueError -> AWS SNS Alert      │
└─────────────────────────┬────────────────────────────────┘
                          │ (Passed)
                          ▼
┌──────────────────────────────────────────────────────────┐
│ 3. Incremental CDC Upsert Engine (PySpark)               │
│    - Reads existing Master Parquet table (if present)    │
│    - Unions historical + incoming records                │
│    - Window(partitionBy="order_id").orderBy(updated_at)  │
└─────────────────────────┬────────────────────────────────┘
                          │
                          ▼
Master Lakehouse Table (Parquet) ──► AWS Glue Catalog / Athena SQL
```

---

## Data Dictionary & CDC Mechanics

### Target Master Schema (`orders_master`)

| Column Name | Data Type | Nullable | Description & Validation Rule |
| :--- | :--- | :--- | :--- |
| `order_id` | `STRING` | `False` | Unique order identifier (Primary Key, e.g., `ORD-1001`). |
| `customer_id` | `STRING` | `False` | Customer identifier (e.g., `CUST-01`). |
| `amount` | `DOUBLE` | `False` | Order total in USD. Must be strictly greater than `0`. |
| `status` | `STRING` | `False` | Allowed enum: `PENDING`, `PAID`, `SHIPPED`, `DELIVERED`, `CANCELLED`. |
| `updated_at` | `TIMESTAMP` | `False` | Source system event timestamp used to resolve CDC conflicts. |
| `processed_at` | `TIMESTAMP` | `False` | Pipeline ingestion audit timestamp (`current_timestamp()`). |

### How CDC Upsert Works (Day 1 vs. Day 2 Example)
* **Day 1 (`day_1/orders.json`):** Ingests 3 initial orders (`ORD-1001` as `PENDING`, `ORD-1002` as `PENDING`, `ORD-1003` as `PAID`).
* **Day 2 (`day_2/orders.json`):** Receives 2 status updates (`ORD-1001` $\rightarrow$ `SHIPPED`, `ORD-1002` $\rightarrow$ `CANCELLED`) plus 2 brand-new orders (`ORD-1004`, `ORD-1005`).
* **Result:** The master table contains **5 unique orders** (not 7), with `ORD-1001` and `ORD-1002` updated in place to their latest state.

---

## Prerequisites & OS Setup (Windows / Linux / macOS)

### 1. Core Software Requirements
* **Java OpenJDK 17** (Required by Apache Spark 3.5)
* **Python 3.10, 3.11, or 3.12**
* **Git**

### 2. Additional Setup for Windows Users (Hadoop Binaries)
Apache Spark requires `winutils.exe` and `hadoop.dll` to write Parquet files to a local Windows filesystem. Run these commands once in **PowerShell**:

```powershell
# 1. Create Hadoop directory and download binaries
mkdir C:\hadoop\bin -Force
Invoke-WebRequest -Uri "[https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/winutils.exe](https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/winutils.exe)" -OutFile "C:\hadoop\bin\winutils.exe"
Invoke-WebRequest -Uri "[https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/hadoop.dll](https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/hadoop.dll)" -OutFile "C:\hadoop\bin\hadoop.dll"

# 2. Set HADOOP_HOME and update User PATH permanently
[Environment]::SetEnvironmentVariable("HADOOP_HOME", "C:\hadoop", "User")
[Environment]::SetEnvironmentVariable("PATH", [Environment]::GetEnvironmentVariable("PATH", "User") + ";C:\hadoop\bin", "User")
```
*(Restart your terminal after running these commands so Windows loads the updated environment variables).*

---

## Step-by-Step Execution Guide

### Step 1: Clone the Repository & Install Dependencies
```bash
git clone [https://github.com/eliasvillalbx/ecommerce-cdc-data-quality-aws.git](https://github.com/eliasvillalbx/ecommerce-cdc-data-quality-aws.git)
cd ecommerce-cdc-data-quality-aws

# Create and activate virtual environment
python -m venv venv
source venv/bin/activate        # On Windows PowerShell: .\venv\Scripts\Activate.ps1

# Install PySpark and pytest
pip install --upgrade pip
pip install -r requirements.txt
```

### Step 2: Obtain / Generate the Input Datasets
This repository includes a deterministic synthetic CDC data generator so you can run the pipeline immediately without manual downloads or cloud credentials:

```bash
python src/01_generate_cdc_batches.py
```

**What this generates:**
* `data/incoming/day_1/orders.json` — Initial load (3 records).
* `data/incoming/day_2/orders.json` — Incremental CDC updates + new inserts (4 records).

*(Note: To use your own external JSON/CSV dataset, place the files inside `data/incoming/` matching the schema above and update `DAY_1_BATCH` / `DAY_2_BATCH` in `src/02_cdc_upsert_pipeline.py`).*

### Step 3: Run the Incremental CDC & Data Quality Pipeline
```bash
python src/02_cdc_upsert_pipeline.py
```

**Expected Console Output (After Day 2 Merge):**
```text
--- Procesando lote incremental: data/incoming/day_2/orders.json ---
   -> Data Quality Check: PASSED (0 registros corruptos)
   -> Tabla maestra existente encontrada. Ejecutando MERGE (Upsert)...
   -> Estado actual de la tabla maestra:
+--------+-----------+------+---------+-------------------+-----------------------+
|order_id|customer_id|amount|status   |updated_at         |processed_at           |
+--------+-----------+------+---------+-------------------+-----------------------+
|ORD-1001|CUST-01    |120.5 |SHIPPED  |2026-12-02 08:20:00|2026-12-05 19:15:10.123|
|ORD-1002|CUST-02    |85.0  |CANCELLED|2026-12-02 09:45:00|2026-12-05 19:15:10.123|
|ORD-1003|CUST-03    |250.0 |PAID     |2026-12-01 11:30:00|2026-12-05 19:15:06.451|
|ORD-1004|CUST-04    |49.99 |PAID     |2026-12-02 12:00:00|2026-12-05 19:15:10.123|
|ORD-1005|CUST-01    |310.0 |PAID     |2026-12-02 14:10:00|2026-12-05 19:15:10.123|
+--------+-----------+------+---------+-------------------+-----------------------+
```

---

## Running Automated Unit Tests

The test suite in `tests/test_cdc_pipeline.py` validates two core behaviors:
1. **Idempotent Upsert:** Confirms existing orders update their status without creating duplicate primary keys.
2. **Data Quality Gate Enforcement:** Confirms corrupted batches (e.g., `amount <= 0` or invalid status) raise a `ValueError` and abort before writing.

Run the suite locally:
```bash
pytest -v
```

Every push to `main` automatically triggers `.github/workflows/ci.yml` on GitHub Actions (Ubuntu + Java 17 + Python 3.11) to verify all tests pass.

---

## AWS Cloud Deployment Architecture

To deploy this pipeline in a production AWS environment:

1. **Amazon S3 Bucket Layout:**
   * `s3://<bucket-name>/incoming/YYYY-MM-DD/orders.json` (Raw CDC landing zone)
   * `s3://<bucket-name>/lakehouse/orders_master/` (Curated master Parquet table)
2. **AWS Glue 4.0 ETL Job:**
   * Replace local filesystem paths with `s3://` URIs and initialize `GlueContext` + `Job`.
   * Enable **AWS Glue Job Bookmarks** so Glue automatically tracks and processes only newly arrived S3 files on each scheduled run.
   * Recommended worker sizing for small/medium workloads: `Worker type: G.1X`, `Number of workers: 2`.
3. **IAM Least-Privilege Policy (Example for Glue Role):**
   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {
         "Effect": "Allow",
         "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"],
         "Resource": [
           "arn:aws:s3:::<bucket-name>",
           "arn:aws:s3:::<bucket-name>/*"
         ]
       }
     ]
   }
   ```
4. **Automated Failure Alerting (EventBridge + SNS):**
   * Configure an **Amazon EventBridge** rule matching `Glue Job State Change` where `state = ["FAILED"]` targeting an **Amazon SNS** topic to notify on-call engineers immediately if the Data Quality Gate aborts a batch.