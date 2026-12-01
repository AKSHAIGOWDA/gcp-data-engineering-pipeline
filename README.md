# GCP End-to-End Data Engineering Pipeline

[![Python](https://img.shields.io/badge/Python-3.11+-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![Google Cloud](https://img.shields.io/badge/Google_Cloud-4285F4?style=flat-square&logo=googlecloud&logoColor=white)](https://cloud.google.com/)
[![BigQuery](https://img.shields.io/badge/BigQuery-669DF6?style=flat-square&logo=googlebigquery&logoColor=white)](https://cloud.google.com/bigquery)
[![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-017CEE?style=flat-square&logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)

An end-to-end batch ELT data engineering pipeline orchestrated with **Apache Airflow** and **Python**, supporting both **incremental (watermark-based)** and **full-refresh** loads into **BigQuery** (with a local SQLite warehouse backend for zero-cost local execution and automated testing).

---

## Problem Statement

Production analytics platforms require reliable, repeatable pipelines that handle late-arriving records, schema/data quality anomalies, and source-to-target reconciliation without silent data loss. This project implements a modular ELT architecture with explicit quality gates, watermark tracking, structured logging, and automated reconciliation.

---

## Architecture

```text
Synthetic Source (CSV/JSON)
        │
        ▼  [1. Extract & Stage]
Staging Layer (GCS / Local Staging)
        │
        ▼  [2. Load: Incremental Watermark | Full Refresh]
Warehouse Raw/Staging Tables (BigQuery / SQLite)
        │
        ▼  [3. Transform SQL]
Analytics Mart (fact_orders, dim_customers, daily_revenue_summary)
        │
        ├──► [4. Data Quality Gate] (Not-null, Unique PK, Positive Amount, Valid Status)
        └──► [5. Reconciliation Gate] (Source vs. Target Row Count & Revenue Sum)
```

---

## Folder Structure

```text
gcp-data-engineering-pipeline/
├── dags/
│   └── gcp_elt_pipeline_dag.py   # Apache Airflow DAG definition
├── data/
│   └── sample_orders.csv         # Synthetic e-commerce dataset
├── sql/
│   └── transform_orders.sql      # BigQuery/SQL transformation queries
├── src/
│   └── pipeline/
│       ├── __init__.py
│       ├── config.py             # Pipeline & environment configuration
│       ├── ingest.py             # CSV/JSON extraction & watermark filtering
│       ├── warehouse.py          # Warehouse abstraction (SQLite local + BigQuery adapter)
│       ├── quality.py            # Automated data quality checks
│       ├── reconcile.py          # Source-to-target row & metric reconciliation
│       └── runner.py             # CLI & Airflow task entrypoint
├── tests/
│   └── test_pipeline.py          # Unit & end-to-end pipeline tests
├── requirements.txt
└── README.md
```

---

## Installation & Local Execution

```bash
git clone https://github.com/AKSHAIGOWDA/gcp-data-engineering-pipeline.git
cd gcp-data-engineering-pipeline
```

Run an **incremental** pipeline locally (no GCP credentials required):

```bash
python -m src.pipeline.runner --mode incremental --source data/sample_orders.csv --db local_warehouse.db
```

Run a **full refresh**:

```bash
python -m src.pipeline.runner --mode full_refresh --source data/sample_orders.csv --db local_warehouse.db
```

### Run Tests

```bash
python -m unittest discover -s tests -v
```

---

## Sample Output

```json
{
  "run_id": "20261201T131500Z",
  "mode": "incremental",
  "records_extracted": 10,
  "records_loaded": 10,
  "quality_passed": true,
  "reconciliation_passed": true,
  "source_revenue": 1485.5,
  "target_revenue": 1485.5
}
```

---

## Limitations & Future Improvements

- Local execution uses SQLite as a BigQuery-compatible stand-in; set `WAREHOUSE_BACKEND=bigquery` and `GOOGLE_APPLICATION_CREDENTIALS` for live GCP execution.
- Add dbt models and Great Expectations suites for larger multi-domain marts.
