# Retail Lakehouse Pipeline (Bronze → Silver → Gold)

**An incremental medallion pipeline for messy daily e-commerce order files.** It uses the same pattern as Databricks/Delta Lake, built on DuckDB + Parquet so it runs on a laptop in about 2 seconds.

```
landing/*.csv ──► bronze_orders ──► silver_orders ──► gold_daily_sales
 (daily drops)    (raw, append)     (typed, deduped,   gold_product_performance
                                     upserted)         gold_customer_rfm
                        │
                        └──► quarantine_orders (rule, raw row, source file)
```

## What makes it production-shaped

- **Incremental loads.** A watermark table records which files have been processed. A re-run reads nothing new and changes nothing; the idempotency test checks this.
- **MERGE / upsert into silver.** Late status updates (shipped, returned, cancelled) overwrite earlier versions, but only when `updated_ts` is newer.
- **De-duplication.** Re-sent rows are reduced to the latest version with `ROW_NUMBER() OVER (PARTITION BY order_id ...)`.
- **Quarantine, not silent drops.** Rows that fail a rule (bad quantity, bad price, unknown status, unparseable timestamp) go to `quarantine_orders`, with the rule name and raw row, for follow-up.
- **Gold tables for reporting:**
  - daily net revenue and return rate
  - product rank within category
  - customer RFM segments (NTILE)
- **Tests:**
  - silver has unique, valid orders
  - re-runs are idempotent
  - gold revenue reconciles exactly to silver

## Results on 30 days of synthetic data

| Metric | Value |
|---|---|
| Raw rows landed (bronze) | 139,350 |
| Unique valid orders (silver) | 120,000 |
| Broken rows quarantined | 750 of 750 injected |
| Full run / no-op re-run | about 1.9 s / 0.1 s |

## Run it

```bash
pip install duckdb pytest
python src/generate_data.py --days 30
python src/pipeline.py        # run twice: second run processes 0 files
pytest -q
```

## Background

As a Data Engineer on e-commerce data, I built Databricks PySpark and Azure Data Factory pipelines loading Delta Lake and SQL Server tables for reporting, at around **25 million rows a day**. This repo shows the same patterns: incremental loads, upserts, quarantine and reconciliation, on synthetic data.

**Stack:** Python · SQL · DuckDB · Parquet · pytest · (same design maps to PySpark + Delta Lake `MERGE INTO`)
