"""Bronze -> Silver -> Gold pipeline for e-commerce orders (DuckDB + Parquet).

The same medallion pattern used on Databricks/Delta Lake, kept small enough
to run on a laptop:

  bronze  raw daily order files exactly as received (append only)
  silver  typed, de-duplicated, validated orders; bad rows go to quarantine
  gold    reporting tables: daily sales, product performance, customer RFM

Incremental: each run only reads bronze files not yet processed (tracked in
a small watermark table), then MERGEs (upserts) them into silver.

    python src/generate_data.py --days 30
    python src/pipeline.py
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
LANDING = ROOT / "data" / "landing"
LAKE = ROOT / "data" / "lake"
DB = ROOT / "data" / "lakehouse.duckdb"

SILVER_RULES = {
    "missing_order_id": "order_id IS NULL",
    "bad_quantity": "quantity IS NULL OR quantity <= 0",
    "bad_price": "unit_price IS NULL OR unit_price < 0",
    "unknown_status": "status IS NULL OR status NOT IN ('PLACED','SHIPPED','DELIVERED','RETURNED','CANCELLED')",
    "bad_timestamp": "order_ts IS NULL",
}


def setup(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("""
        CREATE TABLE IF NOT EXISTS etl_watermark (file_name VARCHAR PRIMARY KEY, loaded_at TIMESTAMP, rows BIGINT);
        CREATE TABLE IF NOT EXISTS bronze_orders (
            order_id VARCHAR, customer_id VARCHAR, sku VARCHAR, category VARCHAR, quantity VARCHAR,
            unit_price VARCHAR, status VARCHAR, order_ts VARCHAR, updated_ts VARCHAR,
            _source_file VARCHAR, _ingested_at TIMESTAMP);
        CREATE TABLE IF NOT EXISTS silver_orders (
            order_id VARCHAR PRIMARY KEY, customer_id VARCHAR, sku VARCHAR, category VARCHAR,
            quantity INTEGER, unit_price DECIMAL(10,2), revenue DECIMAL(12,2), status VARCHAR,
            order_ts TIMESTAMP, updated_ts TIMESTAMP);
        CREATE TABLE IF NOT EXISTS quarantine_orders (rule VARCHAR, order_id VARCHAR, raw_row VARCHAR, _source_file VARCHAR);
    """)


def load_bronze(con) -> list[str]:
    done = {r[0] for r in con.execute("SELECT file_name FROM etl_watermark").fetchall()}
    new = sorted(p for p in LANDING.glob("orders_*.csv") if p.name not in done)
    for p in new:
        con.execute(f"""
            INSERT INTO bronze_orders
            SELECT *, '{p.name}', now() FROM read_csv('{p}', all_varchar=true, header=true)""")
        n = con.execute(f"SELECT COUNT(*) FROM bronze_orders WHERE _source_file='{p.name}'").fetchone()[0]
        con.execute("INSERT INTO etl_watermark VALUES (?, now(), ?)", [p.name, n])
    return [p.name for p in new]


def build_silver(con, files: list[str]) -> dict:
    if not files:
        return {"merged": 0, "quarantined": 0}
    flist = ",".join(f"'{f}'" for f in files)
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE staged AS
        SELECT order_id, customer_id, sku, category,
               TRY_CAST(quantity AS INTEGER)        AS quantity,
               TRY_CAST(unit_price AS DECIMAL(10,2)) AS unit_price,
               upper(trim(status))                   AS status,
               TRY_CAST(order_ts AS TIMESTAMP)       AS order_ts,
               TRY_CAST(updated_ts AS TIMESTAMP)     AS updated_ts,
               _source_file,
               to_json(struct_pack(order_id, customer_id, sku, quantity, unit_price, status, order_ts)) AS raw_row
        FROM bronze_orders WHERE _source_file IN ({flist})""")

    quarantined = 0
    for rule, cond in SILVER_RULES.items():
        quarantined += con.execute(f"""
            INSERT INTO quarantine_orders
            SELECT '{rule}', order_id, raw_row, _source_file FROM staged WHERE {cond}""").fetchone()[0]
    bad = " OR ".join(f"({c})" for c in SILVER_RULES.values())
    # keep only the latest version of each order (late updates, re-sent rows)
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE clean AS
        SELECT * EXCLUDE (rn) FROM (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_ts DESC) AS rn
            FROM staged WHERE NOT ({bad}))
        WHERE rn = 1""")
    merged = con.execute("""
        INSERT INTO silver_orders
        SELECT order_id, customer_id, sku, category, quantity, unit_price,
               quantity * unit_price, status, order_ts, updated_ts FROM clean
        ON CONFLICT (order_id) DO UPDATE SET
            status = EXCLUDED.status, quantity = EXCLUDED.quantity, unit_price = EXCLUDED.unit_price,
            revenue = EXCLUDED.revenue, updated_ts = EXCLUDED.updated_ts
        WHERE EXCLUDED.updated_ts > silver_orders.updated_ts""").fetchone()[0]
    return {"merged": merged, "quarantined": quarantined}


def build_gold(con) -> None:
    con.execute("""
        CREATE OR REPLACE TABLE gold_daily_sales AS
        SELECT CAST(order_ts AS DATE) AS order_date,
               COUNT(*) AS orders,
               SUM(CASE WHEN status NOT IN ('CANCELLED','RETURNED') THEN revenue ELSE 0 END) AS net_revenue,
               ROUND(100.0 * AVG(CASE WHEN status = 'RETURNED' THEN 1 ELSE 0 END), 2) AS return_rate_pct
        FROM silver_orders GROUP BY 1 ORDER BY 1;

        CREATE OR REPLACE TABLE gold_product_performance AS
        SELECT category, sku,
               SUM(quantity) AS units,
               SUM(revenue)  AS revenue,
               RANK() OVER (PARTITION BY category ORDER BY SUM(revenue) DESC) AS rank_in_category
        FROM silver_orders WHERE status NOT IN ('CANCELLED','RETURNED')
        GROUP BY 1, 2;

        CREATE OR REPLACE TABLE gold_customer_rfm AS
        WITH base AS (
          SELECT customer_id,
                 date_diff('day', MAX(order_ts), (SELECT MAX(order_ts) FROM silver_orders)) AS recency_days,
                 COUNT(*) AS frequency, SUM(revenue) AS monetary
          FROM silver_orders WHERE status NOT IN ('CANCELLED') GROUP BY 1)
        SELECT *, NTILE(5) OVER (ORDER BY recency_days DESC) AS r,
                  NTILE(5) OVER (ORDER BY frequency)         AS f,
                  NTILE(5) OVER (ORDER BY monetary)          AS m
        FROM base;
    """)
    LAKE.mkdir(parents=True, exist_ok=True)
    for t in ("silver_orders", "gold_daily_sales", "gold_product_performance", "gold_customer_rfm"):
        con.execute(f"COPY {t} TO '{LAKE / (t + '.parquet')}' (FORMAT parquet)")


def run() -> dict:
    t0 = time.perf_counter()
    con = duckdb.connect(str(DB))
    setup(con)
    files = load_bronze(con)
    stats = build_silver(con, files)
    build_gold(con)
    stats.update(
        files=len(files),
        bronze_rows=con.execute("SELECT COUNT(*) FROM bronze_orders").fetchone()[0],
        silver_rows=con.execute("SELECT COUNT(*) FROM silver_orders").fetchone()[0],
        seconds=round(time.perf_counter() - t0, 2),
    )
    con.close()
    return stats


if __name__ == "__main__":
    s = run()
    print(s)
    sys.exit(0)
