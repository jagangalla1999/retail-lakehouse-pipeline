import subprocess
import sys
from pathlib import Path

import duckdb
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
import pipeline  # noqa: E402


@pytest.fixture(autouse=True)
def fresh(tmp_path, monkeypatch):
    monkeypatch.setattr(pipeline, "LANDING", tmp_path / "landing")
    monkeypatch.setattr(pipeline, "LAKE", tmp_path / "lake")
    monkeypatch.setattr(pipeline, "DB", tmp_path / "t.duckdb")
    subprocess.run([sys.executable, str(ROOT / "src" / "generate_data.py"), "--days", "3",
                    "--orders-per-day", "500", "--out", str(tmp_path / "landing")], check=True)
    yield tmp_path


def test_silver_has_unique_valid_orders(fresh):
    pipeline.run()
    con = duckdb.connect(str(pipeline.DB))
    dupes = con.execute("SELECT COUNT(*) - COUNT(DISTINCT order_id) FROM silver_orders").fetchone()[0]
    bad = con.execute("SELECT COUNT(*) FROM silver_orders WHERE quantity <= 0 OR unit_price < 0").fetchone()[0]
    q = con.execute("SELECT COUNT(*) FROM quarantine_orders").fetchone()[0]
    assert dupes == 0 and bad == 0 and q > 0


def test_rerun_is_idempotent(fresh):
    first = pipeline.run()
    second = pipeline.run()
    assert second["files"] == 0
    assert second["silver_rows"] == first["silver_rows"]


def test_gold_revenue_matches_silver(fresh):
    pipeline.run()
    con = duckdb.connect(str(pipeline.DB))
    g = con.execute("SELECT SUM(net_revenue) FROM gold_daily_sales").fetchone()[0]
    s = con.execute(
        "SELECT SUM(revenue) FROM silver_orders WHERE status NOT IN ('CANCELLED','RETURNED')").fetchone()[0]
    assert g == s
