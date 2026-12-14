"""Write synthetic daily order files into data/landing/ (all made up).

Each file mimics a messy daily export: duplicates, late status updates for
earlier orders, and a small share of broken rows.
"""
from __future__ import annotations

import argparse
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

CATS = {"Home": 40, "Electronics": 25, "Apparel": 20, "Grocery": 15}
LANDING = Path(__file__).resolve().parents[1] / "data" / "landing"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--orders-per-day", type=int, default=4000)
    ap.add_argument("--start", default="2026-11-01")
    ap.add_argument("--seed", type=int, default=3)
    ap.add_argument("--out", default=str(LANDING))
    a = ap.parse_args()
    rng = random.Random(a.seed)
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)

    skus = {c: [f"{c[:3].upper()}-{i:04d}" for i in range(1, 121)] for c in CATS}
    price = {s: round(rng.uniform(3, 400), 2) for c in skus for s in skus[c]}
    history: list[dict] = []
    oid = 0
    day0 = datetime.fromisoformat(a.start)

    for d in range(a.days):
        day = day0 + timedelta(days=d)
        rows = []
        for _ in range(a.orders_per_day):
            oid += 1
            cat = rng.choices(list(CATS), weights=CATS.values())[0]
            sku = rng.choice(skus[cat])
            ts = day + timedelta(seconds=rng.randint(0, 86399))
            r = {"order_id": f"O{oid:08d}", "customer_id": f"CU{rng.randint(1, 15000):06d}", "sku": sku,
                 "category": cat, "quantity": rng.choice([1, 1, 1, 2, 2, 3, 4]), "unit_price": price[sku],
                 "status": "PLACED", "order_ts": ts.isoformat(sep=" "), "updated_ts": ts.isoformat(sep=" ")}
            rows.append(r)
            history.append(r)
        # late updates for earlier orders
        earlier = history[: len(history) - len(rows)]
        for old in rng.sample(earlier, k=min(600, len(earlier))):
            upd = dict(old)
            upd["status"] = rng.choices(["SHIPPED", "DELIVERED", "RETURNED", "CANCELLED"], weights=[40, 45, 8, 7])[0]
            upd["updated_ts"] = (day + timedelta(hours=rng.randint(1, 23))).isoformat(sep=" ")
            rows.append(upd)
        rows += rng.sample(rows, k=40)  # exact duplicates (re-sent rows)
        for r in rng.sample(rows, k=25):  # broken rows
            bad = dict(r)
            bad[rng.choice(["quantity", "unit_price", "status", "order_ts"])] = rng.choice(["-1", "", "N/A", "garbage"])
            bad["order_id"] = bad["order_id"] + "B"
            rows.append(bad)
        rng.shuffle(rows)
        with open(out / f"orders_{day:%Y%m%d}.csv", "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)
    print(f"wrote {a.days} files to {out}")


if __name__ == "__main__":
    main()
