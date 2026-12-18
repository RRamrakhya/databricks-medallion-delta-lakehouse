"""Run: python -m medallion.demo"""
from __future__ import annotations

import tempfile
from pathlib import Path

import pandas as pd

from . import generate as g
from . import lakehouse as lh


def main() -> None:
    cust, prod = g.make_customers(), g.make_products()
    batches, injected = g.make_batches(cust, prod)
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / "lake"
        lh.load_reference(root, cust, prod)
        print(f"Reference data: {len(cust)} customers, {len(prod)} products. Three raw batches arrive (text, with defects):\n"
              f"  day 1: {len(batches[0]):,} lines | day 2: {len(batches[1]):,} lines (new orders, status changes, 40 duplicates) | "
              f"day 3: {len(batches[2]):,} lines (day 2 delivered AGAIN)")
        print(f"  injected defects: {injected['day1']['null_customer']} lines of EACH kind per day ({', '.join(injected['day1'])})\n")

        print("== 1. Bronze -> silver, batch by batch")
        print(f"  {'batch':<22}{'bronze rows':>12}{'rejected':>10}{'inserted':>10}{'updated':>9}{'no-op':>8}   silver Delta version")
        for i, label in enumerate(["day 1", "day 2", "day 3 (re-delivery)"]):
            n = lh.ingest_bronze(root, batches[i], i + 1, f"2026-01-0{5 + i} 23:00:00")
            s = lh.bronze_to_silver(root)
            print(f"  {label:<22}{n:>12,}{s['rejected']:>10}{s['inserted']:>10,}{s['updated']:>9}{s['unchanged_or_older']:>8,}   v{lh.version(root, 'silver', 'sales')}")
        silver = lh.read(root, "silver", "sales")
        print(f"  silver: {len(silver):,} current order lines, {silver.order_id.nunique():,} orders, unique (order_id, line_no): {not silver.duplicated(lh.KEY).any()}")

        print("\n== 2. Quarantine: rejected rows keep their raw values and a reason")
        rej = lh.read(root, "silver", "sales_rejects")
        print("  " + rej.reject_reason.value_counts().sort_index().to_string().replace("\n", "\n  "))
        print(f"  total {len(rej)} rejects over 3 batches (the 80 bad lines of the day-2 file are quarantined again when it is re-delivered on day 3)")

        print("\n== 3. Delta history of the silver table (what Databricks shows with DESCRIBE HISTORY)")
        for h in lh.history(root, "silver", "sales")[:4]:
            m = h.get("operationMetrics", {})
            print(f"  v{h['version']}  {h['operation']:<6} inserted={m.get('num_target_rows_inserted', '-')} updated={m.get('num_target_rows_updated', '-')}")

        print("\n== 4. Time travel: silver as it was before day 2's merge vs now")
        v_now = lh.version(root, "silver", "sales")
        v_before = [h["version"] for h in lh.history(root, "silver", "sales") if h["operation"] == "MERGE"]
        old = lh.read(root, "silver", "sales", version=v_before[-1] - 1) if v_before else None
        merged = lh.read(root, "silver", "sales", version=v_before[-1]) if v_before else None
        print(f"  version {v_before[-1] - 1}: {len(old):,} lines    version {v_before[-1]}: {len(merged):,} lines    (current v{v_now})")
        ch = old.merge(merged, on=lh.KEY, suffixes=("_old", "_new"))
        ch = ch[ch.status_old != ch.status_new]
        print(f"  lines whose status changed in the day-2 merge: {len(ch)};   transitions: " +
              ", ".join(f"{a}->{b}: {n}" for (a, b), n in ch.groupby(["status_old", "status_new"]).size().head(5).items()))

        print("\n== 5. Gold star schema")
        gstats = lh.build_gold(root)
        print(f"  fact_sales={gstats['fact_rows']:,} rows   agg_daily_revenue={gstats['agg_rows']:,} rows   revenue (non-cancelled)={gstats['revenue']:,.2f}")
        again = lh.build_gold(root)
        print(f"  rebuilding gold gives identical totals: {again == gstats}")
        raw = pd.concat([b.assign(_batch_id=i + 1) for i, b in enumerate(batches)], ignore_index=True)
        good, _ = lh.validate(raw)
        exp = good.sort_values(["updated_at", "_batch_id"]).drop_duplicates(lh.KEY, keep="last")
        exp_rev = float((exp[exp.status != "cancelled"].quantity * exp[exp.status != "cancelled"].unit_price).sum())
        print(f"  independent pandas calculation straight from the raw files: {exp_rev:,.2f}   match: {abs(exp_rev - gstats['revenue']) < 0.5}")

        print("\n== 6. The report query behind the Power BI / SSRS pages (revenue by region and category, from gold)")
        agg = lh.read(root, "gold", "agg_daily_revenue")
        top = agg.groupby(["region", "category"], as_index=False).agg(orders=("orders", "sum"), revenue=("revenue", "sum")).sort_values("revenue", ascending=False).head(5)
        print("  " + top.to_string(index=False, float_format=lambda v: f"{v:,.2f}").replace("\n", "\n  "))


if __name__ == "__main__":
    main()
