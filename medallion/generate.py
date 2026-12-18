"""Synthetic reference data and three raw daily batches of order lines (everything as text, exactly as a source extract would be)."""
from __future__ import annotations

import datetime as dt

import numpy as np
import pandas as pd

REGIONS = ["North America", "Europe", "Asia Pacific", "Latin America"]
CATEGORIES = ["electronics", "home", "toys", "garden", "books"]
RAW_COLUMNS = ["order_id", "line_no", "customer_id", "product_id", "quantity", "unit_price", "status", "order_ts", "updated_at"]
DIRTY_KINDS = ["null_customer", "negative_quantity", "bad_timestamp", "invalid_status"]


def make_customers(n: int = 800, seed: int = 1) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    return pd.DataFrame({"customer_id": np.arange(1, n + 1), "customer_name": [f"Customer {i:04d}" for i in range(1, n + 1)],
                         "region": rng.choice(REGIONS, n, p=[.4, .3, .2, .1]), "segment": rng.choice(["consumer", "business"], n, p=[.8, .2])})


def make_products(n: int = 60, seed: int = 2) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    return pd.DataFrame({"product_id": np.arange(1, n + 1), "product_name": [f"Product {i:03d}" for i in range(1, n + 1)],
                         "category": rng.choice(CATEGORIES, n), "list_price": np.round(rng.uniform(5, 400, n), 2)})


def _lines(rng, order_ids, customers, products, day: dt.date, updated: dt.datetime) -> pd.DataFrame:
    rows = []
    for oid in order_ids:
        cid = int(rng.integers(1, len(customers) + 1))
        for ln in range(1, int(rng.integers(1, 4)) + 1):
            p = products.iloc[int(rng.integers(0, len(products)))]
            rows.append((oid, ln, cid, int(p.product_id), int(rng.integers(1, 5)), round(float(p.list_price) * float(rng.choice([1, 1, 0.9])), 2),
                         str(rng.choice(["created", "paid", "shipped", "delivered"], p=[.1, .3, .4, .2])),
                         f"{day.isoformat()} {int(rng.integers(8, 20)):02d}:{int(rng.integers(0, 60)):02d}:00", updated.strftime("%Y-%m-%d %H:%M:%S")))
    return pd.DataFrame(rows, columns=RAW_COLUMNS)


def _to_text(df: pd.DataFrame) -> pd.DataFrame:
    return df.astype(object).where(df.notna(), None).map(lambda v: None if v is None else str(v))


def _dirty(df: pd.DataFrame, rng, per_kind: int) -> tuple[pd.DataFrame, dict[str, int]]:
    """Corrupt ``per_kind`` distinct rows for each defect kind. Returns the frame and exact injected counts."""
    df = df.copy()
    idx = rng.choice(len(df), per_kind * len(DIRTY_KINDS), replace=False)
    for k, kind in enumerate(DIRTY_KINDS):
        rows = idx[k * per_kind:(k + 1) * per_kind]
        if kind == "null_customer":
            df.iloc[rows, df.columns.get_loc("customer_id")] = None
        elif kind == "negative_quantity":
            df.iloc[rows, df.columns.get_loc("quantity")] = "-1"
        elif kind == "bad_timestamp":
            df.iloc[rows, df.columns.get_loc("order_ts")] = "31/02/2026 25:61"
        else:
            df.iloc[rows, df.columns.get_loc("status")] = "teleported"
    return df, {k: per_kind for k in DIRTY_KINDS}


def make_batches(customers: pd.DataFrame, products: pd.DataFrame, seed: int = 7):
    """Returns (batches, injected) where batches = [day1, day2, day2_redelivered] as raw text frames.

    day1: 2,000 new orders (+ 20 dirty lines of each kind)
    day2: 800 new orders, 300 status changes on day-1 orders, 40 exact duplicate lines, 20 dirty lines of each kind
    day3: the day-2 file delivered AGAIN (a classic at-least-once re-delivery); must change nothing
    """
    rng = np.random.default_rng(seed)
    d1 = _lines(rng, range(1, 2001), customers, products, dt.date(2026, 1, 5), dt.datetime(2026, 1, 5, 23, 0))
    d1 = d1.assign(order_ts=[f"{(dt.date(2026, 1, 1) + dt.timedelta(days=int(x))).isoformat()} {t[11:]}" for x, t in zip(rng.integers(0, 5, len(d1)), d1.order_ts)])
    d1d, inj1 = _dirty(_to_text(d1), rng, 20)

    new = _lines(rng, range(2001, 2801), customers, products, dt.date(2026, 1, 6), dt.datetime(2026, 1, 6, 23, 0))
    changed_ids = rng.choice(np.arange(1, 2001), 300, replace=False)
    upd = d1[d1.order_id.isin(changed_ids)].copy()
    upd["status"] = rng.choice(["shipped", "delivered", "cancelled"], len(upd), p=[.3, .4, .3])
    upd["updated_at"] = "2026-01-06 23:30:00"
    dup = pd.concat([new, upd]).sample(40, random_state=3)
    d2 = pd.concat([new, upd, dup], ignore_index=True)
    d2d, inj2 = _dirty(_to_text(d2), rng, 20)
    # dirty rows must not hide a *good* version of a key we rely on in ground truth: ground truth is computed by pandas from the raw frames.
    return [_to_text(d1d), _to_text(d2d), _to_text(d2d)], {"day1": inj1, "day2": inj2}
