import pandas as pd
import pytest

from medallion import generate as g
from medallion import lakehouse as lh


@pytest.fixture(scope="module")
def data():
    cust, prod = g.make_customers(200), g.make_products(30)
    batches, injected = g.make_batches(cust, prod)
    return cust, prod, batches, injected


def run(tmp_path, data, upto=3):
    cust, prod, batches, _ = data
    lh.load_reference(tmp_path, cust, prod)
    out = []
    for i in range(upto):
        lh.ingest_bronze(tmp_path, batches[i], i + 1, "2026-01-01 00:00:00")
        out.append(lh.bronze_to_silver(tmp_path))
    return out


def expected_silver(batches, upto):
    """Independent pandas implementation of the same business rules, used as ground truth."""
    raw = pd.concat([b.assign(_batch_id=i + 1) for i, b in enumerate(batches[:upto])], ignore_index=True)
    good, _ = lh.validate(raw)
    return good.sort_values(["updated_at", "_batch_id"]).drop_duplicates(lh.KEY, keep="last").sort_values(lh.KEY).reset_index(drop=True)


def test_bronze_is_append_only_and_unmodified(tmp_path, data):
    run(tmp_path, data)
    b = lh.read(tmp_path, "bronze", "sales_raw")
    assert len(b) == sum(len(x) for x in data[2]) and set(b._batch_id) == {1, 2, 3}
    assert b.customer_id.isna().sum() > 0 and (b.quantity == "-1").sum() > 0          # dirty values are preserved raw
    assert [h["operation"] for h in lh.history(tmp_path, "bronze", "sales_raw")].count("WRITE") == 3


def test_silver_equals_independent_calculation(tmp_path, data):
    run(tmp_path, data)
    got = lh.read(tmp_path, "silver", "sales").sort_values(lh.KEY).reset_index(drop=True)
    exp = expected_silver(data[2], 3)
    assert len(got) == len(exp)
    pd.testing.assert_frame_equal(got[["order_id", "line_no", "status", "quantity", "unit_price", "customer_id"]],
                                  exp[["order_id", "line_no", "status", "quantity", "unit_price", "customer_id"]], check_dtype=False)


def test_rejects_match_injected_defects(tmp_path, data):
    run(tmp_path, data, upto=1)
    rej = lh.read(tmp_path, "silver", "sales_rejects")
    assert rej.reject_reason.value_counts().to_dict() == data[3]["day1"]
    assert (rej.reject_reason != "").all()


def test_silver_key_is_unique_and_clean(tmp_path, data):
    run(tmp_path, data)
    s = lh.read(tmp_path, "silver", "sales")
    assert not s.duplicated(lh.KEY).any() and (s.quantity > 0).all() and s.customer_id.notna().all()
    assert set(s.status) <= lh.ALLOWED_STATUS


def test_redelivered_batch_changes_nothing(tmp_path, data):
    run(tmp_path, data, upto=2)
    v = lh.version(tmp_path, "silver", "sales")
    before = lh.read(tmp_path, "silver", "sales").sort_values(lh.KEY).reset_index(drop=True)
    cust, prod, batches, _ = data
    lh.ingest_bronze(tmp_path, batches[2], 3, "2026-01-01 00:00:00")
    st = lh.bronze_to_silver(tmp_path)
    after = lh.read(tmp_path, "silver", "sales").sort_values(lh.KEY).reset_index(drop=True)
    assert st["inserted"] == 0 and st["updated"] == 0
    pd.testing.assert_frame_equal(before, after)
    assert lh.version(tmp_path, "silver", "sales") >= v


def test_processing_twice_without_new_data_is_a_noop(tmp_path, data):
    run(tmp_path, data, upto=1)
    again = lh.bronze_to_silver(tmp_path)
    assert again["bronze_rows"] == 0


def test_older_copy_never_overwrites_newer(tmp_path, data):
    cust, prod, batches, _ = data
    lh.load_reference(tmp_path, cust, prod)
    lh.ingest_bronze(tmp_path, batches[0], 1)
    lh.bronze_to_silver(tmp_path)
    s = lh.read(tmp_path, "silver", "sales")
    row = s.iloc[0]
    stale = pd.DataFrame([{"order_id": str(row.order_id), "line_no": str(row.line_no), "customer_id": str(row.customer_id), "product_id": str(row.product_id),
                           "quantity": "9", "unit_price": "1.0", "status": "cancelled", "order_ts": row.order_ts.strftime(lh.TS_FORMAT),
                           "updated_at": "2020-01-01 00:00:00"}])
    lh.ingest_bronze(tmp_path, stale, 2)
    lh.bronze_to_silver(tmp_path)
    now = lh.read(tmp_path, "silver", "sales")
    cur = now[(now.order_id == row.order_id) & (now.line_no == row.line_no)].iloc[0]
    assert cur.quantity == row.quantity and cur.status == row.status


def test_time_travel_returns_state_before_second_batch(tmp_path, data):
    run(tmp_path, data, upto=2)
    v_now = lh.version(tmp_path, "silver", "sales")
    old = lh.read(tmp_path, "silver", "sales", version=v_now - 1)
    new = lh.read(tmp_path, "silver", "sales")
    assert len(old) < len(new)
    assert len(old) == len(expected_silver(data[2], 1))


def test_gold_star_schema_integrity_and_reconciliation(tmp_path, data):
    run(tmp_path, data)
    lh.build_gold(tmp_path)
    fact, dc, dp, dd = (lh.read(tmp_path, "gold", n) for n in ("fact_sales", "dim_customer", "dim_product", "dim_date"))
    assert fact.customer_id.isin(dc.customer_id).all() and fact.product_id.isin(dp.product_id).all() and fact.date_key.isin(dd.date_key).all()
    assert not fact.duplicated(lh.KEY).any()
    exp = expected_silver(data[2], 3)
    rev = (exp[exp.status != "cancelled"].eval("quantity * unit_price")).sum()
    agg = lh.read(tmp_path, "gold", "agg_daily_revenue")
    assert abs(agg.revenue.sum() - rev) < 0.5 and abs(fact[fact.counts_as_revenue].revenue.sum() - rev) < 0.5


def test_gold_rebuild_is_idempotent(tmp_path, data):
    run(tmp_path, data)
    a = lh.build_gold(tmp_path)
    b = lh.build_gold(tmp_path)
    assert a == b
