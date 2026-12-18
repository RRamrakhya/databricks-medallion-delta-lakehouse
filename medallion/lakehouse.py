"""Bronze -> silver -> gold on Delta Lake (``deltalake`` / delta-rs: no Spark or Java needed to run it).

The structure mirrors a Databricks job. On Databricks the same steps are a notebook or Delta Live Tables pipeline; the
Delta table format, MERGE semantics, history and time travel are identical, only the engine (Spark) differs.

bronze   append-only, raw text as received + lineage (_batch_id, _ingested_at). Never edited, so anything can be replayed.
silver   typed, validated, de-duplicated "current state" per (order_id, line_no), maintained by an idempotent MERGE.
         Rows that fail validation go to silver_rejects with a reason (quarantine), not into the void.
gold     business-ready star schema (dim_customer, dim_product, dim_date, fact_sales) and a reporting aggregate.
"""
from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
from deltalake import DeltaTable, write_deltalake

KEY = ["order_id", "line_no"]
ALLOWED_STATUS = {"created", "paid", "shipped", "delivered", "cancelled"}
TS_FORMAT = "%Y-%m-%d %H:%M:%S"


def table_path(root: Path, layer: str, name: str) -> str:
    return str(Path(root) / layer / name)


def read(root: Path, layer: str, name: str, version: int | None = None) -> pd.DataFrame:
    """Read a Delta table (optionally an older version: time travel) as pandas."""
    dt_ = DeltaTable(table_path(root, layer, name), version=version)
    return dt_.to_pyarrow_dataset().to_table().to_pandas()


def exists(root: Path, layer: str, name: str) -> bool:
    return DeltaTable.is_deltatable(table_path(root, layer, name))


# ---------------------------------------------------------------- bronze
def ingest_bronze(root: Path, raw: pd.DataFrame, batch_id: int, ingested_at: str | None = None) -> int:
    """Append one raw batch as-is. Lineage columns are added; nothing is cleaned or dropped."""
    df = raw.copy()
    df["_batch_id"] = batch_id
    df["_ingested_at"] = ingested_at or dt.datetime.now(dt.timezone.utc).strftime(TS_FORMAT)
    write_deltalake(table_path(root, "bronze", "sales_raw"), pa.Table.from_pandas(df, preserve_index=False), mode="append")
    return len(df)


def load_reference(root: Path, customers: pd.DataFrame, products: pd.DataFrame) -> None:
    write_deltalake(table_path(root, "silver", "customers"), pa.Table.from_pandas(customers, preserve_index=False), mode="overwrite")
    write_deltalake(table_path(root, "silver", "products"), pa.Table.from_pandas(products, preserve_index=False), mode="overwrite")


# ---------------------------------------------------------------- silver
def validate(raw: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Split raw text rows into (typed good rows, rejects with a reason). One reason per row, first failing rule wins."""
    df = raw.copy()
    df["customer_id_n"] = pd.to_numeric(df.customer_id, errors="coerce")
    df["quantity_n"] = pd.to_numeric(df.quantity, errors="coerce")
    df["unit_price_n"] = pd.to_numeric(df.unit_price, errors="coerce")
    df["order_ts_t"] = pd.to_datetime(df.order_ts, format=TS_FORMAT, errors="coerce")
    df["updated_at_t"] = pd.to_datetime(df.updated_at, format=TS_FORMAT, errors="coerce")
    df["status_n"] = df.status.str.strip().str.lower()
    rules = [("null_customer", df.customer_id_n.isna()), ("negative_quantity", ~(df.quantity_n > 0)),
             ("negative_price", ~(df.unit_price_n >= 0)), ("bad_timestamp", df.order_ts_t.isna() | df.updated_at_t.isna()),
             ("invalid_status", ~df.status_n.isin(ALLOWED_STATUS))]
    reason = pd.Series(None, index=df.index, dtype=object)
    for name, bad in rules:
        reason = reason.where(reason.notna() | ~bad, name)
    good = df[reason.isna()]
    typed = pd.DataFrame({"order_id": good.order_id.astype("int64"), "line_no": good.line_no.astype("int64"),
                          "customer_id": good.customer_id_n.astype("int64"), "product_id": good.product_id.astype("int64"),
                          "quantity": good.quantity_n.astype("int64"), "unit_price": good.unit_price_n.astype("float64"),
                          "status": good.status_n, "order_ts": good.order_ts_t, "updated_at": good.updated_at_t,
                          "_batch_id": good._batch_id.astype("int64")})
    rejects = raw[reason.notna()].assign(reject_reason=reason[reason.notna()])
    return typed, rejects


def _checkpoint_path(root: Path) -> Path:
    return Path(root) / "_checkpoints" / "silver_sales.json"


def last_silver_batch(root: Path) -> int:
    p = _checkpoint_path(root)
    return json.loads(p.read_text())["last_batch_id"] if p.exists() else 0


def bronze_to_silver(root: Path) -> dict:
    """Process every bronze batch newer than the checkpoint into silver. Safe to run twice: the MERGE is idempotent, and the
    checkpoint is advanced only after the MERGE succeeded (a crash in between just repeats the same MERGE)."""
    last = last_silver_batch(root)
    bronze = DeltaTable(table_path(root, "bronze", "sales_raw")).to_pyarrow_dataset().to_table(filter=ds.field("_batch_id") > last).to_pandas()
    stats = {"bronze_rows": len(bronze), "rejected": 0, "inserted": 0, "updated": 0, "unchanged_or_older": 0, "batches": []}
    if bronze.empty:
        return stats
    typed, rejects = validate(bronze)
    stats["rejected"] = len(rejects)
    if len(rejects):
        write_deltalake(table_path(root, "silver", "sales_rejects"), pa.Table.from_pandas(rejects.astype(str).where(rejects.notna(), None), preserve_index=False), mode="append")
    # several versions of one line may sit in the same micro-batch: keep the newest (ties: highest batch id)
    latest = typed.sort_values(["updated_at", "_batch_id"]).drop_duplicates(KEY, keep="last")
    src = pa.Table.from_pandas(latest, preserve_index=False)
    path = table_path(root, "silver", "sales")
    if not exists(root, "silver", "sales"):
        write_deltalake(path, src)
        stats["inserted"] = len(latest)
    else:
        cols = [c for c in latest.columns if c not in KEY]
        res = (DeltaTable(path).merge(source=src, predicate="t.order_id = s.order_id AND t.line_no = s.line_no", source_alias="s", target_alias="t")
               .when_matched_update(updates={c: f"s.{c}" for c in cols}, predicate="s.updated_at > t.updated_at")       # strictly newer only: older copies and re-deliveries are no-ops
               .when_not_matched_insert(updates={c: f"s.{c}" for c in latest.columns}).execute())
        stats["inserted"], stats["updated"] = res["num_target_rows_inserted"], res["num_target_rows_updated"]
    stats["unchanged_or_older"] = len(latest) - stats["inserted"] - stats["updated"]
    stats["batches"] = sorted(bronze._batch_id.unique().tolist())
    ck = _checkpoint_path(root)
    ck.parent.mkdir(parents=True, exist_ok=True)
    ck.write_text(json.dumps({"last_batch_id": int(bronze._batch_id.max())}))
    return stats


# ---------------------------------------------------------------- gold
def build_gold(root: Path) -> dict:
    """(Re)build the star schema from silver. Deterministic full overwrite, so re-running gives the same tables."""
    sales = read(root, "silver", "sales")
    cust, prod = read(root, "silver", "customers"), read(root, "silver", "products")
    dim_customer = cust.assign(customer_key=cust.customer_id)
    dim_product = prod.assign(product_key=prod.product_id)
    days = pd.date_range(sales.order_ts.dt.normalize().min(), sales.order_ts.dt.normalize().max(), freq="D")
    dim_date = pd.DataFrame({"date_key": days.strftime("%Y%m%d").astype(int), "date": days.date, "year": days.year, "month": days.month,
                             "day_name": days.day_name(), "is_weekend": days.dayofweek >= 5})
    fact = sales.assign(date_key=sales.order_ts.dt.strftime("%Y%m%d").astype(int), revenue=(sales.quantity * sales.unit_price).round(2),
                        counts_as_revenue=sales.status != "cancelled")
    fact = fact[["order_id", "line_no", "date_key", "customer_id", "product_id", "status", "quantity", "unit_price", "revenue", "counts_as_revenue", "order_ts"]]
    daily = (fact[fact.counts_as_revenue].merge(dim_customer[["customer_id", "region"]], on="customer_id").merge(dim_product[["product_id", "category"]], on="product_id")
             .groupby(["date_key", "region", "category"], as_index=False).agg(orders=("order_id", "nunique"), units=("quantity", "sum"), revenue=("revenue", "sum")))
    daily["revenue"] = daily.revenue.round(2)
    for name, df in {"dim_customer": dim_customer, "dim_product": dim_product, "dim_date": dim_date, "fact_sales": fact, "agg_daily_revenue": daily}.items():
        write_deltalake(table_path(root, "gold", name), pa.Table.from_pandas(df, preserve_index=False), mode="overwrite")
    return {"fact_rows": len(fact), "agg_rows": len(daily), "revenue": float(fact[fact.counts_as_revenue].revenue.sum())}


def history(root: Path, layer: str, name: str) -> list[dict]:
    return list(DeltaTable(table_path(root, layer, name)).history())


def version(root: Path, layer: str, name: str) -> int:
    return DeltaTable(table_path(root, layer, name)).version()
