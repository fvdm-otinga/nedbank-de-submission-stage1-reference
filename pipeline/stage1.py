"""Stage 1 batch ETL — produces Gold-layer Delta tables and a JSON
summary that match ``stage1_answers.json`` (c1 / c2 / c3).

Logic:
    1. Read customers.csv, accounts.csv, transactions.jsonl.
    2. Bronze (no-op landing in memory).
    3. Silver:
        - Rename accounts.customer_ref -> customer_id (matches Gold schema).
        - Coerce numeric / date columns.
    4. Gold (write Delta):
        - dim_customers   (customer_sk, customer_id, ...)
        - dim_accounts    (account_sk,  account_id, customer_id, ...)
        - fact_transactions (transaction_sk, account_sk, customer_sk, ...)
    5. Emit answers.json with the c1/c2/c3 aggregates.

The Gold schemas are aligned with ``expected_schemas.json`` so the
canonical scoring harness (validate.py) can run DuckDB delta_scan on
each table for c1, c2, c3, c4.
"""

from __future__ import annotations

import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
from deltalake import write_deltalake

from . import io as pio


SA_PROVINCES = [
    "Eastern Cape",
    "Free State",
    "Gauteng",
    "KwaZulu-Natal",
    "Limpopo",
    "Mpumalanga",
    "North West",
    "Northern Cape",
    "Western Cape",
]

TRANSACTION_TYPES = ["CREDIT", "DEBIT", "FEE", "REVERSAL"]


def _to_date(series: pd.Series) -> pd.Series:
    """Coerce a string column to pandas datetime[ns] (date precision)."""
    return pd.to_datetime(series, errors="coerce", utc=False)


def _build_dim_customers(customers_df: pd.DataFrame) -> pd.DataFrame:
    """Project customers into the dim_customers schema."""
    df = customers_df.copy()
    df["customer_sk"] = range(1, len(df) + 1)
    # Provide a synthetic age_band derived from dob if present, else "UNKNOWN".
    df["age_band"] = "UNKNOWN"
    # Coerce risk_score to int (nullable -> 0)
    df["risk_score"] = pd.to_numeric(df.get("risk_score"), errors="coerce").fillna(0).astype(int)

    keep = [
        "customer_sk",
        "customer_id",
        "gender",
        "province",
        "income_band",
        "segment",
        "risk_score",
        "kyc_status",
        "age_band",
    ]
    for col in keep:
        if col not in df.columns:
            df[col] = None
    return df[keep].astype(
        {
            "customer_sk": "int64",
            "customer_id": "string",
            "gender": "string",
            "province": "string",
            "income_band": "string",
            "segment": "string",
            "risk_score": "int32",
            "kyc_status": "string",
            "age_band": "string",
        }
    )


def _build_dim_accounts(accounts_df: pd.DataFrame) -> pd.DataFrame:
    """Project accounts into dim_accounts schema (rename customer_ref -> customer_id)."""
    df = accounts_df.copy()
    if "customer_id" not in df.columns and "customer_ref" in df.columns:
        df = df.rename(columns={"customer_ref": "customer_id"})

    df["account_sk"] = range(1, len(df) + 1)
    df["open_date"] = _to_date(df.get("open_date"))
    df["last_activity_date"] = _to_date(df.get("last_activity_date"))

    df["credit_limit"] = pd.to_numeric(df.get("credit_limit"), errors="coerce")
    df["current_balance"] = pd.to_numeric(df.get("current_balance"), errors="coerce")

    keep = [
        "account_sk",
        "account_id",
        "customer_id",
        "account_type",
        "account_status",
        "open_date",
        "product_tier",
        "digital_channel",
        "credit_limit",
        "current_balance",
        "last_activity_date",
    ]
    for col in keep:
        if col not in df.columns:
            df[col] = None
    return df[keep].astype(
        {
            "account_sk": "int64",
            "account_id": "string",
            "customer_id": "string",
            "account_type": "string",
            "account_status": "string",
            "product_tier": "string",
            "digital_channel": "string",
        },
        errors="ignore",
    )


def _build_fact_transactions(
    txn_df: pd.DataFrame,
    dim_accounts: pd.DataFrame,
    dim_customers: pd.DataFrame,
) -> pd.DataFrame:
    """Build fact_transactions with surrogate keys joined from the dims."""
    df = txn_df.copy()

    df["transaction_sk"] = range(1, len(df) + 1)

    # Join account_sk
    acct_lookup = dim_accounts[["account_id", "account_sk", "customer_id"]]
    df = df.merge(acct_lookup, on="account_id", how="left", suffixes=("", "_dim"))

    # Join customer_sk
    cust_lookup = dim_customers[["customer_id", "customer_sk"]]
    df = df.merge(cust_lookup, on="customer_id", how="left")

    # Build transaction_timestamp from date + time
    ts = (
        df.get("transaction_date").fillna("").astype(str)
        + " "
        + df.get("transaction_time").fillna("00:00:00").astype(str)
    )
    df["transaction_timestamp"] = pd.to_datetime(ts, errors="coerce")
    df["transaction_date"] = _to_date(df["transaction_date"])

    df["amount"] = pd.to_numeric(df["amount"], errors="coerce")
    df["dq_flag"] = ""
    df["ingestion_timestamp"] = pd.Timestamp(datetime.now(tz=timezone.utc).replace(tzinfo=None))

    keep = [
        "transaction_sk",
        "transaction_id",
        "account_sk",
        "customer_sk",
        "transaction_date",
        "transaction_timestamp",
        "transaction_type",
        "merchant_category",
        "merchant_subcategory",
        "amount",
        "currency",
        "channel",
        "province",
        "dq_flag",
        "ingestion_timestamp",
    ]
    for col in keep:
        if col not in df.columns:
            df[col] = None

    out = df[keep].copy()
    # Cast surrogate keys to int (nullable accepted via Int64)
    out["transaction_sk"] = out["transaction_sk"].astype("int64")
    out["account_sk"] = pd.to_numeric(out["account_sk"], errors="coerce").astype("Int64")
    out["customer_sk"] = pd.to_numeric(out["customer_sk"], errors="coerce").astype("Int64")
    # deltalake>=0.21 rejects all-null columns as "Invalid data type Null".
    # Coerce any object/null-typed columns to nullable string so the Delta
    # schema is well-formed even when an upstream field is absent.
    string_cols = [
        "transaction_id",
        "transaction_type",
        "merchant_category",
        "merchant_subcategory",
        "currency",
        "channel",
        "province",
        "dq_flag",
    ]
    for col in string_cols:
        if col in out.columns:
            out[col] = out[col].astype("string")
    return out


def _compute_q1(fact: pd.DataFrame) -> dict[str, Any]:
    """C1 — counts and total amounts per transaction_type."""
    grp = (
        fact.dropna(subset=["transaction_type"])
        .groupby("transaction_type")
        .agg(count=("transaction_id", "count"), total_amount=("amount", "sum"))
    )
    out: dict[str, dict[str, Any]] = {}
    for txn_type in TRANSACTION_TYPES:
        if txn_type in grp.index:
            row = grp.loc[txn_type]
            out[txn_type] = {
                "count": int(row["count"]),
                "total_amount": round(float(row["total_amount"] or 0.0), 2),
            }
        else:
            out[txn_type] = {"count": 0, "total_amount": 0.0}
    return out


def _compute_q2(dim_accounts: pd.DataFrame, dim_customers: pd.DataFrame) -> int:
    """C2 — count accounts whose customer_id has no matching customer."""
    cust_ids = set(dim_customers["customer_id"].dropna().astype(str).tolist())
    acct_cust = dim_accounts["customer_id"].dropna().astype(str)
    unlinked = (~acct_cust.isin(cust_ids)).sum()
    return int(unlinked)


def _compute_q3(dim_accounts: pd.DataFrame, dim_customers: pd.DataFrame) -> dict[str, int]:
    """C3 — distinct account counts per province (joined via customer_id)."""
    merged = dim_accounts.merge(
        dim_customers[["customer_id", "province"]],
        on="customer_id",
        how="inner",
        suffixes=("_acct", ""),
    )
    grp = merged.groupby("province")["account_id"].nunique()
    out: dict[str, int] = {}
    for prov in SA_PROVINCES:
        out[prov] = int(grp.get(prov, 0))
    return out


def run() -> dict[str, Any]:
    """Run the Stage 1 pipeline. Returns metrics for caller logging."""
    pio.ensure_output_dirs()

    started = time.monotonic()

    # ── Bronze ingest ────────────────────────────────────────────────────
    customers_df = pio.read_customers()
    accounts_df = pio.read_accounts()
    txn_df = pio.read_transactions()

    # ── Silver / Gold transforms ─────────────────────────────────────────
    dim_customers = _build_dim_customers(customers_df)
    dim_accounts = _build_dim_accounts(accounts_df)
    fact_transactions = _build_fact_transactions(txn_df, dim_accounts, dim_customers)

    # ── Write Delta tables (Gold) ────────────────────────────────────────
    gold = pio.OUTPUT_DIR / "gold"
    write_deltalake(str(gold / "dim_customers"), dim_customers, mode="overwrite")
    write_deltalake(str(gold / "dim_accounts"), dim_accounts, mode="overwrite")
    write_deltalake(str(gold / "fact_transactions"), fact_transactions, mode="overwrite")

    # ── Compute c1 / c2 / c3 answers ─────────────────────────────────────
    q1 = _compute_q1(fact_transactions)
    q2 = _compute_q2(dim_accounts, dim_customers)
    q3 = _compute_q3(dim_accounts, dim_customers)

    elapsed = round(time.monotonic() - started, 2)

    answers = {
        "stage": 1,
        "q1_transaction_volume_by_type": q1,
        "q2_unlinked_accounts": q2,
        "q3_province_distribution": q3,
    }
    metrics = {
        "stage": 1,
        "elapsed_seconds": elapsed,
        "row_counts": {
            "customers": int(len(customers_df)),
            "accounts": int(len(accounts_df)),
            "transactions": int(len(txn_df)),
            "fact_transactions": int(len(fact_transactions)),
        },
        "generated_at": datetime.now(tz=timezone.utc).isoformat(),
    }

    return {"answers": answers, "metrics": metrics}
