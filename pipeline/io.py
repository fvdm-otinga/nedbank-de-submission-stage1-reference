"""I/O helpers — read inputs from /data/input, write outputs to /data/output.

The 4-mount contract enforced by the scoring service:
    /data/input    ro  — challenge datasets
    /data/output   rw  — pipeline writes here (only writable mount)
    /data/config   ro  — participant config files
    /data/stream   ro  — Stage 3 streaming batches (unused at Stage 1)

Network access is disabled (--network=none) and the root filesystem is
read-only (--read-only). All writes must go to /data/output.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import pandas as pd

INPUT_DIR = Path(os.environ.get("INPUT_DIR", "/data/input"))
OUTPUT_DIR = Path(os.environ.get("OUTPUT_DIR", "/data/output"))
CONFIG_DIR = Path(os.environ.get("CONFIG_DIR", "/data/config"))
STREAM_DIR = Path(os.environ.get("STREAM_DIR", "/data/stream"))


def ensure_output_dirs() -> None:
    """Create the standard output sub-directories under /data/output."""
    for sub in ("bronze", "silver", "gold", "stream_gold"):
        (OUTPUT_DIR / sub).mkdir(parents=True, exist_ok=True)


def read_customers() -> pd.DataFrame:
    """Read customers.csv from /data/input as a DataFrame.

    Columns (from the public Stage 1 dataset):
        customer_id, id_number, first_name, last_name, dob, gender,
        province, income_band, segment, risk_score, kyc_status,
        product_flags
    """
    path = INPUT_DIR / "customers.csv"
    df = pd.read_csv(path, dtype={"customer_id": str}, low_memory=False)
    return df


def read_accounts() -> pd.DataFrame:
    """Read accounts.csv from /data/input as a DataFrame.

    Columns:
        account_id, customer_ref, account_type, account_status,
        open_date, product_tier, mobile_number, digital_channel,
        credit_limit, current_balance, last_activity_date

    Note: the input column is ``customer_ref``. The Gold-layer schema
    expects ``customer_id`` — we rename it during the transform step.
    """
    path = INPUT_DIR / "accounts.csv"
    df = pd.read_csv(
        path, dtype={"account_id": str, "customer_ref": str}, low_memory=False
    )
    return df


def read_transactions(chunksize: int | None = None) -> pd.DataFrame:
    """Read transactions.jsonl from /data/input as a DataFrame.

    The file has ~1M lines for Stage 1; we read it in one pass with
    pandas. Memory footprint is manageable (well under 4 GB).

    Schema after flattening:
        transaction_id, account_id, transaction_date, transaction_time,
        transaction_type, merchant_category, amount, currency, channel,
        province (extracted from nested location object).
    """
    path = INPUT_DIR / "transactions.jsonl"
    rows: list[dict[str, Any]] = []
    with open(path, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            obj = json.loads(line)
            rows.append(
                {
                    "transaction_id": obj.get("transaction_id"),
                    "account_id": obj.get("account_id"),
                    "transaction_date": obj.get("transaction_date"),
                    "transaction_time": obj.get("transaction_time"),
                    "transaction_type": obj.get("transaction_type"),
                    "merchant_category": obj.get("merchant_category"),
                    "merchant_subcategory": obj.get("merchant_subcategory"),
                    "amount": obj.get("amount"),
                    "currency": obj.get("currency"),
                    "channel": obj.get("channel"),
                    "province": (obj.get("location") or {}).get("province"),
                }
            )
    df = pd.DataFrame(rows)
    return df


def write_json(name: str, payload: dict[str, Any]) -> Path:
    """Write a JSON document into /data/output/<name>."""
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    path = OUTPUT_DIR / name
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2, default=str)
    return path
