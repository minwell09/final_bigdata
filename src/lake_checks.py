"""Kiểm tra độc lập với Spark (pandas/pyarrow) cho lake đã publish: đọc bảng + checksum logic."""
from __future__ import annotations

import hashlib
from pathlib import Path

import pandas as pd

TABLE_KEYS = {
    "silver/products": ["snapshot_date", "product_id"],
    "silver/products_rejected": ["snapshot_date", "source_file", "source_position"],
    "silver/trend_interest": ["trend_group", "keyword", "trend_date"],
    "gold/product_affiliate": ["snapshot_date", "product_id"],
    "gold/category_label_summary": ["snapshot_date", "category_id", "affiliate_label"],
}


def read(lake: Path, table: str) -> pd.DataFrame:
    path = Path(lake) / table
    if not path.exists() or not any(path.rglob("*.parquet")):
        return pd.DataFrame()
    df = pd.read_parquet(path)
    if "snapshot_date" in df.columns:
        df["snapshot_date"] = df["snapshot_date"].astype(str)
    return df


def table_checksum(lake: Path, table: str) -> str:
    df = read(lake, table)
    if df.empty:
        return hashlib.sha256(f"{table}:empty".encode()).hexdigest()
    df = df[sorted(df.columns)].sort_values(TABLE_KEYS[table]).reset_index(drop=True)
    return hashlib.sha256(df.to_csv(index=False).encode("utf-8")).hexdigest()


def checksum(lake: Path) -> str:
    """Checksum logic toàn bộ Silver + Gold – không phụ thuộc tên/số file Parquet."""
    h = hashlib.sha256()
    for t in TABLE_KEYS:
        h.update(t.encode() + table_checksum(lake, t).encode())
    return h.hexdigest()
