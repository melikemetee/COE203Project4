"""BONUS (Parquet): a SEPARATE script that reads the Parquet file written by cleaner.py
and loads only the columns and rows it needs.

* columns=...   -> column pruning: only these column chunks are read from disk
* filters=...   -> predicate push-down: row groups whose min/max statistics cannot match
                   are skipped, the remaining rows are filtered inside Arrow before pandas
                   ever sees them.
Run it to see the speed / memory difference against loading the whole file.
"""
import time

import pandas as pd
import pyarrow.parquet as pq

PARQUET = "data/cleaned_data.parquet"


def read_selective(
    parquet_path: str = PARQUET,
    columns: list[str] | None = None,
    status: str | None = "Completed",
    min_revenue: float | None = 100.0,
    product: str | None = None,
) -> pd.DataFrame:
    columns = columns or ["Transaction_ID", "Product_Name_clean", "Payment_Method_clean",
                          "Transaction_Status_clean", "unit_price", "quantity_raw", "realized_revenue"]
    filters = []
    if status:
        filters.append(("Transaction_Status_clean", "==", status))
    if min_revenue is not None:
        filters.append(("realized_revenue", ">=", min_revenue))
    if product:
        filters.append(("Product_Name_clean", "==", product))
    return pd.read_parquet(parquet_path, columns=columns, filters=filters or None)


if __name__ == "__main__":
    meta = pq.ParquetFile(PARQUET).metadata
    print(f"File: {meta.num_rows:,} rows, {meta.num_columns} columns, {meta.num_row_groups} row groups")

    t = time.perf_counter()
    full = pd.read_parquet(PARQUET)
    t_full = time.perf_counter() - t
    m_full = full.memory_usage(deep=True).sum() / 1e6

    t = time.perf_counter()
    part = read_selective()
    t_part = time.perf_counter() - t
    m_part = part.memory_usage(deep=True).sum() / 1e6

    print(f"Full load     : {len(full):>7,} rows x {full.shape[1]:>2} cols  {m_full:7.1f} MB  {t_full * 1000:6.0f} ms")
    print(f"Selective load: {len(part):>7,} rows x {part.shape[1]:>2} cols  {m_part:7.1f} MB  {t_part * 1000:6.0f} ms")
    print(part.head(10).to_string(index=False))
