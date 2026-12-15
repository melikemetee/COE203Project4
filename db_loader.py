import os
import sqlite3
import pandas as pd


def load_to_sqlite(
    parquet_path: str = "data/cleaned_data.parquet",
    fallback_csv_path: str = "data/cleaned_data_fallback.csv",
    db_path: str = "data/transactions.db",
    table_name: str = "transactions",
) -> int:
    os.makedirs(os.path.dirname(db_path), exist_ok=True)

    if os.path.exists(parquet_path):
        df = pd.read_parquet(parquet_path)
    elif os.path.exists(fallback_csv_path):
        df = pd.read_csv(fallback_csv_path)
    else:
        raise FileNotFoundError("Cleaned data file not found. Run pipeline.py (or cleaner.py) first.")

    df_sql = df.copy()
    for col in df_sql.columns:
        if pd.api.types.is_datetime64_any_dtype(df_sql[col]) or str(df_sql[col].dtype).startswith("period"):
            df_sql[col] = df_sql[col].astype(str)
            df_sql.loc[df_sql[col].isin(["NaT", "nan", "None"]), col] = None

    with sqlite3.connect(db_path) as conn:
        df_sql.to_sql(table_name, conn, if_exists="replace", index=False)
        conn.execute(f"CREATE INDEX IF NOT EXISTS idx_tx_product ON {table_name}(Product_Name_clean)")
        conn.execute(f"CREATE INDEX IF NOT EXISTS idx_tx_status ON {table_name}(Transaction_Status_clean)")
        conn.execute(f"CREATE INDEX IF NOT EXISTS idx_tx_payment ON {table_name}(Payment_Method_clean)")
        conn.execute(f"CREATE INDEX IF NOT EXISTS idx_tx_ym ON {table_name}(year_month)")
        conn.execute(f"CREATE INDEX IF NOT EXISTS idx_tx_qtype ON {table_name}(quantity_type)")
        conn.execute(f"CREATE INDEX IF NOT EXISTS idx_tx_datestatus ON {table_name}(date_status)")
        row_count = conn.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
        conn.commit()

    return int(row_count)


if __name__ == "__main__":
    count = load_to_sqlite()
    print(f"Loaded {count:,} rows into SQLite database.")