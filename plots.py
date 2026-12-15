"""Static matplotlib figures (baseline) - the interactive versions live in app.py (Plotly)."""
import os
import sqlite3

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

COLS = ["Product_Name_clean", "Payment_Method_clean", "Transaction_Status_clean", "unit_price",
        "quantity_raw", "gross_sales", "return_value", "realized_revenue", "missing_transaction_id",
        "date_sentinel_flag", "missing_date_flag", "product_was_truncated", "price_negative_flag",
        "price_missing_flag", "quantity_missing_flag", "customer_missing_flag", "possible_duplicate_flag"]


def generate_plots(db_path: str = "data/transactions.db", out_dir: str = "data") -> dict[str, str]:
    os.makedirs(out_dir, exist_ok=True)
    plt.style.use("seaborn-v0_8-whitegrid")
    with sqlite3.connect(db_path) as conn:
        df = pd.read_sql_query(f"SELECT {', '.join(COLS)} FROM transactions", conn)
    paths: dict[str, str] = {}

    # 1. Realized revenue by product, sales vs returns
    g = df.groupby("Product_Name_clean")[["gross_sales", "return_value", "realized_revenue"]].sum() / 1e6
    g = g.sort_values("realized_revenue", ascending=False)
    ax = g.plot(kind="bar", figsize=(10, 5.4))
    ax.set_ylabel("Million $")
    ax.set_title("Gross sales, returns and realized (Completed) revenue by product")
    ax.tick_params(axis="x", rotation=15)
    plt.tight_layout()
    paths["products"] = os.path.join(out_dir, "plot_products.png")
    plt.savefig(paths["products"], dpi=150)
    plt.close()

    # 2. Hexbin: quantity vs price (why not scatter: ~30k points overplot into a solid block)
    ok = df.dropna(subset=["unit_price", "quantity_raw"])
    fig, ax = plt.subplots(figsize=(9, 5.6))
    hb = ax.hexbin(ok["quantity_raw"], ok["unit_price"], gridsize=40, bins="log", cmap="viridis", mincnt=1)
    fig.colorbar(hb, ax=ax, label="log10(rows per hexagon)")
    ax.axvline(0, color="white", lw=1, ls="--")
    ax.set_xlabel("Quantity (negative = return)")
    ax.set_ylabel("Unit price ($)")
    ax.set_title("Quantity vs price: three order clusters, price independent of quantity")
    plt.tight_layout()
    paths["hexbin"] = os.path.join(out_dir, "plot_hexbin.png")
    plt.savefig(paths["hexbin"], dpi=150)
    plt.close()

    # 3. Data-quality flags
    flag_cols = [c for c in COLS if c.endswith("_flag") or c in ("missing_transaction_id",)]
    counts = df[flag_cols].sum().sort_values()
    fig, ax = plt.subplots(figsize=(10, 5.4))
    ax.barh(counts.index, counts.values)
    ax.set_title("Rows affected by each data-quality problem")
    ax.set_xlabel("Rows")
    plt.tight_layout()
    paths["anomalies"] = os.path.join(out_dir, "plot_anomalies.png")
    plt.savefig(paths["anomalies"], dpi=150)
    plt.close()
    return paths


if __name__ == "__main__":
    print("Generated plots:", generate_plots())
