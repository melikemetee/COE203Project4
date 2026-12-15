"""Flask dashboard + pipeline page.  Run:  python app.py  ->  http://127.0.0.1:5000"""
import json
import os
import shutil
import sqlite3

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import plotly.offline
from flask import Flask, flash, get_flashed_messages, redirect, render_template, request, send_from_directory, url_for

from alerts import LIMITS, SqlAlertRepository, check_transaction, quality_alerts

app = Flask(__name__, template_folder="templates", static_folder="static")
app.secret_key = "project4-demo"  # only used to carry the flash message across the redirect
ALERT_REPO = SqlAlertRepository("data/transactions.db")

DB_PATH = "data/transactions.db"
STEPS_JSON_PATH = "data/cleaning_steps.json"
REPORT_MD_PATH = "report/cleaning_report.md"
RAW_CSV_PATH = "dirty_financial_transactions.csv"
PARQUET_PATH = "data/cleaned_data.parquet"

# offline-safe: serve plotly.js from our own static folder instead of a CDN
os.makedirs("static", exist_ok=True)
if not os.path.exists("static/plotly.min.js"):
    with open("static/plotly.min.js", "w", encoding="utf-8") as f:
        f.write(plotly.offline.get_plotlyjs())

COLORS = {"Completed": "#2a9d8f", "Pending": "#e9c46a", "Failed": "#e76f51", "Unspecified": "#9aa5b1"}
SEQ = ["#264653", "#2a9d8f", "#e9c46a", "#f4a261", "#e76f51"]


def _fig_html(fig: go.Figure, height: int = 380) -> str:
    fig.update_layout(height=height, margin=dict(l=50, r=20, t=50, b=40), template="plotly_white",
                      font=dict(family="system-ui, Segoe UI, Arial", size=12))
    return fig.to_html(full_html=False, include_plotlyjs=False, config={"displaylogo": False, "responsive": True})


def _query(sql: str, params=()) -> pd.DataFrame:
    with sqlite3.connect(DB_PATH) as conn:
        return pd.read_sql_query(sql, conn, params=params)


def _where(args) -> tuple[str, list, dict]:
    sel = {"product": args.get("product", "ALL"), "payment": args.get("payment", "ALL"),
           "status": args.get("status", "ALL")}
    cols = {"product": "Product_Name_clean", "payment": "Payment_Method_clean", "status": "Transaction_Status_clean"}
    clauses, params = [], []
    for k, v in sel.items():
        if v != "ALL":
            clauses.append(f"{cols[k]} = ?")
            params.append(v)
    return (" WHERE " + " AND ".join(clauses)) if clauses else "", params, sel


def _ensure_manual_table() -> None:
    """Transactions typed in on the dashboard live in their own table, so a pipeline re-run
    (which rebuilds transactions) never deletes them."""
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS manual_transactions ("
                     "id INTEGER PRIMARY KEY AUTOINCREMENT, entered_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, "
                     "tx_date TEXT, customer TEXT, product TEXT NOT NULL, payment TEXT, status TEXT, "
                     "quantity INTEGER NOT NULL CHECK (quantity != 0), price REAL NOT NULL CHECK (price > 0), "
                     "alerts TEXT)")


@app.route("/transaction", methods=["POST"])
def add_transaction():
    """Record a new transaction. Like Project 3's /harvest: invalid input is BLOCKED, odd input is saved
    with an on-screen ALERT."""
    _ensure_manual_table()
    f = request.form
    products = _query("SELECT DISTINCT Product_Name_clean v FROM transactions ORDER BY 1")["v"].tolist()
    try:
        product, payment, status = f["product"], f["payment"], f["status"]
        qty, price = float(f["quantity"]), float(f["price"])
        customer = f.get("customer", "").strip().upper() or "UNKNOWN_CUSTOMER"
        day = f.get("date", "").strip()
    except (KeyError, ValueError):
        flash(("blocked", "ENTRY BLOCKED: quantity and price must be numbers."))
        return redirect(url_for("index"))
    dec = check_transaction(ALERT_REPO, product, products, qty, price, status, customer)
    if not dec.allowed:
        flash(("blocked", f"ENTRY BLOCKED: {dec.reason}"))
        return redirect(url_for("index"))
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("INSERT INTO manual_transactions (tx_date, customer, product, payment, status, quantity, price, alerts) "
                     "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                     (day, customer, product, payment, status, int(qty), round(price, 2),
                      "; ".join(a.code for a in dec.alerts)))
    flash(("ok", f"Saved: {int(qty)} x {product} at ${price:,.2f} ({status})."))
    for al in dec.alerts:
        flash((al.level, f"ALERT - {al.title}: {al.message} {al.action}"))
    return redirect(url_for("index"))


@app.route("/data/<path:filename>")
def serve_data_file(filename: str):
    return send_from_directory("data", filename)


@app.route("/")
def index():
    where, params, sel = _where(request.args)
    options = {
        "products": _query("SELECT DISTINCT Product_Name_clean v FROM transactions ORDER BY 1")["v"].tolist(),
        "payments": _query("SELECT DISTINCT Payment_Method_clean v FROM transactions ORDER BY 1")["v"].tolist(),
        "statuses": _query("SELECT DISTINCT Transaction_Status_clean v FROM transactions ORDER BY 1")["v"].tolist(),
    }
    _ensure_manual_table()
    alert_list = quality_alerts(ALERT_REPO, where, params)
    messages = get_flashed_messages()
    manual = _query("SELECT id, entered_at, tx_date, customer, product, payment, status, quantity, price, alerts "
                    "FROM manual_transactions ORDER BY id DESC LIMIT 8").to_dict("records")
    kpi = _query(
        "SELECT COUNT(*) rows_n, SUM(is_valid_sale_row) sales_n, SUM(gross_sales) gross, "
        "SUM(return_value) returns, SUM(realized_revenue) realized FROM transactions" + where, params).iloc[0]

    df = _query(
        "SELECT Product_Name_clean p, Payment_Method_clean pm, Transaction_Status_clean st, year_month ym, "
        "date_status ds, unit_price price, quantity_raw qty, gross_sales, return_value, realized_revenue "
        "FROM transactions" + where, params)
    charts: dict[str, str] = {}

    if len(df):
        # 1 - bar: compare a few categories on one measure
        g = df.groupby("p")[["gross_sales", "return_value", "realized_revenue"]].sum().reset_index()
        fig = px.bar(g.melt("p", var_name="measure", value_name="usd"), x="p", y="usd", color="measure",
                     barmode="group", color_discrete_sequence=SEQ[1:4],
                     labels={"p": "", "usd": "USD", "measure": ""},
                     title="Realized revenue is about half of gross sales")
        charts["product"] = _fig_html(fig)

        # 2 - 100% stacked bar: share of status inside each payment method
        ct = pd.crosstab(df["pm"], df["st"], normalize="index").mul(100).reset_index().melt("pm", value_name="share")
        fig = px.bar(ct, x="pm", y="share", color="st", color_discrete_map=COLORS,
                     labels={"pm": "", "share": "% of transactions", "st": ""},
                     title="Status mix is almost identical for every payment method")
        charts["payment"] = _fig_html(fig)

        # 3 - line: only rows with a trustworthy date; skip partial months (a month with far fewer rows
        #     than usual is incomplete data, not a revenue collapse)
        v = df[df["ds"] == "valid"]
        t = v.groupby("ym").agg(rev=("realized_revenue", "sum"), n=("ym", "size")).reset_index().sort_values("ym")
        t = t[t["n"] >= 0.5 * t["n"].median()] if len(t) else t
        if len(t):
            fig = px.line(t, x="ym", y="rev", markers=True,
                          labels={"ym": "month", "rev": "realized revenue (USD)"},
                          title="Monthly realized revenue (valid dates, complete months)")
            fig.update_traces(line_color=SEQ[1])
            charts["time"] = _fig_html(fig)

        # 4 - donut: how much of the time axis we can trust
        ds = df["ds"].value_counts().reset_index()
        ds.columns = ["status", "rows"]
        fig = px.pie(ds, names="status", values="rows", hole=0.55,
                     color="status", color_discrete_map={"valid": SEQ[1], "sentinel_invalid": SEQ[4],
                                                           "missing": "#9aa5b1", "other_invalid": SEQ[3]},
                     title="Two thirds of the dates are placeholders")
        charts["dates"] = _fig_html(fig)

        # 5 - 2D histogram with a LOG colour scale (a scatter of ~30k points is one solid block, and a linear
        #     colour scale would hide the sparse bulk cluster behind the two dense small-order clusters)
        ok = df.dropna(subset=["price", "qty"])
        if len(ok):
            H, xe, ye = np.histogram2d(ok["qty"], ok["price"], bins=[np.arange(-12, 1013, 12), np.arange(0, 1041, 40)])
            fig = go.Figure(go.Heatmap(x=(xe[:-1] + xe[1:]) / 2, y=(ye[:-1] + ye[1:]) / 2, z=np.log10(H.T + 1),
                                       customdata=H.T, colorscale="Viridis", colorbar=dict(title="log10(rows+1)"),
                                       hovertemplate="qty %{x:.0f}, price $%{y:.0f}<br>%{customdata:.0f} rows<extra></extra>"))
            fig.update_layout(title="Quantity vs price: three order clusters, price independent of quantity",
                              xaxis_title="quantity (negative = return)", yaxis_title="unit price (USD)")
            charts["density"] = _fig_html(fig)

        # 6 - funnel: how many rows survive each quality requirement
        full = _query("SELECT COUNT(*) a, SUM(date_status='valid') b, SUM(price_negative_flag=0 AND price_missing_flag=0) c, "
                      "SUM(is_valid_sale_row) d, SUM(realized_revenue IS NOT NULL) e FROM transactions" + where, params).iloc[0]
        fig = go.Figure(go.Funnel(
            y=["All rows", "Valid date", "Usable price", "Valid sale (price + qty>0)", "Realized revenue (Completed)"],
            x=[int(full.a), int(full.b), int(full.c), int(full.d), int(full.e)], marker_color=SEQ[1],
            textinfo="value+percent initial"))
        fig.update_layout(title="How much data survives each quality requirement")
        charts["funnel"] = _fig_html(fig)

    by_product = (df.groupby("p").agg(tx=("p", "size"), gross=("gross_sales", "sum"), returns=("return_value", "sum"),
                                      realized=("realized_revenue", "sum"), avg_price=("price", "mean"))
                  .reset_index().sort_values("realized", ascending=False).to_dict("records")) if len(df) else []
    return render_template("index.html", **options, sel=sel, kpi=kpi, charts=charts, by_product=by_product,
                           alerts=alert_list, messages=messages, manual=manual, limits=LIMITS, active="dash")


def _problem_mask(raw: pd.DataFrame) -> pd.DataFrame:
    """Vectorized 'what is wrong in this raw cell' mask, used to highlight the messy sample."""
    canon = {"coffee machine", "headphones", "smartphone", "tablet", "laptop"}
    m = pd.DataFrame(False, index=raw.index, columns=raw.columns)
    for c in raw.columns:
        m[c] = raw[c].isna()
    for c in raw.select_dtypes(include=["object", "string"]).columns:
        s = raw[c]
        m[c] |= s.notna() & (s != s.str.strip())
    d = raw["Transaction_Date"]
    m["Transaction_Date"] |= d.notna() & pd.to_datetime(d, format="%Y-%m-%d", errors="coerce").isna()
    m["Price"] |= raw["Price"].astype(str).str.contains(r"\$|^-", regex=True) & raw["Price"].notna()
    m["Quantity"] |= raw["Quantity"] < 0
    m["Product_Name"] |= ~raw["Product_Name"].str.strip().str.lower().isin(canon) & raw["Product_Name"].notna()
    m["Payment_Method"] |= ~raw["Payment_Method"].isin(["Credit Card", "PayPal", "Cash"])
    m["Transaction_Status"] |= ~raw["Transaction_Status"].isin(["Completed", "Pending", "Failed"])
    return m


@app.route("/pipeline")
def pipeline():
    log = json.load(open(STEPS_JSON_PATH, encoding="utf-8"))
    raw = pd.read_csv(RAW_CSV_PATH, nrows=14)
    mask = _problem_mask(raw)
    raw_rows = [[(str(v) if pd.notna(v) else "NaN", bool(mask.iloc[i][c])) for c, v in row.items()]
                for i, (_, row) in enumerate(raw.iterrows())]

    flags = {"date_sentinel_flag": "placeholder date (2023-13-01 / 2025-02-30)", "price_missing_flag": "missing price",
             "price_negative_flag": "negative price", "quantity_missing_flag": "missing quantity",
             "product_was_truncated": "truncated product name", "missing_transaction_id": "missing Transaction_ID",
             "customer_missing_flag": "missing Customer_ID", "missing_date_flag": "missing date",
             "bulk_order_flag": "bulk quantity (>100)", "possible_duplicate_flag": "possible duplicate"}
    cnt = _query("SELECT " + ", ".join(f"SUM({k}) AS {k}" for k in flags) + " FROM transactions").iloc[0]
    prob = pd.DataFrame({"problem": [flags[k] for k in flags], "rows": [int(cnt[k]) for k in flags]}).sort_values("rows")
    fig = px.bar(prob, x="rows", y="problem", orientation="h", color_discrete_sequence=[SEQ[4]],
                 title="Rows affected by each problem found in the raw data (a row can have several)")
    fig.update_layout(yaxis_title="", xaxis_title="rows")
    progress_chart = _fig_html(fig, 380)

    with sqlite3.connect(DB_PATH) as conn:
        schema = pd.read_sql_query("PRAGMA table_info(transactions)", conn)[["name", "type"]]
        n_rows = conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0]
        indexes = [r[1] for r in conn.execute("PRAGMA index_list(transactions)").fetchall()]
    sql = ("SELECT Product_Name_clean AS product, COUNT(*) AS transactions,\n"
           "       ROUND(SUM(realized_revenue), 0) AS realized_revenue\n"
           "FROM transactions WHERE Transaction_Status_clean = 'Completed'\n"
           "GROUP BY Product_Name_clean ORDER BY realized_revenue DESC")
    sql_result = _query(sql)
    parquet_kb = os.path.getsize(PARQUET_PATH) // 1024
    raw_kb = os.path.getsize(RAW_CSV_PATH) // 1024
    report_text = open(REPORT_MD_PATH, encoding="utf-8").read() if os.path.exists(REPORT_MD_PATH) else ""
    return render_template("pipeline.html", log=log, steps=log["steps"], raw_cols=list(raw.columns),
                           raw_rows=raw_rows, progress_chart=progress_chart, schema=schema.to_dict("records"),
                           n_rows=n_rows, indexes=indexes, sql=sql, sql_result=sql_result.to_dict("records"),
                           parquet_kb=parquet_kb, raw_kb=raw_kb, report_text=report_text, active="pipe")


if __name__ == "__main__":
    app.run(debug=True, port=5000)
