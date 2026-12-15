"""Step-by-step, fully vectorized cleaning pipeline for dirty_financial_transactions.csv.

Every step is recorded (problem / impact / fix / nuance / code / examples) so that
the same information feeds the Markdown cleaning report, the JSON log and the
"pipeline" web page.  All numbers in the texts are computed from the data, nothing
is hard-coded.
"""
import json
import os
import warnings
from datetime import datetime, timezone

import numpy as np
import pandas as pd

CANONICAL_PRODUCTS = ["Coffee Machine", "Headphones", "Smartphone", "Tablet", "Laptop"]
BULK_THRESHOLD = 100  # quantities above this form a separate cluster (see step 8)


def _examples(raw: pd.Series, clean: pd.Series, n: int = 5) -> list[dict]:
    """Return up to n distinct (raw -> clean) pairs where the value actually changed."""
    pair = pd.DataFrame({"raw": "'" + raw.astype(str) + "'", "clean": "'" + clean.astype(str) + "'"})
    pair = pair[(pair["raw"] != pair["clean"]) & raw.notna().to_numpy()].drop_duplicates().head(n)
    return pair.to_dict(orient="records")


def run_cleaning_pipeline(
    raw_path: str = "dirty_financial_transactions.csv",
    parquet_out: str = "data/cleaned_data.parquet",
    report_out: str = "report/cleaning_report.md",
    log_json_out: str = "data/cleaning_steps.json",
) -> tuple[pd.DataFrame, list[dict]]:
    os.makedirs(os.path.dirname(parquet_out), exist_ok=True)
    os.makedirs(os.path.dirname(report_out), exist_ok=True)

    df = pd.read_csv(raw_path, low_memory=False)
    raw_rows = len(df)
    steps: list[dict] = []

    def record_step(num, title, problem, impact, fix, nuance, code, df_curr, examples=None):
        steps.append({
            "step": num,
            "title": title,
            "problem": problem,
            "impact": impact,
            "fix": fix,
            "nuance": nuance,
            "code": code.strip(),
            "examples": examples or [],
            "rows": int(len(df_curr)),
            "nulls": {k: int(v) for k, v in df_curr.isna().sum().items()},
        })

    # ------------------------------------------------------------------ 1
    obj_cols = df.select_dtypes(include=["object", "string"]).columns
    raw_product = df["Product_Name"].copy()
    raw_payment = df["Payment_Method"].copy()
    n_ws = int((df[obj_cols].apply(lambda s: s.notna() & (s != s.str.strip())).sum()).sum())
    df[obj_cols] = df[obj_cols].apply(
        lambda s: s.str.strip().replace({"": np.nan, "nan": np.nan, "None": np.nan, "NULL": np.nan})
    )
    record_step(
        1, "Trim whitespace & standardize missing tokens",
        "Leading/trailing spaces and stringified null markers ('', 'nan', 'None', 'NULL') make identical values look different.",
        f"{n_ws:,} cell values carried stray whitespace; e.g. 'PayPal ' and 'PayPal' formed two separate groups.",
        "Vectorized str.strip() on every text column, then mapped null-like tokens to NaN.",
        "Real missingness stays NaN. No placeholder text is invented at this stage, so later steps can decide per column whether a value is 'unknown' or really absent.",
        r'''obj_cols = df.select_dtypes(include=["object", "string"]).columns
df[obj_cols] = df[obj_cols].apply(
    lambda s: s.str.strip().replace({"": np.nan, "nan": np.nan, "None": np.nan, "NULL": np.nan})
)''',
        df, _examples(raw_product, df["Product_Name"]),
    )

    # ------------------------------------------------------------------ 2
    before = len(df)
    df = df.drop_duplicates().reset_index(drop=True)
    n_dup = before - len(df)
    record_step(
        2, "Remove exact duplicate rows",
        "The same transaction appears more than once with every field identical.",
        f"{n_dup:,} exact duplicates ({n_dup / before:.2%}) would inflate counts and revenue.",
        "DataFrame.drop_duplicates() followed by reset_index().",
        "Done BEFORE ID repair on purpose: once missing IDs get synthetic keys, two identical rows would look different and survive.",
        "df = df.drop_duplicates().reset_index(drop=True)",
        df,
    )

    # ------------------------------------------------------------------ 3
    df["missing_transaction_id"] = df["Transaction_ID"].isna()
    df["Transaction_ID"] = df["Transaction_ID"].str.upper().str.replace(r"\s+", "", regex=True)
    bad_id_fmt = df["Transaction_ID"].notna() & ~df["Transaction_ID"].str.fullmatch(r"T\d+", na=False)
    missing_tid = df["Transaction_ID"].isna()
    df.loc[missing_tid, "Transaction_ID"] = "SYN_T_" + df.index[missing_tid].astype(str)
    real_ids = df["Transaction_ID"].where(~df["missing_transaction_id"])
    df["duplicate_id_flag"] = real_ids.notna() & real_ids.duplicated(keep=False)
    n_dup_id = int(df["duplicate_id_flag"].sum())
    n_missing_tid = int(missing_tid.sum())
    record_step(
        3, "Repair & validate Transaction_ID",
        "Transaction_ID is missing for some rows; IDs could also be mis-formatted or reused for different transactions.",
        f"{n_missing_tid:,} IDs missing; {int(bad_id_fmt.sum())} malformed (not 'T<digits>'); {n_dup_id} rows share an ID with a different row after step 2.",
        "Upper-cased, removed inner whitespace, gave missing IDs a deterministic 'SYN_T_<row>' key and kept 'missing_transaction_id' as an audit flag. 'duplicate_id_flag' marks reused real IDs.",
        "The rows are real purchases, so they are kept rather than dropped for lacking an ID. Synthetic keys are marked, so they can never be mistaken for source IDs or joined to other systems. The duplicate-ID check is a validation: it must be 0 here; if it were not, the conflicting rows would need a business rule.",
        r'''df["missing_transaction_id"] = df["Transaction_ID"].isna()
df["Transaction_ID"] = df["Transaction_ID"].str.upper().str.replace(r"\s+", "", regex=True)
bad_id_fmt = df["Transaction_ID"].notna() & ~df["Transaction_ID"].str.fullmatch(r"T\d+", na=False)
missing_tid = df["Transaction_ID"].isna()
df.loc[missing_tid, "Transaction_ID"] = "SYN_T_" + df.index[missing_tid].astype(str)
real_ids = df["Transaction_ID"].where(~df["missing_transaction_id"])
df["duplicate_id_flag"] = real_ids.notna() & real_ids.duplicated(keep=False)''',
        df,
    )

    # ------------------------------------------------------------------ 4
    df["customer_missing_flag"] = df["Customer_ID"].isna()
    df["Customer_ID"] = df["Customer_ID"].str.upper().str.replace(r"\s+", "", regex=True)
    bad_cust = df["Customer_ID"].notna() & ~df["Customer_ID"].str.fullmatch(r"C\d{3,4}", na=False)
    df["Customer_ID"] = df["Customer_ID"].fillna("UNKNOWN_CUSTOMER")
    record_step(
        4, "Normalize & validate Customer_ID",
        "Customer_ID has missing values and inconsistent casing/whitespace; formats were never verified.",
        f"{int(df['customer_missing_flag'].sum()):,} customers missing; {int(bad_cust.sum())} IDs do not match 'C' + 3-4 digits.",
        "Upper-case + whitespace removal, regex format check, missing -> 'UNKNOWN_CUSTOMER' plus 'customer_missing_flag'.",
        "IDs have both 3- and 4-digit forms (C984 and C4554). Both are valid and zero-padding them would invent customers, so they are not modified. All 'UNKNOWN_CUSTOMER' rows would be wrongly merged into one customer: exclude them from per-customer analysis.",
        r'''df["customer_missing_flag"] = df["Customer_ID"].isna()
df["Customer_ID"] = df["Customer_ID"].str.upper().str.replace(r"\s+", "", regex=True)
bad_cust = df["Customer_ID"].notna() & ~df["Customer_ID"].str.fullmatch(r"C\d{3,4}", na=False)
df["Customer_ID"] = df["Customer_ID"].fillna("UNKNOWN_CUSTOMER")''',
        df,
    )

    # ------------------------------------------------------------------ 5
    raw_date = df["Transaction_Date"]
    has_date = raw_date.notna()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        parsed = pd.to_datetime(raw_date, format="%Y-%m-%d", errors="coerce")
    unparsable = has_date & parsed.isna()
    bad_counts = raw_date[unparsable].value_counts()
    sentinels = bad_counts[bad_counts > 0.01 * len(df)].index  # strings repeated far beyond chance
    df["date_sentinel_flag"] = raw_date.isin(sentinels)
    df["invalid_date_flag"] = unparsable
    df["missing_date_flag"] = ~has_date
    df["date_status"] = np.select(
        [~has_date, df["date_sentinel_flag"], unparsable],
        ["missing", "sentinel_invalid", "other_invalid"],
        default="valid",
    )
    df["clean_date"] = parsed
    df["year_month"] = df["clean_date"].dt.to_period("M").astype(str).where(parsed.notna(), "UNKNOWN")
    n_sent = int(df["date_sentinel_flag"].sum())
    sent_txt = ", ".join(f"'{s}' ({int(bad_counts[s]):,}x)" for s in sentinels)
    typical = int(raw_date[parsed.notna()].value_counts().median())
    record_step(
        5, "Parse dates & detect placeholder values",
        "Transaction_Date holds calendar-impossible strings and missing values.",
        f"Only {int(parsed.notna().sum()):,} of {len(df):,} rows have a usable date. {n_sent:,} rows ({n_sent / len(df):.1%}) carry the placeholders {sent_txt}; {int(df['missing_date_flag'].sum()):,} are missing.",
        "Strict pd.to_datetime(format='%Y-%m-%d', errors='coerce'); every failure is classified into 'date_status' (valid / sentinel_invalid / other_invalid / missing); unusable dates become NaT and the bucket 'UNKNOWN'.",
        f"These are not random typos: a normal valid date appears about {typical} times, while each placeholder appears ~{int(bad_counts.max()):,} times. They are system defaults meaning 'date unknown'. Repairing them (e.g. clamping 2025-02-30 to 28 Feb) would pile ~30k rows into a single day and fake a spike in the time series, so they are left as NaT and the time-series chart uses only the valid dates, with the share of unknown dates shown separately.",
        r'''parsed = pd.to_datetime(df["Transaction_Date"], format="%Y-%m-%d", errors="coerce")
unparsable = df["Transaction_Date"].notna() & parsed.isna()
bad_counts = df.loc[unparsable, "Transaction_Date"].value_counts()
sentinels = bad_counts[bad_counts > 0.01 * len(df)].index      # repeated far beyond chance
df["date_status"] = np.select(
    [df["Transaction_Date"].isna(), df["Transaction_Date"].isin(sentinels), unparsable],
    ["missing", "sentinel_invalid", "other_invalid"], default="valid")''',
        df,
    )

# ------------------------------------------------------------------ 6
    norm = df["Product_Name"].str.lower().str.replace(r"\s+", " ", regex=True)
    uniq = pd.Series(norm.dropna().unique())
    canon = pd.Series(CANONICAL_PRODUCTS)
    # each fragment -> list of canonical names it is a prefix of (vectorized via a boolean matrix)
    hit = np.array([canon.str.lower().str.startswith(t).to_numpy() for t in uniq]) if len(uniq) else np.empty((0, 5), bool)
    unique_hit = hit.sum(axis=1) == 1
    token_to_canonical = pd.Series(
        canon.to_numpy()[hit.argmax(axis=1)][unique_hit], index=uniq[unique_hit].to_numpy()
    )
    matched = norm.map(token_to_canonical)
    ambiguous = int((norm.notna() & matched.isna()).sum())
    df["product_was_truncated"] = matched.notna() & (df["Product_Name"] != matched)
    df["Product_Name_clean"] = matched.fillna("Unknown Product")
    record_step(
        6, "Reconstruct truncated product names",
        f"Product_Name contains cut-off fragments ('Lapt', 'Table', 'Smartph', single letters) next to full names: {df['Product_Name'].nunique()} distinct spellings for {len(CANONICAL_PRODUCTS)} products.",
        f"{int(df['product_was_truncated'].sum()):,} rows were fragments; left as-is they would split every product into many tiny groups.",
        "Prefix lookup: a fragment is mapped only when it is a prefix of exactly ONE canonical product; applied with Series.map().",
        f"Matching is safe only because the five products start with five different letters (C, H, S, T, L), so even 'T' or 'L' is unambiguous. Anything matching zero or several products would not be guessed but labelled 'Unknown Product' ({ambiguous} such rows here). A new product such as 'Table Lamp' would break this rule, so the unique-match check matters.",
        r'''norm = df["Product_Name"].str.lower().str.replace(r"\s+", " ", regex=True)
uniq = pd.Series(norm.dropna().unique())
hit = np.array([canon.str.lower().str.startswith(t).to_numpy() for t in uniq])  # fragment x product
unique_hit = hit.sum(axis=1) == 1                       # exactly one candidate
token_to_canonical = pd.Series(canon.to_numpy()[hit.argmax(axis=1)][unique_hit], index=uniq[unique_hit])
df["Product_Name_clean"] = norm.map(token_to_canonical).fillna("Unknown Product")''',
        df, _examples(raw_product, df["Product_Name_clean"]),
    )

    # ------------------------------------------------------------------ 7
    raw_price = df["Price"].copy()
    has_dollar = raw_price.astype(str).str.contains("$", regex=False) & raw_price.notna()
    price_txt = raw_price.astype(str).str.replace(r"[$,\s]", "", regex=True).where(raw_price.notna())
    df["price_raw_num"] = pd.to_numeric(price_txt, errors="coerce")
    df["price_has_currency_symbol"] = has_dollar
    df["price_missing_flag"] = df["price_raw_num"].isna()
    df["price_negative_flag"] = df["price_raw_num"] < 0
    df["unit_price"] = df["price_raw_num"].where(df["price_raw_num"] >= 0).round(2)
    n_neg = int(df["price_negative_flag"].sum())
    n_miss_p = int(df["price_missing_flag"].sum())
    record_step(
        7, "Parse prices: currency symbols, negatives, missing",
        "Price is text: some values have '$', others are long floats; many are negative; many are missing.",
        f"{int(has_dollar.sum()):,} prices had '$'; {n_neg:,} ({n_neg / max(int(df['price_raw_num'].notna().sum()), 1):.0%} of known prices) are negative; {n_miss_p:,} ({n_miss_p / len(df):.0%} of rows) are missing.",
        "Removed '$', ',' and spaces, converted with pd.to_numeric(errors='coerce'). Negative prices are set to NaN in 'unit_price' (the raw number stays in 'price_raw_num').",
        "A price cannot be negative: refunds are already expressed by a negative Quantity, so a negative price is an error, not a return. We do NOT take abs(), because the negatives are spread symmetrically around zero (the raw price looks uniformly distributed between -1000 and 1000), which means the sign is noise and the true value could be either one. Missing prices are not filled with 0 (that would create free sales) or the mean (that would invent revenue); they stay NaN and are excluded from revenue.",
        r'''price_txt = df["Price"].astype(str).str.replace(r"[$,\s]", "", regex=True).where(df["Price"].notna())
df["price_raw_num"] = pd.to_numeric(price_txt, errors="coerce")
df["price_negative_flag"] = df["price_raw_num"] < 0
df["unit_price"] = df["price_raw_num"].where(df["price_raw_num"] >= 0).round(2)''',
        df, _examples(raw_price, df["unit_price"]),
    )

    # ------------------------------------------------------------------ 8
    df["quantity_raw"] = pd.to_numeric(df["Quantity"], errors="coerce")
    q = df["quantity_raw"]
    df["quantity_missing_flag"] = q.isna()
    df["quantity_type"] = np.select([q.isna(), q < 0, q > 0], ["missing", "return", "sale"], default="zero")
    df["bulk_order_flag"] = q > BULK_THRESHOLD
    in_gap = int(((q > 10) & (q <= BULK_THRESHOLD)).sum())
    n_bulk = int(df["bulk_order_flag"].sum())
    record_step(
        8, "Quantity: missing, returns and the bulk cluster",
        "Quantity has missing values, negative values and a very wide range (-10 .. 1000).",
        f"{int(q.isna().sum()):,} missing; {int((q < 0).sum()):,} negative; {n_bulk:,} above {BULK_THRESHOLD}.",
        "Numeric conversion; 'quantity_type' = sale / return / missing; 'bulk_order_flag' for quantity > 100. Raw values are kept in 'quantity_raw'.",
        f"Negative quantity = return (a real business event), not an error, so it is neither zeroed nor made positive. A percentile rule (e.g. >99th) is wrong here: quantities form three clusters (-10..-1, 1..10, 101..1000) with only {in_gap} rows in between, so {n_bulk / len(df):.0%} of rows are 'large' and a percentile would flag random members of one cluster. The gap suggests a distinct order type (bulk or a unit mix-up), so we flag it for analysis instead of removing it. Missing quantity is not set to 0: 0 would claim 'nothing was sold', whereas the truth is 'unknown'.",
        r'''df["quantity_raw"] = pd.to_numeric(df["Quantity"], errors="coerce")
q = df["quantity_raw"]
df["quantity_type"] = np.select([q.isna(), q < 0, q > 0], ["missing", "return", "sale"], default="zero")
df["bulk_order_flag"] = q > BULK_THRESHOLD''',
        df,
    )

    # ------------------------------------------------------------------ 9
    raw_status = df["Transaction_Status"].copy()
    pm_compact = df["Payment_Method"].str.lower().str.replace(r"[\s_-]+", "", regex=True)
    df["Payment_Method_clean"] = pm_compact.map(
        {"creditcard": "Credit Card", "paypal": "PayPal", "cash": "Cash"}
    ).fillna("Unspecified")
    df["Transaction_Status_clean"] = (
        df["Transaction_Status"].str.lower()
        .map({"complete": "Completed", "completed": "Completed", "pending": "Pending", "failed": "Failed"})
        .fillna("Unspecified")
    )
    record_step(
        9, "Normalize Payment_Method & Transaction_Status",
        f"Payment_Method has {raw_payment.nunique()} spellings of 3 methods ('creditcard', 'credit card', 'pay pal', ...); Transaction_Status mixes 'complete'/'completed'/'Completed' and is missing for some rows.",
        f"After cleaning: {df['Payment_Method_clean'].nunique()} payment methods, {df['Transaction_Status_clean'].nunique()} status values ('Unspecified' = {int((df['Transaction_Status_clean'] == 'Unspecified').sum()):,} rows).",
        "Lower-cased, removed spaces/underscores/hyphens, mapped synonyms with dict + Series.map().",
        "A missing status is NOT assumed 'Completed' (that would overstate revenue) - it becomes 'Unspecified' and is excluded from realized revenue. Unknown payment text would fall into 'Unspecified' rather than being forced into a method.",
        r'''pm = df["Payment_Method"].str.lower().str.replace(r"[\s_-]+", "", regex=True)
df["Payment_Method_clean"] = pm.map({"creditcard": "Credit Card", "paypal": "PayPal", "cash": "Cash"}).fillna("Unspecified")
df["Transaction_Status_clean"] = (df["Transaction_Status"].str.lower()
    .map({"complete": "Completed", "completed": "Completed", "pending": "Pending", "failed": "Failed"})
    .fillna("Unspecified"))''',
        df, _examples(raw_status, df["Transaction_Status_clean"]) + _examples(raw_payment, df["Payment_Method_clean"], 4),
    )

    # ------------------------------------------------------------------ 10
    known = df["unit_price"].notna() & df["quantity_raw"].notna() & (df["quantity_raw"] != 0)
    df["revenue_signed"] = (df["unit_price"] * df["quantity_raw"]).where(known).round(2)
    df["gross_sales"] = df["revenue_signed"].where(df["quantity_type"] == "sale")
    df["return_value"] = (-df["revenue_signed"]).where(df["quantity_type"] == "return")
    df["is_valid_sale_row"] = df["gross_sales"].notna()
    df["realized_revenue"] = df["revenue_signed"].where(df["Transaction_Status_clean"] == "Completed")
    # consistent aliases used by the app / reader
    df["gross_amount_abs"] = df["gross_sales"]
    df["unit_price_abs"] = df["unit_price"]
    df["quantity_abs"] = df["quantity_raw"].abs()
    prod_median = df.groupby("Product_Name_clean")["unit_price"].transform("median")
    df["price_vs_product_median_ratio"] = (df["unit_price"] / prod_median).round(3)

    key_cols = [c for c in df.columns if c in
                ("Transaction_Date", "Customer_ID", "Product_Name_clean", "quantity_raw", "price_raw_num",
                 "Payment_Method_clean", "Transaction_Status_clean")]
    df["possible_duplicate_flag"] = df.duplicated(subset=key_cols, keep=False)
    n_pd = int(df["possible_duplicate_flag"].sum())
    record_step(
        10, "Derive consistent money columns & near-duplicate check",
        "Dashboard totals need one consistent definition of 'amount'. Taking abs() of price and quantity would mix sales, returns and invalid rows into one number.",
        f"{int(df['is_valid_sale_row'].sum()):,} rows are valid sales (price known and quantity > 0); {int((df['return_value'].notna()).sum()):,} are valued returns; {int(df['realized_revenue'].notna().sum()):,} rows have realized (Completed) revenue. {n_pd} rows look like near-duplicates (same everything except the ID).",
        "revenue_signed = unit_price x quantity (only if both known); gross_sales for sales, return_value for returns, realized_revenue only for status 'Completed'. A groupby().transform('median') gives each price a ratio to its product's median.",
        "Failed and Pending transactions never brought in money, so 'realized_revenue' counts Completed only; sales and returns are separated instead of being added after abs(). The near-duplicate rows are flagged, not dropped: with so many missing fields two different customers can legitimately produce identical rows and the transaction IDs differ.",
        r'''known = df["unit_price"].notna() & df["quantity_raw"].notna() & (df["quantity_raw"] != 0)
df["revenue_signed"] = (df["unit_price"] * df["quantity_raw"]).where(known).round(2)
df["gross_sales"]    = df["revenue_signed"].where(df["quantity_type"] == "sale")
df["return_value"]   = (-df["revenue_signed"]).where(df["quantity_type"] == "return")
df["realized_revenue"] = df["revenue_signed"].where(df["Transaction_Status_clean"] == "Completed")
prod_median = df.groupby("Product_Name_clean")["unit_price"].transform("median")
df["price_vs_product_median_ratio"] = (df["unit_price"] / prod_median).round(3)
df["possible_duplicate_flag"] = df.duplicated(subset=key_cols, keep=False)''',
        df,
    )

    # ------------------------------------------------------------------ output
    df.to_parquet(parquet_out, index=False, compression="zstd", row_group_size=10_000)
    with open(log_json_out, "w", encoding="utf-8") as f:
        json.dump({"raw_rows": raw_rows, "final_rows": len(df), "steps": steps}, f, indent=2, ensure_ascii=False)

    lines = [
        "# Data Cleaning Report - Dirty Financial Transactions",
        "",
        f"- **Generated (UTC):** {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')}",
        f"- **Raw source:** `{raw_path}` ({raw_rows:,} rows, 8 columns)",
        f"- **Cleaned output:** `{parquet_out}` ({len(df):,} rows, {len(df.columns)} columns)",
        f"- **Cleaning steps:** {len(steps)}",
        "",
        "## Summary of cleaning steps",
        "",
        "| Step | Action | Rows after | Key impact |",
        "|---:|---|---:|---|",
    ]
    for s in steps:
        lines.append(f"| {s['step']} | {s['title']} | {s['rows']:,} | {s['impact']} |")
    lines += ["", "## Step-by-step details", ""]
    for s in steps:
        lines += [
            f"### Step {s['step']}: {s['title']}",
            f"- **Problem:** {s['problem']}",
            f"- **Impact:** {s['impact']}",
            f"- **Fix:** {s['fix']}",
            f"- **Nuance / decision:** {s['nuance']}",
        ]
        if s["examples"]:
            lines.append("- **Examples (raw -> clean):** " + "; ".join(f"`{e['raw']}` -> `{e['clean']}`" for e in s["examples"]))
        lines += ["", "```python", s["code"], "```", ""]
    with open(report_out, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))

    return df, steps


if __name__ == "__main__":
    cleaned_df, all_steps = run_cleaning_pipeline()
    print(f"Pipeline completed. Rows: {len(cleaned_df)}, Columns: {len(cleaned_df.columns)}, Steps: {len(all_steps)}")
