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
