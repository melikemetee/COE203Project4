# Data Cleaning Report - Dirty Financial Transactions

- **Generated (UTC):** 2026-12-13 18:23:37
- **Raw source:** `dirty_financial_transactions.csv` (100,000 rows, 8 columns)
- **Cleaned output:** `data/cleaned_data.parquet` (99,006 rows, 40 columns)
- **Cleaning steps:** 10

## Summary of cleaning steps

| Step | Action | Rows after | Key impact |
|---:|---|---:|---|
| 1 | Trim whitespace & standardize missing tokens | 100,000 | 14,411 cell values carried stray whitespace; e.g. 'PayPal ' and 'PayPal' formed two separate groups. |
| 2 | Remove exact duplicate rows | 99,006 | 994 exact duplicates (0.99%) would inflate counts and revenue. |
| 3 | Repair & validate Transaction_ID | 99,006 | 4,966 IDs missing; 0 malformed (not 'T<digits>'); 0 rows share an ID with a different row after step 2. |
| 4 | Normalize & validate Customer_ID | 99,006 | 4,830 customers missing; 0 IDs do not match 'C' + 3-4 digits. |
| 5 | Parse dates & detect placeholder values | 99,006 | Only 31,440 of 99,006 rows have a usable date. 62,745 rows (63.4%) carry the placeholders '2023-13-01' (31,512x), '2025-02-30' (31,233x); 4,821 are missing. |
| 6 | Reconstruct truncated product names | 99,006 | 8,763 rows were fragments; left as-is they would split every product into many tiny groups. |
| 7 | Parse prices: currency symbols, negatives, missing | 99,006 | 6,575 prices had '$'; 32,876 (50% of known prices) are negative; 33,131 (33% of rows) are missing. |
| 8 | Quantity: missing, returns and the bulk cluster | 99,006 | 4,972 missing; 31,310 negative; 31,569 above 100. |
| 9 | Normalize Payment_Method & Transaction_Status | 99,006 | After cleaning: 3 payment methods, 4 status values ('Unspecified' = 16,521 rows). |
| 10 | Derive consistent money columns & near-duplicate check | 99,006 | 20,805 rows are valid sales (price known and quantity > 0); 10,541 are valued returns; 15,587 rows have realized (Completed) revenue. 243 rows look like near-duplicates (same everything except the ID). |

## Step-by-step details

### Step 1: Trim whitespace & standardize missing tokens
- **Problem:** Leading/trailing spaces and stringified null markers ('', 'nan', 'None', 'NULL') make identical values look different.
- **Impact:** 14,411 cell values carried stray whitespace; e.g. 'PayPal ' and 'PayPal' formed two separate groups.
- **Fix:** Vectorized str.strip() on every text column, then mapped null-like tokens to NaN.
- **Nuance / decision:** Real missingness stays NaN. No placeholder text is invented at this stage, so later steps can decide per column whether a value is 'unknown' or really absent.
- **Examples (raw -> clean):** `'Coffee '` -> `'Coffee'`

```python
obj_cols = df.select_dtypes(include=["object", "string"]).columns
df[obj_cols] = df[obj_cols].apply(
    lambda s: s.str.strip().replace({"": np.nan, "nan": np.nan, "None": np.nan, "NULL": np.nan})
)
```

### Step 2: Remove exact duplicate rows
- **Problem:** The same transaction appears more than once with every field identical.
- **Impact:** 994 exact duplicates (0.99%) would inflate counts and revenue.
- **Fix:** DataFrame.drop_duplicates() followed by reset_index().
- **Nuance / decision:** Done BEFORE ID repair on purpose: once missing IDs get synthetic keys, two identical rows would look different and survive.

```python
df = df.drop_duplicates().reset_index(drop=True)
```

### Step 3: Repair & validate Transaction_ID
- **Problem:** Transaction_ID is missing for some rows; IDs could also be mis-formatted or reused for different transactions.
- **Impact:** 4,966 IDs missing; 0 malformed (not 'T<digits>'); 0 rows share an ID with a different row after step 2.
- **Fix:** Upper-cased, removed inner whitespace, gave missing IDs a deterministic 'SYN_T_<row>' key and kept 'missing_transaction_id' as an audit flag. 'duplicate_id_flag' marks reused real IDs.
- **Nuance / decision:** The rows are real purchases, so they are kept rather than dropped for lacking an ID. Synthetic keys are marked, so they can never be mistaken for source IDs or joined to other systems. The duplicate-ID check is a validation: it must be 0 here; if it were not, the conflicting rows would need a business rule.

```python
df["missing_transaction_id"] = df["Transaction_ID"].isna()
df["Transaction_ID"] = df["Transaction_ID"].str.upper().str.replace(r"\s+", "", regex=True)
bad_id_fmt = df["Transaction_ID"].notna() & ~df["Transaction_ID"].str.fullmatch(r"T\d+", na=False)
missing_tid = df["Transaction_ID"].isna()
df.loc[missing_tid, "Transaction_ID"] = "SYN_T_" + df.index[missing_tid].astype(str)
real_ids = df["Transaction_ID"].where(~df["missing_transaction_id"])
df["duplicate_id_flag"] = real_ids.notna() & real_ids.duplicated(keep=False)
```

### Step 4: Normalize & validate Customer_ID
- **Problem:** Customer_ID has missing values and inconsistent casing/whitespace; formats were never verified.
- **Impact:** 4,830 customers missing; 0 IDs do not match 'C' + 3-4 digits.
- **Fix:** Upper-case + whitespace removal, regex format check, missing -> 'UNKNOWN_CUSTOMER' plus 'customer_missing_flag'.
- **Nuance / decision:** IDs have both 3- and 4-digit forms (C984 and C4554). Both are valid and zero-padding them would invent customers, so they are not modified. All 'UNKNOWN_CUSTOMER' rows would be wrongly merged into one customer: exclude them from per-customer analysis.

```python
df["customer_missing_flag"] = df["Customer_ID"].isna()
df["Customer_ID"] = df["Customer_ID"].str.upper().str.replace(r"\s+", "", regex=True)
bad_cust = df["Customer_ID"].notna() & ~df["Customer_ID"].str.fullmatch(r"C\d{3,4}", na=False)
df["Customer_ID"] = df["Customer_ID"].fillna("UNKNOWN_CUSTOMER")
```

### Step 5: Parse dates & detect placeholder values
- **Problem:** Transaction_Date holds calendar-impossible strings and missing values.
- **Impact:** Only 31,440 of 99,006 rows have a usable date. 62,745 rows (63.4%) carry the placeholders '2023-13-01' (31,512x), '2025-02-30' (31,233x); 4,821 are missing.
- **Fix:** Strict pd.to_datetime(format='%Y-%m-%d', errors='coerce'); every failure is classified into 'date_status' (valid / sentinel_invalid / other_invalid / missing); unusable dates become NaT and the bucket 'UNKNOWN'.
- **Nuance / decision:** These are not random typos: a normal valid date appears about 17 times, while each placeholder appears ~31,512 times. They are system defaults meaning 'date unknown'. Repairing them (e.g. clamping 2025-02-30 to 28 Feb) would pile ~30k rows into a single day and fake a spike in the time series, so they are left as NaT and the time-series chart uses only the valid dates, with the share of unknown dates shown separately.

```python
parsed = pd.to_datetime(df["Transaction_Date"], format="%Y-%m-%d", errors="coerce")
unparsable = df["Transaction_Date"].notna() & parsed.isna()
bad_counts = df.loc[unparsable, "Transaction_Date"].value_counts()
sentinels = bad_counts[bad_counts > 0.01 * len(df)].index      # repeated far beyond chance
df["date_status"] = np.select(
    [df["Transaction_Date"].isna(), df["Transaction_Date"].isin(sentinels), unparsable],
    ["missing", "sentinel_invalid", "other_invalid"], default="valid")
```

### Step 6: Reconstruct truncated product names
- **Problem:** Product_Name contains cut-off fragments ('Lapt', 'Table', 'Smartph', single letters) next to full names: 45 distinct spellings for 5 products.
- **Impact:** 8,763 rows were fragments; left as-is they would split every product into many tiny groups.
- **Fix:** Prefix lookup: a fragment is mapped only when it is a prefix of exactly ONE canonical product; applied with Series.map().
- **Nuance / decision:** Matching is safe only because the five products start with five different letters (C, H, S, T, L), so even 'T' or 'L' is unambiguous. Anything matching zero or several products would not be guessed but labelled 'Unknown Product' (0 such rows here). A new product such as 'Table Lamp' would break this rule, so the unique-match check matters.
- **Examples (raw -> clean):** `'Coffee '` -> `'Coffee Machine'`; `'Tab'` -> `'Tablet'`; `'Coffee Ma'` -> `'Coffee Machine'`; `'Cof'` -> `'Coffee Machine'`; `'Smar'` -> `'Smartphone'`

```python
norm = df["Product_Name"].str.lower().str.replace(r"\s+", " ", regex=True)
uniq = pd.Series(norm.dropna().unique())
hit = np.array([canon.str.lower().str.startswith(t).to_numpy() for t in uniq])  # fragment x product
unique_hit = hit.sum(axis=1) == 1                       # exactly one candidate
token_to_canonical = pd.Series(canon.to_numpy()[hit.argmax(axis=1)][unique_hit], index=uniq[unique_hit])
df["Product_Name_clean"] = norm.map(token_to_canonical).fillna("Unknown Product")
```

### Step 7: Parse prices: currency symbols, negatives, missing
- **Problem:** Price is text: some values have '$', others are long floats; many are negative; many are missing.
- **Impact:** 6,575 prices had '$'; 32,876 (50% of known prices) are negative; 33,131 (33% of rows) are missing.
- **Fix:** Removed '$', ',' and spaces, converted with pd.to_numeric(errors='coerce'). Negative prices are set to NaN in 'unit_price' (the raw number stays in 'price_raw_num').
- **Nuance / decision:** A price cannot be negative: refunds are already expressed by a negative Quantity, so a negative price is an error, not a return. We do NOT take abs(), because the negatives are spread symmetrically around zero (the raw price looks uniformly distributed between -1000 and 1000), which means the sign is noise and the true value could be either one. Missing prices are not filled with 0 (that would create free sales) or the mean (that would invent revenue); they stay NaN and are excluded from revenue.
- **Examples (raw -> clean):** `'$420.21'` -> `'420.21'`; `'-445.34202525395585'` -> `nan`; `'810.9930123946459'` -> `'810.99'`; `'868.6083413217348'` -> `'868.61'`; `'-763.1224490039416'` -> `nan`

```python
price_txt = df["Price"].astype(str).str.replace(r"[$,\s]", "", regex=True).where(df["Price"].notna())
df["price_raw_num"] = pd.to_numeric(price_txt, errors="coerce")
df["price_negative_flag"] = df["price_raw_num"] < 0
df["unit_price"] = df["price_raw_num"].where(df["price_raw_num"] >= 0).round(2)
```

### Step 8: Quantity: missing, returns and the bulk cluster
- **Problem:** Quantity has missing values, negative values and a very wide range (-10 .. 1000).
- **Impact:** 4,972 missing; 31,310 negative; 31,569 above 100.
- **Fix:** Numeric conversion; 'quantity_type' = sale / return / missing; 'bulk_order_flag' for quantity > 100. Raw values are kept in 'quantity_raw'.
- **Nuance / decision:** Negative quantity = return (a real business event), not an error, so it is neither zeroed nor made positive. A percentile rule (e.g. >99th) is wrong here: quantities form three clusters (-10..-1, 1..10, 101..1000) with only 35 rows in between, so 32% of rows are 'large' and a percentile would flag random members of one cluster. The gap suggests a distinct order type (bulk or a unit mix-up), so we flag it for analysis instead of removing it. Missing quantity is not set to 0: 0 would claim 'nothing was sold', whereas the truth is 'unknown'.

```python
df["quantity_raw"] = pd.to_numeric(df["Quantity"], errors="coerce")
q = df["quantity_raw"]
df["quantity_type"] = np.select([q.isna(), q < 0, q > 0], ["missing", "return", "sale"], default="zero")
df["bulk_order_flag"] = q > BULK_THRESHOLD
```

### Step 9: Normalize Payment_Method & Transaction_Status
- **Problem:** Payment_Method has 7 spellings of 3 methods ('creditcard', 'credit card', 'pay pal', ...); Transaction_Status mixes 'complete'/'completed'/'Completed' and is missing for some rows.
- **Impact:** After cleaning: 3 payment methods, 4 status values ('Unspecified' = 16,521 rows).
- **Fix:** Lower-cased, removed spaces/underscores/hyphens, mapped synonyms with dict + Series.map().
- **Nuance / decision:** A missing status is NOT assumed 'Completed' (that would overstate revenue) - it becomes 'Unspecified' and is excluded from realized revenue. Unknown payment text would fall into 'Unspecified' rather than being forced into a method.
- **Examples (raw -> clean):** `'completed'` -> `'Completed'`; `'complete'` -> `'Completed'`; `'pay pal'` -> `'PayPal'`; `'creditcard'` -> `'Credit Card'`; `'credit card'` -> `'Credit Card'`; `'PayPal '` -> `'PayPal'`

```python
pm = df["Payment_Method"].str.lower().str.replace(r"[\s_-]+", "", regex=True)
df["Payment_Method_clean"] = pm.map({"creditcard": "Credit Card", "paypal": "PayPal", "cash": "Cash"}).fillna("Unspecified")
df["Transaction_Status_clean"] = (df["Transaction_Status"].str.lower()
    .map({"complete": "Completed", "completed": "Completed", "pending": "Pending", "failed": "Failed"})
    .fillna("Unspecified"))
```

### Step 10: Derive consistent money columns & near-duplicate check
- **Problem:** Dashboard totals need one consistent definition of 'amount'. Taking abs() of price and quantity would mix sales, returns and invalid rows into one number.
- **Impact:** 20,805 rows are valid sales (price known and quantity > 0); 10,541 are valued returns; 15,587 rows have realized (Completed) revenue. 243 rows look like near-duplicates (same everything except the ID).
- **Fix:** revenue_signed = unit_price x quantity (only if both known); gross_sales for sales, return_value for returns, realized_revenue only for status 'Completed'. A groupby().transform('median') gives each price a ratio to its product's median.
- **Nuance / decision:** Failed and Pending transactions never brought in money, so 'realized_revenue' counts Completed only; sales and returns are separated instead of being added after abs(). The near-duplicate rows are flagged, not dropped: with so many missing fields two different customers can legitimately produce identical rows and the transaction IDs differ.

```python
known = df["unit_price"].notna() & df["quantity_raw"].notna() & (df["quantity_raw"] != 0)
df["revenue_signed"] = (df["unit_price"] * df["quantity_raw"]).where(known).round(2)
df["gross_sales"]    = df["revenue_signed"].where(df["quantity_type"] == "sale")
df["return_value"]   = (-df["revenue_signed"]).where(df["quantity_type"] == "return")
df["realized_revenue"] = df["revenue_signed"].where(df["Transaction_Status_clean"] == "Completed")
prod_median = df.groupby("Product_Name_clean")["unit_price"].transform("median")
df["price_vs_product_median_ratio"] = (df["unit_price"] / prod_median).round(3)
df["possible_duplicate_flag"] = df.duplicated(subset=key_cols, keep=False)
```
