## Personal Contributions

**Name:** Efe Göğtepe  
**GitHub:** gogtepeefe343

1. I built the foundation of the data cleaning module (`cleaner.py`) around `run_cleaning_pipeline()`, which reads `dirty_financial_transactions.csv` and applies fully vectorized pandas steps. Every step is logged through a `record_step()` helper that stores the problem, impact, fix, nuance, code snippet, remaining row count and per-column null counts, while `_examples()` collects real raw → clean value pairs. Because every number in these texts is computed from the data rather than hard-coded, the same log is written to `data/cleaning_steps.json` and shown on the `/pipeline` page and in the cleaning report.

2. I implemented the first text-level cleaning steps: trimming whitespace on every text column and mapping null-like tokens (`''`, `'nan'`, `'None'`, `'NULL'`) to `NaN`, which fixed 14,411 cell values (for example, `'PayPal '` and `'PayPal'` had formed two separate groups), and then removing 994 exact duplicate rows (0.99%). I deliberately run deduplication before ID repair, so synthetic keys cannot make identical rows look different and slip through.

3. I implemented repair and validation for `Transaction_ID` and `Customer_ID`. The 4,966 missing transaction IDs receive a deterministic `SYN_T_<row>` key together with a `missing_transaction_id` audit flag, and `duplicate_id_flag` verifies that no real ID is reused. Customer IDs are upper-cased, regex-validated against `C` + 3–4 digits, and the 4,830 missing ones become `UNKNOWN_CUSTOMER` with `customer_missing_flag`. Rows are kept rather than dropped, and valid 3- and 4-digit IDs are not zero-padded, so no customers are invented.

4. I implemented strict date parsing (`format="%Y-%m-%d"`, `errors="coerce"`) with automatic placeholder detection: unparsable strings that repeat in more than 1% of rows are treated as system sentinels rather than typos. This identified `2023-13-01` and `2025-02-30` in 62,745 rows (63.4%). Each row gets a `date_status` (`valid` / `sentinel_invalid` / `other_invalid` / `missing`) plus `clean_date` and `year_month`, and placeholders are left as `NaT` instead of being "repaired", which would have piled thousands of rows onto a single day and faked a spike in the time series.

5. I added the raw dataset (`dirty_financial_transactions.csv`, 100,000 rows × 8 columns) to the repository so the whole pipeline can be reproduced from a fresh clone, and committed the bundled `static/plotly.min.js` that `templates/base.html` loads, so the dashboard charts render offline without depending on a CDN.
