# Project 4 - Messy data -> cleaning -> database -> dashboard

Data set: `dirty_financial_transactions.csv` (100,000 rows, 8 columns, deliberately messy retail transactions).

## Run
```bash
pip install -r requirements.txt
python pipeline.py        # clean -> Parquet -> SQLite -> matplotlib figures (+ report/cleaning_report.md)
python app.py             # dashboard: http://127.0.0.1:5000   pipeline page: http://127.0.0.1:5000/pipeline
python reader_parquet.py  # BONUS: separate script, reads only the needed columns/rows from the Parquet file
```

## Files
| File | Role |
|---|---|
| `cleaner.py` | 10 vectorized pandas cleaning steps; writes Parquet, `report/cleaning_report.md`, `data/cleaning_steps.json` |
| `db_loader.py` | loads the Parquet file into SQLite (`data/transactions.db`, table `transactions`, indexes) |
| `plots.py` | static matplotlib figures (incl. hexbin) |
| `app.py`, `templates/` | Flask dashboard (Plotly + matplotlib) that queries SQLite with SQL; `/pipeline` = bonus page |
| `alerts.py` | on-screen alerts (same pattern as Project 3's `rules.py`): thresholds, `Alert` objects, `quality_alerts()` and `check_transaction()` |
| `reader_parquet.py` | bonus: column pruning + predicate push-down on the Parquet file, with a timing/memory comparison |
| `report/cleaning_report.md` | the cleaning report (every problem, fix and decision) |

## Alerts (from Project 3)
Like Project 3 (harvest blocked / 30% yield-drop alert), a condition that is met shows a warning on screen:
* **Dashboard banners + pop-up** - red (critical), orange (warning), blue (info), green (ok). Computed for the current filter, e.g. placeholder dates >= 20%, missing prices >= 20%, failure rate >= 15%, return rate >= 30%, realized/gross < 60%, **monthly revenue drop >= 30%**. All limits are in `alerts.py` (`LIMITS`) and listed on the page under "Alert rules and limits".
* **Record a new transaction** form - invalid input is **blocked** (negative price, quantity 0); odd input is saved with an **ALERT** (price above the highest on record, bulk quantity, record-size return, possible duplicate). Saved in the table `manual_transactions`.
* **Console** - `python pipeline.py` and `python alerts.py` print the same alerts.

## Cleaning decisions in one glance
* Placeholder dates (`2023-13-01`, `2025-02-30`, 63% of rows) are **not repaired** - they would fake a spike; the time chart uses valid dates only.
* Negative price = invalid (refunds are negative *quantity*), set to NaN, **no abs()**.
* Negative quantity = return; missing quantity/price are **not** filled with 0 or the mean.
* Quantity forms three clusters (-10..-1, 1..10, 101..1000): flagged as `bulk_order_flag`, not a percentile outlier.
* Missing status is not assumed "Completed"; `realized_revenue` counts Completed transactions only.
* Truncated product names are rebuilt only if the fragment is a prefix of exactly one product.
