## Personal Contributions

**Name:** Beyza Kutanoğlu  
**GitHub:** beyzaktngl

1. I designed and implemented the threshold-based alert and validation module (`alerts.py`). I structured it around named thresholds (`LIMITS`), severity ordering (`LEVELS`), and immutable dataclasses (`Alert`, `EntryDecision`) so every rule clearly states what happened and what action should be taken. To keep the business logic decoupled from Flask and easy to test or reuse, I defined the `AlertReadRepository` protocol and implemented `SqlAlertRepository` over SQLite (`transactions` and `manual_transactions`).

2. I built `quality_alerts()` along with `complete_months()` to evaluate dataset-level quality and revenue health dynamically for the active view and filter selection. The rule set checks placeholder dates, missing prices, negative prices, missing transaction status, failed transaction share, return share, realization ratio (`realized_revenue / gross_sales`), and month-over-month revenue drops (`monthly_drop`). By filtering out incomplete low-row months first, it avoids false revenue-collapse warnings on partial periods.

3. I implemented `check_transaction()` for new transaction entries so invalid submissions—such as unknown products, non-positive prices, or non-integer and zero quantities—are blocked with a clear reason, while risky or unusual valid entries are saved with targeted `Alert` warnings or info messages. These checks cover above-record prices (`PRICE_ABOVE_RANGE`), bulk quantities above `100` (`BULK_ORDER`), record-largest returns (`LARGE_RETURN`), potential duplicates across existing and manual records (`POSSIBLE_DUPLICATE`), and `Failed` status entries (`FAILED_ENTRY`).

4. I implemented `print_alerts()` for clear console reporting and integrated alert checks and transaction validation into `pipeline.py` and `app.py`—including `/transaction` form handling, flashed banners and pop-ups, and dashboard alert display—so console runs and the web dashboard stay consistent.
