"""On-screen alerts for the transactions pipeline - same pattern as Project 3's rules.py.

Project 3:  harvest_decision() / yield_check()  ->  HarvestDecision / YieldResult  ->  red banner on the page
Project 4:  quality_alerts() / check_transaction() ->  Alert / EntryDecision        ->  banners + pop-up

Every rule has a named threshold, a message that says what happened and an action that says what to do.
Rules read data only through the small repository below (a Protocol, like FarmReadRepository), so
they can be tested without Flask.
"""
import sqlite3
from dataclasses import dataclass, field
from typing import Protocol

import pandas as pd

# ---- thresholds (the "30% yield drop" of this project) ---------------------------------------------
LIMITS = {
    "date_placeholder": 0.20,   # share of rows whose date is a placeholder / unusable
    "missing_price": 0.20,      # share of rows without a usable price
    "negative_price": 0.10,     # share of rows with a negative (invalid) price
    "unspecified_status": 0.10, # share of rows with no transaction status
    "failed": 0.15,             # share of rows with status Failed
    "returns": 0.30,            # returns / (sales + returns), by number of rows
    "realization": 0.60,        # realized (Completed) revenue / gross sales - alert when BELOW this
    "monthly_drop": 0.30,       # month-over-month fall in realized revenue (same 30% as Project 3)
    "bulk_quantity": 100,       # quantity above this = bulk order (see cleaning step 8)
}

LEVELS = {"critical": 0, "warning": 1, "info": 2}


@dataclass(frozen=True)
class Alert:
    code: str
    level: str      # critical | warning | info
    title: str
    message: str
    action: str


class AlertReadRepository(Protocol):
    def summary(self, where: str, params: list) -> dict: ...
    def monthly_revenue(self, where: str, params: list) -> pd.DataFrame: ...
    def price_range(self, product: str) -> tuple[float | None, float | None]: ...
    def min_quantity(self) -> float | None: ...
    def duplicate_exists(self, customer: str, product: str, qty: float, price: float) -> bool: ...


class SqlAlertRepository:
    """Reads the cleaned `transactions` table (and the manual entries) in SQLite."""

    def __init__(self, db_path: str):
        self.db_path = db_path

    def _q(self, sql: str, params=()) -> pd.DataFrame:
        with sqlite3.connect(self.db_path) as conn:
            return pd.read_sql_query(sql, conn, params=params)

    def summary(self, where: str, params: list) -> dict:
        row = self._q(
            "SELECT COUNT(*) n, "
            "COALESCE(SUM(date_status != 'valid'), 0) bad_date, "
            "COALESCE(SUM(date_sentinel_flag), 0) placeholder_date, "
            "COALESCE(SUM(unit_price IS NULL), 0) no_price, "
            "COALESCE(SUM(price_negative_flag), 0) neg_price, "
            "COALESCE(SUM(Transaction_Status_clean = 'Unspecified'), 0) no_status, "
            "COALESCE(SUM(Transaction_Status_clean = 'Failed'), 0) failed, "
            "COALESCE(SUM(quantity_type = 'return'), 0) returns, "
            "COALESCE(SUM(quantity_type = 'sale'), 0) sales, "
            "COALESCE(SUM(gross_sales), 0) gross, COALESCE(SUM(realized_revenue), 0) realized "
            "FROM transactions" + where, params).iloc[0]
        return {k: float(v) for k, v in row.items()}

    def monthly_revenue(self, where: str, params: list) -> pd.DataFrame:
        cond = (where + " AND" if where else " WHERE") + " date_status = 'valid'"
        return self._q("SELECT year_month ym, SUM(realized_revenue) rev, COUNT(*) n "
                       "FROM transactions" + cond + " GROUP BY year_month ORDER BY year_month", params)

    def price_range(self, product: str):
        r = self._q("SELECT MIN(unit_price) lo, MAX(unit_price) hi FROM transactions WHERE Product_Name_clean = ?",
                    (product,)).iloc[0]
        return (None if pd.isna(r.lo) else float(r.lo), None if pd.isna(r.hi) else float(r.hi))

    def min_quantity(self):
        v = self._q("SELECT MIN(quantity_raw) m FROM transactions").iloc[0].m
        return None if pd.isna(v) else float(v)

    def duplicate_exists(self, customer, product, qty, price) -> bool:
        a = self._q("SELECT 1 FROM transactions WHERE Customer_ID = ? AND Product_Name_clean = ? "
                    "AND quantity_raw = ? AND unit_price = ? LIMIT 1", (customer, product, qty, price))
        b = self._q("SELECT 1 FROM manual_transactions WHERE customer = ? AND product = ? "
                    "AND quantity = ? AND price = ? LIMIT 1", (customer, product, qty, price))
        return len(a) > 0 or len(b) > 0


# ---- rule set 1: data-quality / business alerts for the current view -------------------------------
def complete_months(t: pd.DataFrame) -> pd.DataFrame:
    """A month with far fewer rows than usual is incomplete data, not a revenue collapse."""
    return t[t["n"] >= 0.5 * t["n"].median()] if len(t) else t


def quality_alerts(repo: AlertReadRepository, where: str = "", params: list | None = None) -> list[Alert]:
    params = params or []
    s = repo.summary(where, params)
    n = s["n"]
    if n == 0:
        return []
    out: list[Alert] = []

    share = s["placeholder_date"] / n
    if share >= LIMITS["date_placeholder"]:
        out.append(Alert(
            "DATE_PLACEHOLDER", "critical", "Dates are unreliable",
            f"{share:.1%} of these transactions carry a placeholder date (2023-13-01 / 2025-02-30). "
            f"Limit is {LIMITS['date_placeholder']:.0%}.",
            "Do not read the time chart as the whole picture; it uses valid dates only. See cleaning step 5."))

    share = s["no_price"] / n
    if share >= LIMITS["missing_price"]:
        out.append(Alert(
            "MISSING_PRICE", "critical", "Many prices are missing",
            f"{share:.1%} of rows have no usable price (missing or negative), limit {LIMITS['missing_price']:.0%}. "
            "Revenue is calculated from the remaining rows only.",
            "Treat revenue totals as a lower bound; missing prices were not filled with 0 or the mean (step 7)."))

    share = s["neg_price"] / n
    if share >= LIMITS["negative_price"]:
        out.append(Alert(
            "NEGATIVE_PRICE", "warning", "Negative prices found",
            f"{share:.1%} of rows have a negative price, limit {LIMITS['negative_price']:.0%}.",
            "Refunds are recorded as negative quantity, so these prices are errors. Check the source system."))

    share = s["no_status"] / n
    if share >= LIMITS["unspecified_status"]:
        out.append(Alert(
            "STATUS_MISSING", "warning", "Transaction status missing",
            f"{share:.1%} of rows have no status, limit {LIMITS['unspecified_status']:.0%}.",
            "They are not counted as realized revenue because we cannot assume they completed."))

    share = s["failed"] / n
    if share >= LIMITS["failed"]:
        out.append(Alert(
            "FAILED_RATE", "warning", "High failure rate",
            f"{share:.1%} of transactions failed, limit {LIMITS['failed']:.0%}.",
            "Filter Status = Failed and compare products and payment methods."))

    known = s["returns"] + s["sales"]
    if known and s["returns"] / known >= LIMITS["returns"]:
        out.append(Alert(
            "RETURN_RATE", "warning", "High return rate",
            f"{s['returns'] / known:.1%} of transactions with a known quantity are returns, limit {LIMITS['returns']:.0%}.",
            "Check whether negative quantities are real returns or sign errors."))

    if s["gross"] > 0 and s["realized"] / s["gross"] < LIMITS["realization"]:
        out.append(Alert(
            "LOW_REALIZATION", "warning", "Realized revenue is low",
            f"Only {s['realized'] / s['gross']:.1%} of gross sales (${s['gross']:,.0f}) is realized "
            f"(${s['realized']:,.0f}); the alert level is {LIMITS['realization']:.0%}.",
            "Pending, Failed and unspecified transactions are excluded. Look at the status chart."))

    m = complete_months(repo.monthly_revenue(where, params))
    if len(m) >= 2:
        m = m.assign(change=m["rev"].pct_change())
        drops = m[m["change"] <= -LIMITS["monthly_drop"]]
        if len(drops):
            last = drops.iloc[-1]
            prev = m.loc[last.name - 1] if (last.name - 1) in m.index else None
            out.append(Alert(
                "MONTHLY_DROP", "warning", "Revenue drop vs previous month",
                f"Realized revenue fell {-last['change']:.0%} in {last['ym']} vs {prev['ym']} "
                f"(${prev['rev']:,.0f} -> ${last['rev']:,.0f}). {len(drops)} of {len(m) - 1} month-to-month changes "
                f"were drops of {LIMITS['monthly_drop']:.0%} or more.",
                "Open the monthly chart; check that month's failed share, returns and missing prices."))

    return sorted(out, key=lambda a: LEVELS[a.level])


# ---- rule set 2: checks when someone records a new transaction (like harvest_decision) -------------
@dataclass(frozen=True)
class EntryDecision:
    allowed: bool
    reason: str = ""
    alerts: list[Alert] = field(default_factory=list)

    @property
    def alert(self) -> bool:
        return bool(self.alerts)


def check_transaction(repo: AlertReadRepository, product: str, known_products: list[str], qty: float,
                      price: float, status: str, customer: str) -> EntryDecision:
    if product not in known_products:
        return EntryDecision(False, f"unknown product '{product}'.")
    if price != price or price <= 0:
        return EntryDecision(False, "price must be greater than 0. A refund is entered as a negative quantity, "
                                    "never as a negative price (cleaning step 7).")
    if qty != qty or qty == 0 or qty != int(qty):
        return EntryDecision(False, "quantity must be a whole number other than 0 (negative = return).")

    alerts: list[Alert] = []
    lo, hi = repo.price_range(product)
    if hi is not None and price > hi:
        alerts.append(Alert("PRICE_ABOVE_RANGE", "warning", "Unusually high price",
                            f"${price:,.2f} is above the highest {product} price on record (${hi:,.2f}).",
                            "Check for a typing error (extra digit) before relying on this entry."))
    if qty > LIMITS["bulk_quantity"]:
        alerts.append(Alert("BULK_ORDER", "warning", "Bulk order",
                            f"Quantity {int(qty)} is above {LIMITS['bulk_quantity']}, the start of the bulk cluster.",
                            "Confirm the unit (pieces vs cartons) - bulk orders are flagged separately in the data."))
    mq = repo.min_quantity()
    if qty < 0 and mq is not None and qty < mq:
        alerts.append(Alert("LARGE_RETURN", "warning", "Largest return on record",
                            f"Returning {int(-qty)} units is more than any earlier return ({int(-mq)}).",
                            "Verify the original sale before accepting this return."))
    if repo.duplicate_exists(customer, product, qty, round(price, 2)):
        alerts.append(Alert("POSSIBLE_DUPLICATE", "warning", "Possible duplicate",
                            "A transaction with the same customer, product, quantity and price already exists.",
                            "Make sure the same purchase is not entered twice (cleaning step 2 / step 10)."))
    if status == "Failed":
        alerts.append(Alert("FAILED_ENTRY", "info", "Failed transaction",
                            "Status is Failed, so this entry will not count as realized revenue.",
                            "Change the status to Completed if the payment actually went through."))
    return EntryDecision(True, "ok", sorted(alerts, key=lambda a: LEVELS[a.level]))


def print_alerts(alerts: list[Alert]) -> None:
    """CLI output, like the ALERT lines of Project 3's farm.py."""
    if not alerts:
        print("No alerts: every check is within its limit.")
    for a in alerts:
        print(f"[{a.level.upper()}] {a.title}: {a.message}\n          -> {a.action}")


if __name__ == "__main__":
    print_alerts(quality_alerts(SqlAlertRepository("data/transactions.db")))
