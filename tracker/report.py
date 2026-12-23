"""SQL reporting queries and terminal formatting for Rupee Rate Tracker."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from pathlib import Path

import duckdb

from tracker.config import DB_PATH, RATES_CSV_PATH
from tracker.load import get_connection


@dataclass(frozen=True)
class WeeklyChangeRow:
    """Weekly change summary for one currency."""

    currency: str
    this_week_date: date
    this_week_rate: Decimal
    last_week_date: date | None
    last_week_rate: Decimal | None
    change_inr: Decimal | None
    change_pct: Decimal | None
    direction: str


@dataclass(frozen=True)
class PeriodExtremesRow:
    """Highest and lowest rates with dates for a currency over a period."""

    currency: str
    high_rate: Decimal
    high_date: date
    low_rate: Decimal
    low_date: date


def classify_direction(change_inr: Decimal | None) -> str:
    """Label rupee direction: rising INR per unit means the rupee weakened."""
    if change_inr is None:
        return "insufficient data"
    if change_inr > 0:
        return "rupee weakened"
    if change_inr < 0:
        return "rupee strengthened"
    return "unchanged"


def get_weekly_changes(conn: duckdb.DuckDBPyConnection) -> list[WeeklyChangeRow]:
    """Compute weekly change per currency using SQL.

    Weekly change = last rate this week minus last rate last week.
    """
    rows = conn.execute(
        """
        WITH anchor AS (
            SELECT DATE_TRUNC('week', MAX(rate_date))::DATE AS this_week_start
            FROM rates
        ),
        this_week AS (
            SELECT
                r.currency,
                r.rate_date AS this_week_date,
                r.inr_per_unit AS this_week_rate,
                ROW_NUMBER() OVER (PARTITION BY r.currency ORDER BY r.rate_date DESC) AS rn
            FROM rates r
            CROSS JOIN anchor a
            WHERE DATE_TRUNC('week', r.rate_date)::DATE = a.this_week_start
        ),
        last_week AS (
            SELECT
                r.currency,
                r.rate_date AS last_week_date,
                r.inr_per_unit AS last_week_rate,
                ROW_NUMBER() OVER (PARTITION BY r.currency ORDER BY r.rate_date DESC) AS rn
            FROM rates r
            CROSS JOIN anchor a
            WHERE DATE_TRUNC('week', r.rate_date)::DATE = (a.this_week_start - INTERVAL '7 days')::DATE
        )
        SELECT
            tw.currency,
            tw.this_week_date,
            tw.this_week_rate,
            lw.last_week_date,
            lw.last_week_rate
        FROM this_week tw
        LEFT JOIN last_week lw
          ON tw.currency = lw.currency AND lw.rn = 1
        WHERE tw.rn = 1
        ORDER BY tw.currency
        """
    ).fetchall()

    results: list[WeeklyChangeRow] = []
    for currency, tw_date, tw_rate, lw_date, lw_rate in rows:
        tw_dec = Decimal(str(tw_rate))
        lw_dec = Decimal(str(lw_rate)) if lw_rate is not None else None
        if lw_dec is not None and lw_dec > 0:
            change_inr = (tw_dec - lw_dec).quantize(Decimal("0.00001"))
            change_pct = ((change_inr / lw_dec) * Decimal("100")).quantize(Decimal("0.01"))
        else:
            change_inr = None
            change_pct = None

        results.append(
            WeeklyChangeRow(
                currency=currency,
                this_week_date=tw_date,
                this_week_rate=tw_dec,
                last_week_date=lw_date,
                last_week_rate=lw_dec,
                change_inr=change_inr,
                change_pct=change_pct,
                direction=classify_direction(change_inr),
            )
        )
    return results


def get_period_extremes(
    conn: duckdb.DuckDBPyConnection,
    days: int | None = None,
) -> list[PeriodExtremesRow]:
    """Return high and low rates with dates per currency.

    If days is provided, filters to the last `days` calendar days relative to MAX(rate_date).
    """
    if days is not None:
        where_clause = f"WHERE r.rate_date >= (SELECT MAX(rate_date) FROM rates) - INTERVAL '{int(days)} days'"
    else:
        where_clause = ""

    rows = conn.execute(
        f"""
        WITH scoped AS (
            SELECT r.currency, r.rate_date, r.inr_per_unit
            FROM rates r
            {where_clause}
        ),
        highs AS (
            SELECT
                currency,
                inr_per_unit AS high_rate,
                rate_date AS high_date,
                ROW_NUMBER() OVER (PARTITION BY currency ORDER BY inr_per_unit DESC, rate_date DESC) AS rn
            FROM scoped
        ),
        lows AS (
            SELECT
                currency,
                inr_per_unit AS low_rate,
                rate_date AS low_date,
                ROW_NUMBER() OVER (PARTITION BY currency ORDER BY inr_per_unit ASC, rate_date DESC) AS rn
            FROM scoped
        )
        SELECT
            h.currency,
            h.high_rate,
            h.high_date,
            l.low_rate,
            l.low_date
        FROM highs h
        JOIN lows l
          ON h.currency = l.currency
        WHERE h.rn = 1 AND l.rn = 1
        ORDER BY h.currency
        """
    ).fetchall()

    return [
        PeriodExtremesRow(
            currency=currency,
            high_rate=Decimal(str(high_rate)),
            high_date=high_date,
            low_rate=Decimal(str(low_rate)),
            low_date=low_date,
        )
        for currency, high_rate, high_date, low_rate, low_date in rows
    ]


def format_report(conn: duckdb.DuckDBPyConnection) -> str:
    """Render the full SQL report as human-readable text."""
    latest = conn.execute("SELECT MIN(rate_date), MAX(rate_date), COUNT(*) FROM rates").fetchone()
    min_date, max_date, total_rows = latest
    if not total_rows:
        return "No exchange rate data stored yet. Run `python -m tracker run` first."

    weekly = get_weekly_changes(conn)
    last_30 = get_period_extremes(conn, days=30)
    all_time = get_period_extremes(conn, days=None)

    lines: list[str] = [
        "=== RUPEE RATE TRACKER REPORT ===",
        f"Stored range: {min_date.isoformat()} to {max_date.isoformat()} ({total_rows} rows)",
        "Source: European Central Bank via Frankfurter",
        "",
        "--- Weekly Change (vs. Previous Week) ---",
    ]

    for row in weekly:
        if row.change_inr is not None and row.change_pct is not None and row.last_week_date is not None:
            sign = "+" if row.change_inr > 0 else ""
            lines.append(
                f"{row.currency}/INR: {row.this_week_rate:.5f} ({row.this_week_date.isoformat()}) | "
                f"prev: {row.last_week_rate:.5f} ({row.last_week_date.isoformat()}) | "
                f"change: {sign}{row.change_inr:.5f} INR ({sign}{row.change_pct:.2f}%) -> {row.direction}"
            )
        else:
            lines.append(
                f"{row.currency}/INR: {row.this_week_rate:.5f} ({row.this_week_date.isoformat()}) | "
                f"prev: N/A -> {row.direction}"
            )

    lines.extend(["", "--- High / Low (Last 30 Days) ---"])
    for row in last_30:
        lines.append(
            f"{row.currency}/INR: High {row.high_rate:.5f} ({row.high_date.isoformat()}) | "
            f"Low {row.low_rate:.5f} ({row.low_date.isoformat()})"
        )

    lines.extend(["", "--- High / Low (All Stored Data) ---"])
    for row in all_time:
        lines.append(
            f"{row.currency}/INR: High {row.high_rate:.5f} ({row.high_date.isoformat()}) | "
            f"Low {row.low_rate:.5f} ({row.low_date.isoformat()})"
        )

    return "\n".join(lines)


def generate_report(db_path: Path = DB_PATH, csv_path: Path = RATES_CSV_PATH) -> str:
    """Open the database and return the formatted report."""
    conn = get_connection(db_path=db_path, csv_path=csv_path)
    try:
        return format_report(conn)
    finally:
        conn.close()
