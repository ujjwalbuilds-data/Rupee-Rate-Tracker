"""DuckDB storage, CSV export/rebuild, and run logging."""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import duckdb

from tracker.config import DB_PATH, RATES_CSV_PATH, RUN_LOG_PATH
from tracker.validate import ValidatedRate

RATES_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS rates (
    rate_date DATE NOT NULL,
    currency VARCHAR NOT NULL,
    inr_per_unit DECIMAL(12,5) NOT NULL CHECK (inr_per_unit > 0),
    source VARCHAR NOT NULL,
    fetched_at TIMESTAMP NOT NULL,
    PRIMARY KEY (rate_date, currency)
)
"""

RATES_CSV_HEADERS = ["rate_date", "currency", "inr_per_unit", "source", "fetched_at"]
RUN_LOG_HEADERS = [
    "started_at",
    "finished_at",
    "status",
    "rows_received",
    "rows_inserted",
    "rows_updated",
    "rows_rejected",
    "error_message",
]


@dataclass
class RunStats:
    """Metadata recorded for every pipeline run."""

    started_at: datetime
    finished_at: datetime
    status: str
    rows_received: int = 0
    rows_inserted: int = 0
    rows_updated: int = 0
    rows_rejected: int = 0
    error_message: str = ""


def _rebuild_from_csv(conn: duckdb.DuckDBPyConnection, csv_path: Path) -> None:
    """Populate the rates table from rates.csv inside a single transaction."""
    with csv_path.open("r", newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        rows = [
            (
                date.fromisoformat(r["rate_date"]),
                r["currency"],
                Decimal(r["inr_per_unit"]),
                r["source"],
                datetime.fromisoformat(r["fetched_at"]),
            )
            for r in reader
        ]

    if not rows:
        return

    conn.execute("BEGIN TRANSACTION")
    try:
        conn.executemany(
            """
            INSERT INTO rates (rate_date, currency, inr_per_unit, source, fetched_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            rows,
        )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise


def get_connection(
    db_path: Path = DB_PATH,
    csv_path: Path = RATES_CSV_PATH,
    rebuild_if_missing: bool = True,
) -> duckdb.DuckDBPyConnection:
    """Open DuckDB connection, creating schema and rebuilding from CSV if DB was missing."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    db_existed = db_path.exists()
    conn = duckdb.connect(str(db_path))
    try:
        conn.execute(RATES_TABLE_SQL)
        if not db_existed and rebuild_if_missing and csv_path.exists():
            _rebuild_from_csv(conn, csv_path)
    except Exception:
        conn.close()
        raise
    return conn


def get_latest_rate_date(conn: duckdb.DuckDBPyConnection) -> date | None:
    """Return the most recent rate_date stored in rates, or None if empty."""
    row = conn.execute("SELECT MAX(rate_date) FROM rates").fetchone()
    return row[0] if row and row[0] is not None else None


def get_latest_rates_by_currency(conn: duckdb.DuckDBPyConnection) -> dict[str, Decimal]:
    """Return the latest stored inr_per_unit for each currency."""
    rows = conn.execute(
        """
        SELECT currency, inr_per_unit
        FROM (
            SELECT
                currency,
                inr_per_unit,
                ROW_NUMBER() OVER (PARTITION BY currency ORDER BY rate_date DESC) AS rn
            FROM rates
        )
        WHERE rn = 1
        """
    ).fetchall()
    return {currency: Decimal(str(rate)) for currency, rate in rows}


def load_rates(
    conn: duckdb.DuckDBPyConnection,
    valid_rows: list[ValidatedRate],
    fetched_at: datetime,
) -> tuple[int, int]:
    """Insert new rates and update changed rates in a single transaction.

    Returns (rows_inserted, rows_updated).
    """
    if not valid_rows:
        return 0, 0

    # Deduplicate within the same batch, keeping the latest occurrence
    deduped: dict[tuple[date, str], ValidatedRate] = {}
    for item in valid_rows:
        deduped[(item.rate_date, item.currency)] = item

    batch = [
        (
            item.rate_date,
            item.currency,
            item.inr_per_unit,
            item.source,
            fetched_at,
        )
        for item in deduped.values()
    ]

    conn.execute("BEGIN TRANSACTION")
    try:
        conn.execute(
            """
            CREATE TEMP TABLE tmp_incoming (
                rate_date DATE NOT NULL,
                currency VARCHAR NOT NULL,
                inr_per_unit DECIMAL(12,5) NOT NULL,
                source VARCHAR NOT NULL,
                fetched_at TIMESTAMP NOT NULL
            )
            """
        )
        conn.executemany(
            "INSERT INTO tmp_incoming VALUES (?, ?, ?, ?, ?)",
            batch,
        )

        rows_inserted = conn.execute(
            """
            SELECT COUNT(*)
            FROM tmp_incoming t
            LEFT JOIN rates r
              ON r.rate_date = t.rate_date AND r.currency = t.currency
            WHERE r.rate_date IS NULL
            """
        ).fetchone()[0]

        rows_updated = conn.execute(
            """
            SELECT COUNT(*)
            FROM tmp_incoming t
            JOIN rates r
              ON r.rate_date = t.rate_date AND r.currency = t.currency
            WHERE r.inr_per_unit <> t.inr_per_unit
            """
        ).fetchone()[0]

        conn.execute(
            """
            INSERT INTO rates (rate_date, currency, inr_per_unit, source, fetched_at)
            SELECT t.rate_date, t.currency, t.inr_per_unit, t.source, t.fetched_at
            FROM tmp_incoming t
            WHERE NOT EXISTS (
                SELECT 1
                FROM rates r
                WHERE r.rate_date = t.rate_date AND r.currency = t.currency
            )
            """
        )

        conn.execute(
            """
            UPDATE rates AS r
            SET
                inr_per_unit = t.inr_per_unit,
                source = t.source,
                fetched_at = t.fetched_at
            FROM tmp_incoming AS t
            WHERE r.rate_date = t.rate_date
              AND r.currency = t.currency
              AND r.inr_per_unit <> t.inr_per_unit
            """
        )

        conn.execute("DROP TABLE tmp_incoming")
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise

    return int(rows_inserted), int(rows_updated)


def export_rates_csv(
    conn: duckdb.DuckDBPyConnection,
    csv_path: Path = RATES_CSV_PATH,
) -> None:
    """Export the full rates table to CSV ordered by rate_date and currency."""
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    rows = conn.execute(
        """
        SELECT rate_date, currency, inr_per_unit, source, fetched_at
        FROM rates
        ORDER BY rate_date, currency
        """
    ).fetchall()

    tmp_path = csv_path.with_suffix(".csv.tmp")
    with tmp_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(RATES_CSV_HEADERS)
        for rate_date, currency, inr_per_unit, source, fetched_at in rows:
            writer.writerow(
                [
                    rate_date.isoformat(),
                    currency,
                    f"{Decimal(str(inr_per_unit)):.5f}",
                    source,
                    fetched_at.isoformat(timespec="seconds"),
                ]
            )
    tmp_path.replace(csv_path)


def append_run_log(stats: RunStats, log_path: Path = RUN_LOG_PATH) -> None:
    """Append a run summary row to data/run_log.csv."""
    log_path.parent.mkdir(parents=True, exist_ok=True)
    needs_header = not log_path.exists() or log_path.stat().st_size == 0

    with log_path.open("a", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        if needs_header:
            writer.writerow(RUN_LOG_HEADERS)
        writer.writerow(
            [
                stats.started_at.isoformat(timespec="seconds"),
                stats.finished_at.isoformat(timespec="seconds"),
                stats.status,
                stats.rows_received,
                stats.rows_inserted,
                stats.rows_updated,
                stats.rows_rejected,
                stats.error_message,
            ]
        )
