"""CLI entry point for Rupee Rate Tracker (`python -m tracker ...`)."""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Callable

from tracker.config import (
    DB_PATH,
    DEFAULT_START_DATE,
    LOOKBACK_DAYS,
    RATES_CSV_PATH,
    RUN_LOG_PATH,
)
from tracker.fetch import fetch_all_rates
from tracker.load import (
    RunStats,
    append_run_log,
    export_rates_csv,
    get_connection,
    get_latest_rate_date,
    get_latest_rates_by_currency,
    load_rates,
)
from tracker.report import generate_report
from tracker.validate import validate_rates

logger = logging.getLogger("tracker")


def _utc_now_naive() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def run_pipeline(
    from_date: date | None = None,
    to_date: date | None = None,
    db_path: Path = DB_PATH,
    csv_path: Path = RATES_CSV_PATH,
    log_path: Path = RUN_LOG_PATH,
    fetch_fn: Callable[[date, date], list[dict]] = fetch_all_rates,
) -> RunStats:
    """Execute one fetch -> validate -> load -> export pipeline run."""
    started_at = _utc_now_naive()
    today_utc = to_date or started_at.date()
    rows_received = 0
    rows_inserted = 0
    rows_updated = 0
    rows_rejected = 0

    conn = None
    try:
        conn = get_connection(db_path=db_path, csv_path=csv_path)
        if from_date is not None:
            effective_from = from_date
        else:
            latest_date = get_latest_rate_date(conn)
            if latest_date is None:
                effective_from = DEFAULT_START_DATE
            else:
                effective_from = latest_date - timedelta(days=LOOKBACK_DAYS)

        if effective_from > today_utc:
            effective_from = today_utc

        logger.info("Fetching rates from %s to %s", effective_from.isoformat(), today_utc.isoformat())
        raw_rows = fetch_fn(effective_from, today_utc)
        rows_received = len(raw_rows)

        previous_rates = get_latest_rates_by_currency(conn)
        validation = validate_rates(
            raw_rows=raw_rows,
            today_utc=today_utc,
            previous_rates=previous_rates,
        )
        rows_rejected = validation.rejected_count

        fetched_at = _utc_now_naive()
        rows_inserted, rows_updated = load_rates(
            conn=conn,
            valid_rows=validation.valid_rows,
            fetched_at=fetched_at,
        )
        export_rates_csv(conn=conn, csv_path=csv_path)

        stats = RunStats(
            started_at=started_at,
            finished_at=_utc_now_naive(),
            status="SUCCESS",
            rows_received=rows_received,
            rows_inserted=rows_inserted,
            rows_updated=rows_updated,
            rows_rejected=rows_rejected,
            error_message="",
        )
        append_run_log(stats=stats, log_path=log_path)
        logger.info(
            "Run succeeded: received=%d inserted=%d updated=%d rejected=%d",
            rows_received,
            rows_inserted,
            rows_updated,
            rows_rejected,
        )
        return stats
    except Exception as exc:
        logger.error("Pipeline run failed: %s", exc)
        stats = RunStats(
            started_at=started_at,
            finished_at=_utc_now_naive(),
            status="FAILED",
            rows_received=rows_received,
            rows_inserted=rows_inserted,
            rows_updated=rows_updated,
            rows_rejected=rows_rejected,
            error_message=str(exc),
        )
        append_run_log(stats=stats, log_path=log_path)
        raise
    finally:
        if conn is not None:
            conn.close()


def _parse_iso_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"Invalid date {value!r}; expected YYYY-MM-DD") from exc


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m tracker",
        description="Rupee Rate Tracker — daily ECB INR exchange rate pipeline.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("run", help="Run incremental daily fetch, validate, load, and CSV export.")

    backfill_parser = subparsers.add_parser(
        "backfill",
        help="Backfill rates starting from a specific date.",
    )
    backfill_parser.add_argument(
        "--from",
        dest="from_date",
        required=True,
        type=_parse_iso_date,
        help="Start date (YYYY-MM-DD).",
    )
    backfill_parser.add_argument(
        "--to",
        dest="to_date",
        required=False,
        type=_parse_iso_date,
        default=None,
        help="Optional end date (YYYY-MM-DD, defaults to today UTC).",
    )

    subparsers.add_parser("report", help="Print weekly change and high/low SQL report.")
    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "run":
        try:
            run_pipeline()
            return 0
        except Exception:
            return 1

    if args.command == "backfill":
        try:
            run_pipeline(from_date=args.from_date, to_date=args.to_date)
            return 0
        except Exception:
            return 1

    if args.command == "report":
        print(generate_report())
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
