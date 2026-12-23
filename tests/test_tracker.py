"""Automated tests T1-T7 and pipeline edge cases using saved sample responses."""

from __future__ import annotations

import csv
import json
import logging
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import requests

from tracker.__main__ import run_pipeline
from tracker.fetch import FetchError, fetch_currency_rates
from tracker.load import get_connection
from tracker.report import get_period_extremes, get_weekly_changes
from tracker.validate import validate_rates

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "sample_rates.json"
TODAY_UTC = date(2026, 12, 23)


def _load_sample_rows() -> list[dict]:
    return json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))


def _paths(tmp_path: Path) -> tuple[Path, Path, Path]:
    return (
        tmp_path / "rates.duckdb",
        tmp_path / "rates.csv",
        tmp_path / "run_log.csv",
    )


def test_t1_idempotent_rerun_no_duplicates(tmp_path: Path) -> None:
    """T1: Loading the same response twice leaves the row count unchanged."""
    db_path, csv_path, log_path = _paths(tmp_path)
    sample = _load_sample_rows()

    stats1 = run_pipeline(
        to_date=TODAY_UTC,
        db_path=db_path,
        csv_path=csv_path,
        log_path=log_path,
        fetch_fn=lambda _f, _t: sample,
    )
    assert stats1.rows_inserted == len(sample)
    assert stats1.rows_updated == 0

    stats2 = run_pipeline(
        to_date=TODAY_UTC,
        db_path=db_path,
        csv_path=csv_path,
        log_path=log_path,
        fetch_fn=lambda _f, _t: sample,
    )
    assert stats2.rows_inserted == 0
    assert stats2.rows_updated == 0

    conn = get_connection(db_path=db_path, csv_path=csv_path)
    try:
        count = conn.execute("SELECT COUNT(*) FROM rates").fetchone()[0]
        assert count == len(sample)
    finally:
        conn.close()


def test_t2_changed_rate_updates_existing_row(tmp_path: Path) -> None:
    """T2: A changed rate updates the existing row without duplicating it."""
    db_path, csv_path, log_path = _paths(tmp_path)
    sample = _load_sample_rows()

    run_pipeline(
        to_date=TODAY_UTC,
        db_path=db_path,
        csv_path=csv_path,
        log_path=log_path,
        fetch_fn=lambda _f, _t: sample,
    )

    updated_sample = [dict(r) for r in sample]
    for row in updated_sample:
        if row["date"] == "2026-12-22" and row["base"] == "USD":
            row["rate"] = 93.12345

    stats2 = run_pipeline(
        to_date=TODAY_UTC,
        db_path=db_path,
        csv_path=csv_path,
        log_path=log_path,
        fetch_fn=lambda _f, _t: updated_sample,
    )
    assert stats2.rows_inserted == 0
    assert stats2.rows_updated == 1

    conn = get_connection(db_path=db_path, csv_path=csv_path)
    try:
        rate, count = conn.execute(
            """
            SELECT
                (SELECT inr_per_unit FROM rates WHERE rate_date = DATE '2026-12-22' AND currency = 'USD'),
                (SELECT COUNT(*) FROM rates)
            """
        ).fetchone()
        assert Decimal(str(rate)) == Decimal("93.12345")
        assert count == len(sample)
    finally:
        conn.close()


def test_t3_invalid_rates_rejected(tmp_path: Path) -> None:
    """T3: A zero, negative, or missing rate is rejected."""
    raw = [
        {"date": "2026-12-22", "base": "USD", "quote": "INR", "rate": 0},
        {"date": "2026-12-22", "base": "EUR", "quote": "INR", "rate": -98.5},
        {"date": "2026-12-22", "base": "GBP", "quote": "INR", "rate": None},
        {"date": "2026-12-22", "base": "USD", "quote": "INR"},
        {"date": "2099-01-01", "base": "USD", "quote": "INR", "rate": 90.0},
        {"date": "2026-12-22", "base": "JPY", "quote": "INR", "rate": 0.60},
        {"date": "2026-12-22", "base": "USD", "quote": "INR", "rate": 92.5},
    ]

    result = validate_rates(raw_rows=raw, today_utc=TODAY_UTC)
    assert len(result.valid_rows) == 1
    assert result.rejected_count == 6
    assert len(result.rejection_reasons) == 6
    assert result.valid_rows[0].inr_per_unit == Decimal("92.50000")


def test_t4_api_failure_leaves_data_unchanged(tmp_path: Path) -> None:
    """T4: A simulated API failure leaves stored data unchanged and logs FAILED."""
    db_path, csv_path, log_path = _paths(tmp_path)
    sample = _load_sample_rows()

    run_pipeline(
        to_date=TODAY_UTC,
        db_path=db_path,
        csv_path=csv_path,
        log_path=log_path,
        fetch_fn=lambda _f, _t: sample,
    )
    csv_before = csv_path.read_text(encoding="utf-8")

    def failing_fetch(_f: date, _t: date) -> list[dict]:
        raise FetchError("Simulated HTTP 503 outage")

    with pytest.raises(FetchError):
        run_pipeline(
            to_date=TODAY_UTC,
            db_path=db_path,
            csv_path=csv_path,
            log_path=log_path,
            fetch_fn=failing_fetch,
        )

    assert csv_path.read_text(encoding="utf-8") == csv_before

    conn = get_connection(db_path=db_path, csv_path=csv_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM rates").fetchone()[0] == len(sample)
    finally:
        conn.close()

    with log_path.open("r", encoding="utf-8") as fh:
        log_rows = list(csv.DictReader(fh))
    assert len(log_rows) == 2
    assert log_rows[1]["status"] == "FAILED"
    assert "503" in log_rows[1]["error_message"]


def test_t5_removing_recent_rows_and_rerunning_restores_them(tmp_path: Path) -> None:
    """T5: Removing recent rows and rerunning restores them via the 7-day lookback."""
    db_path, csv_path, log_path = _paths(tmp_path)
    sample = _load_sample_rows()

    run_pipeline(
        to_date=TODAY_UTC,
        db_path=db_path,
        csv_path=csv_path,
        log_path=log_path,
        fetch_fn=lambda _f, _t: sample,
    )

    conn = get_connection(db_path=db_path, csv_path=csv_path)
    try:
        conn.execute("DELETE FROM rates WHERE rate_date = DATE '2026-12-22'")
        assert conn.execute("SELECT COUNT(*) FROM rates").fetchone()[0] == 6
    finally:
        conn.close()

    def filtered_fetch(from_d: date, to_d: date) -> list[dict]:
        return [
            r for r in sample
            if from_d <= date.fromisoformat(r["date"]) <= to_d
        ]

    stats = run_pipeline(
        to_date=TODAY_UTC,
        db_path=db_path,
        csv_path=csv_path,
        log_path=log_path,
        fetch_fn=filtered_fetch,
    )
    assert stats.rows_inserted == 3

    conn = get_connection(db_path=db_path, csv_path=csv_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM rates").fetchone()[0] == len(sample)
    finally:
        conn.close()


def test_t6_rebuild_missing_database_from_csv(tmp_path: Path) -> None:
    """T6: Deleting the database and rebuilding from CSV gives the same rows."""
    db_path, csv_path, log_path = _paths(tmp_path)
    sample = _load_sample_rows()

    run_pipeline(
        to_date=TODAY_UTC,
        db_path=db_path,
        csv_path=csv_path,
        log_path=log_path,
        fetch_fn=lambda _f, _t: sample,
    )

    conn = get_connection(db_path=db_path, csv_path=csv_path)
    try:
        original_rows = conn.execute(
            "SELECT rate_date, currency, inr_per_unit, source FROM rates ORDER BY rate_date, currency"
        ).fetchall()
    finally:
        conn.close()

    db_path.unlink()
    assert not db_path.exists()

    rebuilt_conn = get_connection(db_path=db_path, csv_path=csv_path)
    try:
        rebuilt_rows = rebuilt_conn.execute(
            "SELECT rate_date, currency, inr_per_unit, source FROM rates ORDER BY rate_date, currency"
        ).fetchall()
        assert rebuilt_rows == original_rows
    finally:
        rebuilt_conn.close()


def test_t7_weekly_change_matches_hand_calculation(tmp_path: Path) -> None:
    """T7: Weekly change matches hand calculation and direction labeling."""
    db_path, csv_path, log_path = _paths(tmp_path)
    sample = _load_sample_rows()

    run_pipeline(
        to_date=TODAY_UTC,
        db_path=db_path,
        csv_path=csv_path,
        log_path=log_path,
        fetch_fn=lambda _f, _t: sample,
    )

    conn = get_connection(db_path=db_path, csv_path=csv_path)
    try:
        weekly = {row.currency: row for row in get_weekly_changes(conn)}
        # USD: 2026-12-22 (92.415) - 2026-12-18 (91.50) = +0.91500 (+1.00%) -> rupee weakened
        usd = weekly["USD"]
        assert usd.change_inr == Decimal("0.91500")
        assert usd.change_pct == Decimal("1.00")
        assert usd.direction == "rupee weakened"

        # EUR: 2026-12-22 (98.01) - 2026-12-18 (99.00) = -0.99000 (-1.00%) -> rupee strengthened
        eur = weekly["EUR"]
        assert eur.change_inr == Decimal("-0.99000")
        assert eur.change_pct == Decimal("-1.00")
        assert eur.direction == "rupee strengthened"

        # GBP: 2026-12-22 (113.00) - 2026-12-18 (113.00) = 0.00000 (0.00%) -> unchanged
        gbp = weekly["GBP"]
        assert gbp.change_inr == Decimal("0.00000")
        assert gbp.change_pct == Decimal("0.00")
        assert gbp.direction == "unchanged"

        extremes = {row.currency: row for row in get_period_extremes(conn, days=30)}
        assert extremes["USD"].high_rate == Decimal("92.41500")
        assert extremes["USD"].high_date == date(2026, 12, 22)
        assert extremes["USD"].low_rate == Decimal("90.00000")
        assert extremes["USD"].low_date == date(2026, 12, 11)
    finally:
        conn.close()


def test_spike_warning_does_not_reject(caplog: pytest.LogCaptureFixture) -> None:
    """FR6: >5% move logs a warning but still accepts the row."""
    raw = [{"date": "2026-12-22", "base": "USD", "quote": "INR", "rate": 96.0}]
    with caplog.at_level(logging.WARNING):
        res = validate_rates(
            raw_rows=raw,
            today_utc=TODAY_UTC,
            previous_rates={"USD": Decimal("90.00000")},
        )
    assert len(res.valid_rows) == 1
    assert res.rejected_count == 0
    assert len(res.warnings) == 1
    assert "spike warning" in res.warnings[0].lower()


def test_fetch_retries_429_and_5xx_but_not_400() -> None:
    """Retry 429/5xx up to 3 times with backoff; do not retry 400."""
    sleep_calls: list[float] = []

    resp_503 = MagicMock(status_code=503, text="Service Unavailable")
    resp_200 = MagicMock(status_code=200)
    resp_200.json.return_value = [{"date": "2026-12-22", "base": "USD", "quote": "INR", "rate": 92.0}]

    session = MagicMock(spec=requests.Session)
    session.get.side_effect = [resp_503, resp_503, resp_200]

    rows = fetch_currency_rates(
        base="USD",
        from_date=date(2026, 12, 22),
        to_date=date(2026, 12, 22),
        session=session,
        sleep_fn=sleep_calls.append,
    )
    assert len(rows) == 1
    assert sleep_calls == [1.0, 2.0]

    # 400 must fail immediately with 0 retries
    session_400 = MagicMock(spec=requests.Session)
    session_400.get.return_value = MagicMock(status_code=400, text="Bad Request")
    sleep_400: list[float] = []
    with pytest.raises(FetchError):
        fetch_currency_rates(
            base="USD",
            from_date=date(2026, 12, 22),
            to_date=date(2026, 12, 22),
            session=session_400,
            sleep_fn=sleep_400.append,
        )
    assert session_400.get.call_count == 1
    assert sleep_400 == []
