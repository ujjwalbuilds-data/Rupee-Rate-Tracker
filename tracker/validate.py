"""Validate raw exchange rate records before loading into DuckDB."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal, InvalidOperation
from typing import Any

from tracker.config import (
    BASE_CURRENCIES,
    QUOTE_CURRENCY,
    SOURCE_NAME,
    SPIKE_THRESHOLD_RATIO,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ValidatedRate:
    """A validated exchange rate row ready for loading."""

    rate_date: date
    currency: str
    inr_per_unit: Decimal
    source: str = SOURCE_NAME


@dataclass
class ValidationResult:
    """Outcome of validating a batch of raw API rows."""

    valid_rows: list[ValidatedRate] = field(default_factory=list)
    rejected_count: int = 0
    rejection_reasons: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)


def _parse_date(raw_date: Any, today_utc: date) -> tuple[date | None, str | None]:
    if not isinstance(raw_date, str) or not raw_date.strip():
        return None, "missing or non-string date"
    try:
        parsed = date.fromisoformat(raw_date.strip())
    except ValueError:
        return None, f"invalid date format: {raw_date!r}"
    if parsed > today_utc:
        return None, f"future date {parsed.isoformat()} > {today_utc.isoformat()}"
    return parsed, None


def _parse_rate(raw_rate: Any) -> tuple[Decimal | None, str | None]:
    if raw_rate is None or isinstance(raw_rate, bool):
        return None, f"missing or boolean rate: {raw_rate!r}"
    try:
        dec = Decimal(str(raw_rate))
    except (InvalidOperation, ValueError):
        return None, f"non-numeric rate: {raw_rate!r}"
    if not dec.is_finite():
        return None, f"non-finite rate: {raw_rate!r}"
    if dec <= 0:
        return None, f"non-positive rate: {dec}"
    return dec.quantize(Decimal("0.00001")), None


def validate_rates(
    raw_rows: list[dict[str, Any]],
    today_utc: date,
    previous_rates: dict[str, Decimal] | None = None,
) -> ValidationResult:
    """Validate raw API rows according to FR4, FR5, and FR6."""
    result = ValidationResult()
    prev_map = dict(previous_rates) if previous_rates else {}

    for idx, row in enumerate(raw_rows):
        if not isinstance(row, dict):
            reason = f"row {idx}: expected dict, got {type(row).__name__}"
            result.rejected_count += 1
            result.rejection_reasons.append(reason)
            logger.warning("Rejected row: %s", reason)
            continue

        parsed_date, date_err = _parse_date(row.get("date"), today_utc)
        if date_err is not None or parsed_date is None:
            reason = f"row {idx}: {date_err}"
            result.rejected_count += 1
            result.rejection_reasons.append(reason)
            logger.warning("Rejected row: %s", reason)
            continue

        currency = row.get("base")
        if not isinstance(currency, str) or currency not in BASE_CURRENCIES:
            reason = f"row {idx}: unexpected base currency {currency!r}"
            result.rejected_count += 1
            result.rejection_reasons.append(reason)
            logger.warning("Rejected row: %s", reason)
            continue

        quote = row.get("quote")
        if quote is not None and quote != QUOTE_CURRENCY:
            reason = f"row {idx}: unexpected quote currency {quote!r}"
            result.rejected_count += 1
            result.rejection_reasons.append(reason)
            logger.warning("Rejected row: %s", reason)
            continue

        parsed_rate, rate_err = _parse_rate(row.get("rate"))
        if rate_err is not None or parsed_rate is None:
            reason = f"row {idx} ({currency} {parsed_date}): {rate_err}"
            result.rejected_count += 1
            result.rejection_reasons.append(reason)
            logger.warning("Rejected row: %s", reason)
            continue

        # FR6: Warn, do not reject, if rate moves > 5% from previous stored value
        prev_rate = prev_map.get(currency)
        if prev_rate is not None and prev_rate > 0:
            pct_move = abs(parsed_rate - prev_rate) / prev_rate
            if pct_move > Decimal(str(SPIKE_THRESHOLD_RATIO)):
                msg = (
                    f"Rate spike warning for {currency} on {parsed_date.isoformat()}: "
                    f"{prev_rate} -> {parsed_rate} ({pct_move * 100:.2f}% move)"
                )
                result.warnings.append(msg)
                logger.warning(msg)

        result.valid_rows.append(
            ValidatedRate(
                rate_date=parsed_date,
                currency=currency,
                inr_per_unit=parsed_rate,
                source=SOURCE_NAME,
            )
        )

    return result
