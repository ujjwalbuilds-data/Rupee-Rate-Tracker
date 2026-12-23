"""Fetch daily reference rates from the Frankfurter v2 API."""

from __future__ import annotations

import logging
import time
from datetime import date
from typing import Any, Callable

import requests

from tracker.config import (
    API_URL,
    BASE_CURRENCIES,
    MAX_RETRIES,
    PROVIDER,
    QUOTE_CURRENCY,
    REQUEST_TIMEOUT_SECONDS,
    RETRY_BASE_DELAY_SECONDS,
)

logger = logging.getLogger(__name__)


class FetchError(Exception):
    """Raised when fetching exchange rates fails after allowed retries."""


def _is_retryable_status(status_code: int) -> bool:
    return status_code == 429 or 500 <= status_code < 600


def fetch_currency_rates(
    base: str,
    from_date: date,
    to_date: date,
    session: requests.Session | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> list[dict[str, Any]]:
    """Fetch rates for a single base currency against INR from Frankfurter v2.

    Retries network errors, HTTP 429, and HTTP 5xx up to MAX_RETRIES times
    with exponential backoff. Does not retry other 4xx client errors.
    """
    if from_date > to_date:
        return []

    params = {
        "base": base,
        "quotes": QUOTE_CURRENCY,
        "providers": PROVIDER,
        "from": from_date.isoformat(),
        "to": to_date.isoformat(),
    }

    client = session or requests
    last_error: Exception | None = None

    for attempt in range(MAX_RETRIES + 1):
        try:
            response = client.get(
                API_URL,
                params=params,
                timeout=REQUEST_TIMEOUT_SECONDS,
            )
        except requests.RequestException as exc:
            last_error = exc
            if attempt < MAX_RETRIES:
                delay = RETRY_BASE_DELAY_SECONDS * (2**attempt)
                logger.warning(
                    "Network error fetching %s (attempt %d/%d): %s. Retrying in %.1fs.",
                    base,
                    attempt + 1,
                    MAX_RETRIES + 1,
                    exc,
                    delay,
                )
                sleep_fn(delay)
                continue
            raise FetchError(f"Network error fetching {base} after {MAX_RETRIES + 1} attempts: {exc}") from exc

        if response.status_code == 200:
            try:
                payload = response.json()
            except ValueError as exc:
                raise FetchError(f"Invalid JSON response for {base}: {exc}") from exc
            if not isinstance(payload, list):
                raise FetchError(
                    f"Unexpected response format for {base}: expected list, got {type(payload).__name__}"
                )
            return payload

        if _is_retryable_status(response.status_code):
            last_error = FetchError(f"HTTP {response.status_code} for {base}: {response.text[:200]}")
            if attempt < MAX_RETRIES:
                delay = RETRY_BASE_DELAY_SECONDS * (2**attempt)
                logger.warning(
                    "HTTP %d fetching %s (attempt %d/%d). Retrying in %.1fs.",
                    response.status_code,
                    base,
                    attempt + 1,
                    MAX_RETRIES + 1,
                    delay,
                )
                sleep_fn(delay)
                continue
            raise FetchError(
                f"HTTP {response.status_code} fetching {base} after {MAX_RETRIES + 1} attempts"
            )

        # Non-retryable 4xx or unexpected status
        raise FetchError(
            f"HTTP {response.status_code} fetching {base} (not retried): {response.text[:200]}"
        )

    raise FetchError(f"Failed fetching {base}: {last_error}")


def fetch_all_rates(
    from_date: date,
    to_date: date,
    currencies: tuple[str, ...] = BASE_CURRENCIES,
    session: requests.Session | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> list[dict[str, Any]]:
    """Fetch rates for all configured base currencies."""
    all_rows: list[dict[str, Any]] = []
    for currency in currencies:
        rows = fetch_currency_rates(
            base=currency,
            from_date=from_date,
            to_date=to_date,
            session=session,
            sleep_fn=sleep_fn,
        )
        all_rows.extend(rows)
    return all_rows
