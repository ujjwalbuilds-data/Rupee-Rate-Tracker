"""Configuration constants and default paths for Rupee Rate Tracker."""

from __future__ import annotations

from datetime import date
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
DB_PATH = DATA_DIR / "rates.duckdb"
RATES_CSV_PATH = DATA_DIR / "rates.csv"
RUN_LOG_PATH = DATA_DIR / "run_log.csv"

API_URL = "https://api.frankfurter.dev/v2/rates"
BASE_CURRENCIES = ("USD", "EUR", "GBP")
QUOTE_CURRENCY = "INR"
PROVIDER = "ecb"
SOURCE_NAME = "ECB"

DEFAULT_START_DATE = date(2025, 1, 1)
LOOKBACK_DAYS = 7

REQUEST_TIMEOUT_SECONDS = 30
MAX_RETRIES = 3
RETRY_BASE_DELAY_SECONDS = 1.0

SPIKE_THRESHOLD_RATIO = 0.05  # Warn if rate moves > 5% from previous stored value
