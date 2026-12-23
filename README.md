# Rupee Rate Tracker

An automated Python + DuckDB data pipeline that tracks daily Indian Rupee (INR) reference exchange rates against the US Dollar (USD), Euro (EUR), and British Pound (GBP).

Source: European Central Bank via Frankfurter (`https://api.frankfurter.dev/v2/rates`).

## Features

- **Incremental & Idempotent Loads**: Fetches from `2025-01-01` on the first run, then re-fetches a 7-day lookback window on subsequent runs so missed days or revisions are recovered automatically.
- **Validation & Spike Warnings**: Rejects invalid dates, future dates, unexpected currencies, and non-positive/missing rates; logs a warning (without rejecting) if a rate moves more than 5% from the previous stored value.
- **Transactional DuckDB Storage + CSV Backup**: Loads each run in a single transaction, updates existing rows only when rates change, exports `data/rates.csv`, and automatically rebuilds the local DuckDB database from `data/rates.csv` if missing.
- **Run Logging**: Records every run (including failures) in `data/run_log.csv`.
- **SQL Reporting**: Computes week-over-week change (in INR and %) with rupee direction labels, plus 30-day and all-time highs and lows.
- **GitHub Actions Scheduling**: Runs Monday–Friday at 18:00 UTC (23:30 IST) and commits `data/rates.csv` and `data/run_log.csv`.

## Setup

Requires Python 3.11 or later.

```bash
python -m venv .venv
# Windows PowerShell:
.\.venv\Scripts\Activate.ps1
# macOS/Linux:
# source .venv/bin/activate

pip install -r requirements.txt
```

## Usage

```bash
# Run the incremental daily pipeline
python -m tracker run

# Backfill from a specific date (YYYY-MM-DD)
python -m tracker backfill --from 2025-01-01

# Print the SQL summary report
python -m tracker report
```

## Running Tests

Tests use saved sample responses in `tests/fixtures/sample_rates.json` and do not call the live API:

```bash
pytest -v
```

## Project Structure

```text
├── .github/workflows/tracker.yml   # Scheduled & manual GitHub Actions workflow
├── data/
│   ├── rates.csv                   # Exported rate history (committed)
│   ├── run_log.csv                 # Execution log (committed)
│   └── rates.duckdb                # Local DuckDB database (gitignored)
├── tests/
│   ├── fixtures/sample_rates.json  # Saved API responses for offline tests
│   └── test_tracker.py             # Acceptance tests T1-T7 & unit tests
└── tracker/
    ├── __init__.py
    ├── __main__.py                 # CLI entry point & pipeline orchestration
    ├── config.py                   # Configuration & paths
    ├── fetch.py                    # Frankfurter v2 HTTP client with retries
    ├── validate.py                 # Row validation & >5% spike detection
    ├── load.py                     # DuckDB transactions, CSV export/rebuild, run log
    └── report.py                   # SQL weekly change & high/low reports
```

## Design Choices

- **DuckDB + CSV**: DuckDB provides fast analytical SQL queries for reporting without a server, while `data/rates.csv` serves as a portable, Git-tracked source of truth so CI runners can rebuild the database on every run.
- **7-Day Lookback**: Always refetching 7 days before the latest stored date ensures weekend skips, holidays, or transient CI outages are healed automatically on the next run.

## Limitations

- These are European Central Bank daily reference rates, not live intraday rates or the rates a bank or card will charge.
- No new rates are published on weekends or ECB holidays (which is treated as normal, not an error).
