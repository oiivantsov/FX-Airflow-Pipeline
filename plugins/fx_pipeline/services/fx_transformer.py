from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any


def transform_response_to_rows(payload: dict[str, Any], requested_date: date) -> list[dict[str, Any]]:
    """Flatten one Open Exchange Rates payload into analytics-friendly rows."""
    rates = payload.get("rates")
    base_currency = payload.get("base", "USD")

    if not isinstance(rates, dict):
        raise ValueError("Open Exchange Rates payload does not contain a valid 'rates' object.")

    ingested_at = datetime.now(timezone.utc)
    rows: list[dict[str, Any]] = []

    for quote_currency, rate in rates.items():
        # Defensive parsing: only keep entries that still look like valid currency/rate pairs.
        if not isinstance(quote_currency, str):
            continue
        if not isinstance(rate, (int, float)):
            continue

        rows.append(
            {
                "rate_date": requested_date.isoformat(),
                "base_currency": str(base_currency),
                "quote_currency": quote_currency,
                # Keep the value in Python's default floating-point type for a direct SQL DOUBLE write.
                "rate": float(rate),
                "source": "openexchangerates",
                "ingested_at": ingested_at,
            }
        )

    return rows
