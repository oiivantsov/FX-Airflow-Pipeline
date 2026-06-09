from __future__ import annotations

import time
from datetime import date
from typing import Any

import requests
from airflow.exceptions import AirflowException
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


class OpenExchangeRatesClient:
    """Small HTTP client for the Open Exchange Rates historical endpoint."""

    base_url = "https://openexchangerates.org/api"

    def __init__(self, app_id: str, timeout_seconds: int = 30, throttle_seconds: float = 1.0) -> None:
        self.app_id = app_id
        self.timeout_seconds = timeout_seconds
        self.throttle_seconds = throttle_seconds
        self.session = self._build_session()

    def get_historical_rates(self, requested_date: str) -> dict[str, Any]:
        """Fetch one historical daily snapshot."""
        url = f"{self.base_url}/historical/{requested_date}.json"
        response = self.session.get(
            url,
            params={"app_id": self.app_id},
            timeout=self.timeout_seconds,
        )

        if response.status_code == 429:
            raise AirflowException("Open Exchange Rates rate limit reached (429).")
        if 400 <= response.status_code < 500:
            raise AirflowException(
                f"Open Exchange Rates returned a non-retryable client error: {response.status_code}."
            )

        response.raise_for_status()

        # Small pause between requests to stay respectful of the free-tier API.
        if self.throttle_seconds > 0:
            time.sleep(self.throttle_seconds)

        return response.json()

    @staticmethod
    def _build_session() -> requests.Session:
        """Configure retries for retryable errors only."""
        retry = Retry(
            total=5,
            # Backoff slows repeated retries down when the API is temporarily unhealthy.
            backoff_factor=1,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=frozenset(["GET"]),
            raise_on_status=False,
        )
        adapter = HTTPAdapter(max_retries=retry)

        session = requests.Session()
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        return session
