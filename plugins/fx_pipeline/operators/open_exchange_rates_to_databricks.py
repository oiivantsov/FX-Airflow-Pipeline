from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence
from datetime import date, datetime, timedelta, timezone
from typing import Any

from airflow.exceptions import AirflowException
from airflow.sdk import BaseOperator

from fx_pipeline.hooks.databricks_sql import DatabricksSqlHook
from fx_pipeline.services.fx_transformer import transform_response_to_rows
from fx_pipeline.services.open_exchange_rates import OpenExchangeRatesClient


class OpenExchangeRatesToDatabricksOperator(BaseOperator):
    """Fetch Open Exchange Rates historical data and land it in a Databricks table."""

    template_fields: Sequence[str] = (
        "request_start_date",
        "request_end_date",
        "app_id",
        "target_table",
    )

    def __init__(
        self,
        *,
        request_start_date: str,
        request_end_date: str,
        app_id: str,
        databricks_conn_id: str,
        target_table: str,
        request_timeout_seconds: int = 30,
        throttle_seconds: float = 1.0,
        max_days_per_run: int = 31,
        insert_chunk_size: int = 200,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.request_start_date = request_start_date
        self.request_end_date = request_end_date
        self.app_id = app_id
        self.databricks_conn_id = databricks_conn_id
        self.target_table = target_table
        self.request_timeout_seconds = request_timeout_seconds
        self.throttle_seconds = throttle_seconds
        self.max_days_per_run = max_days_per_run
        self.insert_chunk_size = insert_chunk_size

    def execute(self, context: dict[str, Any]) -> dict[str, Any]:
        start_date = self._parse_date(self.request_start_date)
        end_date = self._parse_date(self.request_end_date)

        if not self.app_id:
            raise AirflowException("Open Exchange Rates app_id is empty.")
        if end_date < start_date:
            raise AirflowException("end_date must be greater than or equal to start_date.")

        today_utc = datetime.now(timezone.utc).date()
        if end_date > today_utc:
            raise AirflowException("end_date cannot be in the future.")

        total_days = (end_date - start_date).days + 1
        # This protects the free-tier quota from very large backfills in one run.
        if total_days > self.max_days_per_run:
            raise AirflowException(
                f"Requested {total_days} days, which exceeds max_days_per_run={self.max_days_per_run}."
            )

        client = OpenExchangeRatesClient(
            app_id=self.app_id,
            timeout_seconds=self.request_timeout_seconds,
            throttle_seconds=self.throttle_seconds,
        )
        sink = DatabricksSqlHook(databricks_conn_id=self.databricks_conn_id)

        all_rows: list[dict[str, Any]] = []
        dates_processed: list[str] = []

        for current_date in self._date_range(start_date, end_date):
            payload = client.get_historical_rates(current_date.isoformat())
            rows = transform_response_to_rows(payload=payload, requested_date=current_date)
            all_rows.extend(rows)
            dates_processed.append(current_date.isoformat())
            self.log.info("Fetched %s rows for %s", len(rows), current_date.isoformat())

        grouped_rows: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in all_rows:
            # Grouping by date gives clearer logs before the final batched write.
            grouped_rows[row["rate_date"]].append(row)

        for partition_date, rows in grouped_rows.items():
            self.log.info("Prepared %s rows for %s", len(rows), partition_date)

        write_result = sink.write_rows(
            target_table=self.target_table,
            start_date=start_date.isoformat(),
            end_date=end_date.isoformat(),
            rows=all_rows,
            insert_chunk_size=self.insert_chunk_size,
        )

        self.log.info(
            "Finished FX load: %s request(s), %s row(s), target=%s, mode=%s, chunks=%s, chunk_size=%s",
            len(dates_processed),
            write_result["rows_written"],
            self.target_table,
            write_result["write_mode"],
            write_result["chunk_count"],
            write_result["insert_chunk_size"],
        )

        return {
            "dates_processed": dates_processed,
            "rows_written": write_result["rows_written"],
            "target_table": self.target_table,
            "write_mode": write_result["write_mode"],
            "chunk_count": write_result["chunk_count"],
        }

    @staticmethod
    def _parse_date(value: str) -> date:
        """Parse Airflow-templated date strings in a forgiving but explicit way."""
        normalized = value.strip()
        if "T" in normalized:
            normalized = normalized.split("T", 1)[0]
        return date.fromisoformat(normalized[:10])

    @staticmethod
    def _date_range(start_date: date, end_date: date) -> list[date]:
        """Build an inclusive date range."""
        current = start_date
        dates: list[date] = []
        while current <= end_date:
            dates.append(current)
            current += timedelta(days=1)
        return dates
