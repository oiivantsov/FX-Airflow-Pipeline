from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from airflow.exceptions import AirflowException
from airflow.hooks.base import BaseHook
from databricks import sql


class DatabricksSqlHook:
    """Write FX rows into a Unity Catalog Delta table through Databricks SQL."""

    def __init__(self, databricks_conn_id: str) -> None:
        self.databricks_conn_id = databricks_conn_id

    def write_rows(
        self,
        *,
        target_table: str,
        start_date: str,
        end_date: str,
        rows: Iterable[dict[str, Any]],
        insert_chunk_size: int = 200,
    ) -> dict[str, Any]:
        """Create schema/table if needed and replace the requested date range."""
        rows_list = list(rows)
        connection = self._get_sql_connection()

        catalog_name, schema_name, _ = self._parse_table_name(target_table)
        # The schema is created here so the DAG can run without a separate infra step.
        create_schema_sql = f"CREATE SCHEMA IF NOT EXISTS {catalog_name}.{schema_name}"
        create_table_sql = f"""
        CREATE TABLE IF NOT EXISTS {target_table} (
            rate_date DATE,
            base_currency STRING,
            quote_currency STRING,
            rate DOUBLE,
            source STRING,
            ingested_at TIMESTAMP
        )
        USING DELTA
        """

        delete_sql = f"""
        DELETE FROM {target_table}
        WHERE rate_date BETWEEN ? AND ?
        """

        insert_rows = [
            (
                row["rate_date"],
                row["base_currency"],
                row["quote_currency"],
                row["rate"],
                row["source"],
                row["ingested_at"],
            )
            for row in rows_list
        ]

        chunk_size = max(1, insert_chunk_size)
        chunk_count = 0

        try:
            with connection:
                with connection.cursor() as cursor:
                    cursor.execute(create_schema_sql)
                    cursor.execute(create_table_sql)
                    # Delete first, then reinsert the same slice, keeps reruns idempotent.
                    cursor.execute(delete_sql, (start_date, end_date))
                    for chunk in self._chunk_rows(insert_rows, chunk_size):
                        insert_sql = self._build_insert_sql(target_table=target_table, row_count=len(chunk))
                        # Databricks SQL is much faster with one multi-row insert per chunk than row-by-row inserts.
                        flat_params = [value for row in chunk for value in row]
                        cursor.execute(insert_sql, flat_params)
                        chunk_count += 1
            return {
                "target_table": target_table,
                "rows_written": len(insert_rows),
                "write_mode": "create_schema_delete_insert_batched",
                "chunk_count": chunk_count,
                "insert_chunk_size": chunk_size,
                "schema_name": f"{catalog_name}.{schema_name}",
            }
        except Exception as exc:
            raise AirflowException(f"Databricks SQL write failed: {exc}") from exc

    def _get_sql_connection(self) -> sql.client.Connection:
        """Build a Databricks SQL connector connection from Airflow connection fields."""
        connection = BaseHook.get_connection(self.databricks_conn_id)

        server_hostname = connection.host
        access_token = connection.password
        http_path = connection.extra_dejson.get("http_path")

        if not server_hostname:
            raise AirflowException("Databricks connection host is missing.")
        if not access_token:
            raise AirflowException("Databricks connection password/token is missing.")
        if not http_path:
            raise AirflowException("Databricks connection extra field 'http_path' is missing.")

        return sql.connect(
            server_hostname=server_hostname,
            http_path=http_path,
            access_token=access_token,
        )

    @staticmethod
    def _build_insert_sql(*, target_table: str, row_count: int) -> str:
        """Build one multi-row insert statement for a chunk of rows."""
        values_sql = ", ".join(["(?, ?, ?, ?, ?, ?)"] * row_count)
        return f"""
        INSERT INTO {target_table} (
            rate_date,
            base_currency,
            quote_currency,
            rate,
            source,
            ingested_at
        )
        VALUES {values_sql}
        """

    @staticmethod
    def _chunk_rows(rows: list[tuple[Any, ...]], chunk_size: int) -> list[list[tuple[Any, ...]]]:
        """Split rows into fixed-size chunks for batched insert statements."""
        return [rows[index : index + chunk_size] for index in range(0, len(rows), chunk_size)]

    @staticmethod
    def _parse_table_name(target_table: str) -> tuple[str, str, str]:
        """Split a fully qualified table name into catalog, schema, and table."""
        parts = [part for part in target_table.split(".") if part]
        if len(parts) != 3:
            raise AirflowException(
                "target_table must be a fully qualified name like 'workspace.analytics.fx_rates'."
            )
        return parts[0], parts[1], parts[2]
