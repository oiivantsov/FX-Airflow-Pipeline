from __future__ import annotations

import pendulum

from airflow.sdk import DAG, Param

from fx_pipeline.operators.open_exchange_rates_to_databricks import (
    OpenExchangeRatesToDatabricksOperator,
)


with DAG(
    dag_id="fx_rates_daily",
    description="Daily FX ingestion from Open Exchange Rates into a Databricks table.",
    schedule="@daily",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    tags=["fx", "daily"],
) as daily_dag:
    OpenExchangeRatesToDatabricksOperator(
        task_id="load_daily_fx_rates",
        request_start_date="{{ data_interval_start | ds }}",
        request_end_date="{{ data_interval_start | ds }}",
        app_id="{{ var.value.open_exchange_rates_app_id }}",
        databricks_conn_id="databricks_default",
        target_table="workspace.analytics.fx_rates",
        retries=3,
        retry_exponential_backoff=True,
    )


with DAG(
    dag_id="fx_rates_backfill",
    description="Manual backfill FX ingestion for an arbitrary historical date range.",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    params={
        "start_date": Param("2024-01-01", type="string"),
        "end_date": Param("2024-01-03", type="string"),
    },
    tags=["fx", "backfill"],
) as backfill_dag:
    OpenExchangeRatesToDatabricksOperator(
        task_id="load_backfill_fx_rates",
        request_start_date="{{ params.start_date }}",
        request_end_date="{{ params.end_date }}",
        app_id="{{ var.value.open_exchange_rates_app_id }}",
        databricks_conn_id="databricks_default",
        target_table="workspace.analytics.fx_rates",
        retries=3,
        retry_exponential_backoff=True,
    )
