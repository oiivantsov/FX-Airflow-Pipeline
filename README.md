# FX Pipeline

Small Airflow 3 project which fetches historical FX rates from Open Exchange Rates and writes them into a Databricks Unity Catalog Delta table through a custom Airflow operator.

## Overview

### What is included

- custom operator `OpenExchangeRatesToDatabricksOperator`
- daily DAG for incremental loads
- manual backfill DAG for arbitrary date ranges
- Open Exchange Rates client with retry and throttling behavior
- Databricks SQL sink that creates schema/table if needed
- idempotent reruns using date-range `DELETE + INSERT`

### Architecture

![Pipeline diagram](./pipeline_diagram.png)

## Target stack

- Python: `3.12` in Docker, compatible with the task requirement `3.10+`
- Airflow: `3.2.2`
- Sink: Databricks SQL warehouse + Unity Catalog Delta table

## Repository layout

- `dags/fx_rates.py` - DAG definitions
- `plugins/fx_pipeline/operators/open_exchange_rates_to_databricks.py` - custom operator
- `plugins/fx_pipeline/hooks/databricks_sql.py` - Databricks SQL sink
- `plugins/fx_pipeline/services/open_exchange_rates.py` - API client
- `plugins/fx_pipeline/services/fx_transformer.py` - transformation logic
- `docker-compose.yaml` - local Airflow runtime
- `Dockerfile` - custom Airflow image
- `requirements.txt` - pinned dependencies
- `HOW_TO_RUN.md` - detailed local run and validation guide

## How to run locally

Detailed step-by-step run, login, trigger, and validation instructions see [here](./HOW_TO_RUN.md).

## DAGs

### `fx_rates_daily`

Scheduled daily DAG for one-day incremental loads.

Templated operator inputs:

- `request_start_date = {{ data_interval_start | ds }}`
- `request_end_date = {{ data_interval_start | ds }}`

### `fx_rates_backfill`

Manual DAG for backfills.

Trigger with params such as:

- `start_date = 2026-06-01`
- `end_date = 2026-06-05`

## Data model

Default target table:

- `workspace.analytics.fx_rates`

Schema:

- `rate_date DATE`
- `base_currency STRING`
- `quote_currency STRING`
- `rate DOUBLE`
- `source STRING`
- `ingested_at TIMESTAMP`

### Why `DOUBLE`

I kept `rate` as `DOUBLE` for the first iteration because the transformer normalizes values with `float(rate)`, and Python `float` is the natural floating-point type to map into Databricks `DOUBLE` without adding decimal-conversion logic. For a stricter finance-oriented version, I would move this to a fixed decimal type instead.

References:

- [Python `json` documentation](https://docs.python.org/3/library/json.html)
- [Databricks `DOUBLE` type documentation](https://docs.databricks.com/aws/en/sql/language-manual/data-types/double-type)

## Write strategy and idempotency

For each run, the operator performs:

1. `CREATE SCHEMA IF NOT EXISTS`
2. `CREATE TABLE IF NOT EXISTS`
3. `DELETE FROM target_table WHERE rate_date BETWEEN start_date AND end_date`
4. batched multi-row `INSERT`

I used DELETE + INSERT because the data is naturally loaded by bounded date range, and replacing the full requested slice makes reruns deterministic and avoids duplicates with minimal implementation complexity. **But this approach becomes weaker when the date range is huge and writes are expensive, and it that case MERGE is preferred**.

Example shape of a `MERGE` alternative:

```sql
MERGE INTO workspace.analytics.fx_rates AS target
USING staging_fx_rates AS source
ON target.rate_date = source.rate_date
 AND target.base_currency = source.base_currency
 AND target.quote_currency = source.quote_currency
WHEN MATCHED AND (
  target.rate <> source.rate
) THEN UPDATE SET
  target.rate = source.rate,
  target.ingested_at = source.ingested_at
WHEN NOT MATCHED THEN INSERT (
  rate_date,
  base_currency,
  quote_currency,
  rate,
  source,
  ingested_at
) VALUES (
  source.rate_date,
  source.base_currency,
  source.quote_currency,
  source.rate,
  source.source,
  source.ingested_at
);
```

[docs](https://docs.databricks.com/aws/en/sql/language-manual/delta-merge-into)

## Backfill behavior

The operator accepts an inclusive date range and processes days sequentially inside one task instance.

Tradeoff:

- simple to reason about
- easy to rerun
- acceptable for the small request volume in this task
- not yet optimized for very large historical ranges

## API behavior and free-tier handling

Open Exchange Rates free tier constraints handled here:

- base currency stays `USD`
- one API request per day in the requested range
- no paid optional parameters such as custom base or symbol filtering
- throttling between requests to be respectful of the API
- `max_days_per_run` guard to avoid consuming too much monthly quota in one execution

Retry policy:

- retries with exponential backoff on `429`, `500`, `502`, `503`, `504`
- does not retry ordinary `4xx` errors

This avoids hammering the API during transient failures or rate limiting by increasing the wait time between retries.

## Observability

Task logs include:

- days requested
- rows fetched per day
- rows prepared per day
- final row count written
- insert chunk count and chunk size

## Schema evolution strategy

Current behavior is intentionally minimal:

- the API payload is parsed defensively, so invalid `rates` structures fail clearly and malformed entries are skipped
- the Databricks table is created automatically if it does not exist
- existing table schema is assumed to be compatible with the current code

This means basic schema initialization is covered, but full schema evolution is not. In a stronger production version, I would validate the existing table schema before insert and handle incompatible changes explicitly.

## Assumptions

- UTC is used throughout
- the API returns one daily snapshot per requested date
- the Databricks identity used by Airflow can create schemas and tables in the target catalog
- write volume is small enough for `DELETE + INSERT` instead of a staging-table `MERGE`

## Trade-offs

- `DELETE + INSERT` is simpler than `MERGE`, but less elegant for larger workloads
- one Airflow task instance handles the full date range, which is simpler but not horizontally scalable
- schema creation is done by the ingestion path itself, which reduces setup steps but mixes a small amount of infra logic into the application path

## Known limitations

- no automated tests yet
- no dynamic task mapping for large backfills
- no explicit quota tracking across separate DAG runs
- future dates fail fast instead of being clipped automatically
- if the provider returned a logically mismatched date, the current code still trusts the requested partition date

## What I would improve next

- add unit tests for transformation and sink logic
- replace `DELETE + INSERT` with a staging-table `MERGE`
- add chunking or dynamic task mapping for larger backfills
- tighten the numeric type for `rate`
- add stronger handling for partial failures and quota exhaustion
