# How to Run Locally

Detailed local run and validation guide.

## Prerequisites

You need:

- Docker Desktop running
- a Databricks workspace
- a running Databricks SQL warehouse
- an Open Exchange Rates `app_id`

## 1. Prepare the env file

Copy the example file:

```bash
cp airflow-local.env.example airflow-local.env
```

Fill in:

- `AIRFLOW_VAR_OPEN_EXCHANGE_RATES_APP_ID`
- `AIRFLOW_CONN_DATABRICKS_DEFAULT`

Example connection format:

```text
AIRFLOW_CONN_DATABRICKS_DEFAULT=databricks://token:<token>@dbc-xxxx.cloud.databricks.com?http_path=%2Fsql%2F1.0%2Fwarehouses%2Fabc123
```

## 2. Build and start Airflow

Run from the repo root:

```bash
docker compose up --build
```

## 3. Find the Airflow password

Search container logs:

```bash
docker compose logs airflow | findstr admin
```

Expected pattern:

```text
Password for user 'admin': <generated-password>
```

## 4. Open the UI

Open:

```text
http://localhost:8080
```

Login with:

- username: `admin`
- password: value from the logs

## 5. Trigger a DAG

Available DAGs:

- `fx_rates_daily`
- `fx_rates_backfill`

Recommended target table in this project:

```text
workspace.analytics.fx_rates
```

Notes:

- the pipeline creates the target schema automatically if the Databricks user has permission
- inserts are batched into multi-row SQL statements
- default insert chunk size is `200`

### Example backfill run

Trigger `fx_rates_backfill` with:

- `start_date = 2026-06-01`
- `end_date = 2026-06-05`

## 6. Check Airflow task logs

Open the DAG run, then the task logs.

Look for lines about:

- fetched rows per requested day
- prepared rows per date
- final rows written
- chunk count and chunk size

A successful final log line should mention:

- `mode=create_schema_delete_insert_batched`

## 7. Validate loaded data in Databricks SQL

Open a Databricks SQL editor connected to the same warehouse.

### Row counts by date

```sql
SELECT rate_date, COUNT(*) AS row_count
FROM workspace.analytics.fx_rates
GROUP BY rate_date
ORDER BY rate_date;
```

This confirms the loaded dates and number of rows per day.

### Duplicate check

```sql
SELECT
  rate_date,
  base_currency,
  quote_currency,
  COUNT(*) AS duplicate_count
FROM workspace.analytics.fx_rates
WHERE rate_date BETWEEN DATE('2026-06-01') AND DATE('2026-06-05')
GROUP BY rate_date, base_currency, quote_currency
HAVING COUNT(*) > 1;
```

Expected result:

- no rows returned

### Base currency check

```sql
SELECT base_currency, COUNT(*) AS row_count
FROM workspace.analytics.fx_rates
GROUP BY base_currency
ORDER BY row_count DESC;
```

Expected result:

- only `USD`

### EUR trend across several days

```sql
SELECT rate_date, base_currency, quote_currency, rate
FROM workspace.analytics.fx_rates
WHERE quote_currency = 'EUR'
  AND rate_date BETWEEN DATE('2026-06-01') AND DATE('2026-06-05')
ORDER BY rate_date;
```

This confirms that EUR exists across the requested dates and lets you inspect the FX trend quickly.

## 8. Rerun idempotency check

Trigger the same backfill range again, then rerun the duplicate query above.

Expected result:

- still no duplicate rows

This validates the `DELETE + INSERT` rerun behavior.

## 9. Stop Airflow

```bash
docker compose down
```
