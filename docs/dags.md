# DAGs for Google Ads

## Purpose

- Execute Google Ads DAGs using **predefined runtime configurations**

- Resolve **execution time window** from `MODE` via `main.py` instead of `--start_date` and `--end_date` via argparse

- Designed primarily for **production deployment** on Cloud Run

- Automatically load **required secrets** from Google Secret Manager

- Dispatch execution to the **DAG orchestrator** without exposing manual entrypoints

## Execution

### Runtime Contract

- The following environment variables `COMPANY`, `PROJECT`, `DEPARTMENT`, `ACCOUNT` and `MODE` must be provided

- `MODE` supports `today`, `last3days`, `last7days`, `thismonth` and `lastmonth` in `Asia/Ho_Chi_Minh` timezone

| MODE | Date range |
|---|---|
| `today` | Today |
| `last3days` | 3 days ending yesterday |
| `last7days` | 7 days ending yesterday |
| `thismonth` | From the 1st of this month to today |
| `lastmonth` | Whole previous month |

- The DAGS execution time logic is controlled externally by `main.py` with predefined runtime modes

- The resolved execution context is then passed to `dags_google_ads`

### Secret Management

- `main.py` initializes Google Secret Manager client to resolve required secrets

- `main.py` retrieves `secret_customer_id` from `{COMPANY}_secret_{DEPARTMENT}_google_account_id_{ACCOUNT}`

- `main.py` retrieves `secret_customer_name` from `projects/{PROJECT}/secrets/{secret_customer_id}/versions/latest`

- `main.py` retrieves `secret_credentials_json` from `{COMPANY}_secret_all_google_token_access_user`

- `main.py` retrieves `secret_credentials_name` from `projects/{PROJECT}/secrets/{secret_credentials_json}/versions/latest`

### DAG Flow

- `dags_google_ads` runs all steps sequentially for one Google Ads account

- Campaign insights are extracted, transformed and loaded one day at a time with `60` second cooldown between days

- Each day is retried up to `3` attempts only when the error is flagged `retryable`, waiting `60` then `90` seconds

- Each day is loaded into the monthly raw table `{COMPANY}_table_google_{DEPARTMENT}_{ACCOUNT}_campaign_m{MM}{YYYY}`

- All `campaign_id` values found in insights are collected to extract campaign metadata

- The DAG stops before campaign metadata and dbt when no `campaign_id` is found in the whole date range

- Campaign metadata is retried up to `3` attempts for IDs returned in `df.attrs["failed_campaign_ids"]` when `df.attrs["retryable"]` is set, waiting `60` then `90` seconds

- The DAG stops when no campaign metadata row is extracted after all attempts, and stops immediately on expired token or non-retryable errors raised by the extractor

- Campaign metadata is loaded into `{COMPANY}_table_google_{DEPARTMENT}_{ACCOUNT}_campaign_metadata`

- The DAG finishes with `dbt build --select tag:campaign`

### Production Deployment

- This runtime is intended to run inside `Cloud Run` and triggered by `Cloud Scheduler`

- This runtime is technically possible for local execution but not recommended

- For manual historical reprocessing, use the `Backfill` module instead

- Run DAGs for specific `MODE` using CLI
```bash
$env:PROJECT="your-gcp-project"
$env:COMPANY="your-company-in-short"
$env:DEPARTMENT="your-department"
$env:ACCOUNT="your-account"
$env:MODE="your-time-window"

python main.py
```