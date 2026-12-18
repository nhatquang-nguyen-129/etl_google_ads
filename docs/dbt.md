# Data Build Tool for Google Ads

## Purpose

- Use **dbt** to build Google Ads analytics-ready **materialized tables** in **Google BigQuery**

- Used **dbt** only for **SQL transformations** and all ETL processes are handled upstream

- Join Google Ads campaign insights fact tables with campaign metadata dim tables of every department and account

- Define final analytical grain and manage model dependencies using `ref()`

---

## Install for Windows

### Activate Python virtual environment

- Create Python virtual environment if `venv\` folder not exists
```bash
python -m venv venv
```

- Activate Python virtual environment and check `(venv)` in the terminal
```bash
venv/scripts/activate
```

---

### Install dbt adapter for Google BigQuery

- Install dbt adapter for Google BigQuery using the terminal
```bash
pip install dbt-core dbt-bigquery
```

- Verify installation and check installed dbt version
```bash
dbt --version
```

---

## Install for MacOS

### Activate Python virtual environment

- Create Python virtual environment if `venv\` folder not exists
```bash
python3.13 -m venv venv
```

- Activate Python virtual environment and check `(venv)` in the terminal
```bash
source venv/bin/activate
```

---

### Install dbt adapter for Google BigQuery

- Install dbt adapter for Google BigQuery using the terminal
```bash
pip install dbt-core dbt-bigquery
```

- Verify installation and check installed dbt version
```bash
dbt --version
```

---

## Structure

### Models folder

- `models` is root folder for all dbt models and all logical separation by transformation stage

- `models/stg` is the staging layer providing a clean abstraction over ETL output tables and materialized as `ephemeral` with example:
```bash
{{ config(
    materialized='ephemeral',
    tags=['stg', 'google', 'campaign']
) }}
```

- `stg_campaign_insights` unions every raw table `{COMPANY}_table_google_%_campaign_m{MM}{YYYY}` and `stg_campaign_metadata` unions every raw table `{COMPANY}_table_google_%_campaign_metadata`, both parse `department` and `account` from the table name

- `int_campaign_insights` joins insights with metadata on `department`, `account`, `customer_id` and `campaign_id`, so the shared mart keeps campaign names of every account whichever job runs dbt

- `stg_campaign_insights` passes `channel_type` (Search, Display, Performance Max, …) from raw insights to the mart so campaigns can be grouped by type

- `stg_campaign_insights` casts every metric in both branches: `spend`, `conversions` and `conversion_value` as `FLOAT64`, `impressions` and `clicks` as `INT64`

- `stg_campaign_metadata` assigns `currency` per customer with `max(currency) over (partition by department, account, customer_id)` and the mart places `currency` right after `spend`; never sum `spend` across different currencies

- `stg_campaign_metadata` assigns `time_zone` per customer the same way and the mart places `time_zone` right after `year`, because `date` follows the time zone of each Google Ads account

- `models/int` is the intermediate layer with the responsibility to combine staging models then join with dimensions and materialized as `ephemeral` with example:
```bash
{{ config(
    materialized='ephemeral',
    tags=['int', 'google', 'campaign']
) }}
```

- `models/mart` is the final materialization layer and materialized as `table` with example:
```bash
{{ config(
    materialized='table',
    tags=['mart', 'google', 'campaign']
) }}
```

---

### Config file

- `dbt_project.yml` is a required file for all dbt project which contains project operation instructions

- `profiles.yml` is a required file which contains the connection details for the data warehouse

---

## Deployment

### Manual Deployment for Windows

- Compile only with no execution
```bash
dbt compile
```

- Run all models
```bash
dbt build
```

- Run only campaign insights
```bash
$env:PROJECT="your-gcp-project"
$env:COMPANY="your-company-in-short"
$env:DEPARTMENT="your-department"
$env:ACCOUNT="your-account"

dbt build `
  --project-dir dbt `
  --profiles-dir dbt `
  --select tag:campaign
```

---

### Manual Deployment for MacOS

- Compile only with no execution
```bash
dbt compile
```

- Run all models
```bash
dbt build
```

- Run only campaign insights
```bash
export PROJECT="your-gcp-project"
export COMPANY="your-company-in-short"
export DEPARTMENT="your-department"
export ACCOUNT="your-account"

dbt build \
  --project-dir dbt \
  --profiles-dir dbt \
  --select tag:campaign
```

---

### Deployment with DAGs

- Using Python `subprocess` to call dbt for each stream
```bash
dbt_google_ads(
    google_cloud_project=PROJECT,
    select="tag:campaign",
)
```