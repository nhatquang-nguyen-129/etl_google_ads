# ETL for Google Ads

## Purpose

- **Extract** Google Ads data from `Google Ads API`

- **Transform** raw records into `normalized analytical schema`

- **Load** transformed data into `Google BigQuery` using idempotent `UPSERT` strategy

## Extract

- The extractor initializes Google Ads client using structured JSON credential payload

- The extractor authenticates using `developer_token`, `OAuth2 credentials` and `refresh_token`

- The extractor uses Google Ads API services to execute `GAQL` queries against the campaign resource

- The extractor transforms nested Google Ads API response objects into flattened `List[dict]` records

- The extractor uses `search_stream` API for campaign insights to support large-scale data extraction via streaming batches

- The extractor uses `search` API for campaign metadata and reads `customer.currency_code` into `currency` and `customer.time_zone` into `time_zone` in the same call, without an extra API request

- The extractor converts extracted records into `pandas.DataFrame`

- The extractor propagates structured error metadata using `error.retryable` flag to support orchestration-level retry logic

- The extractor enforces date filtering in campaign insights layer using `segments.date BETWEEN start_date AND end_date`

- The extractor converts campaign insights `metrics.cost_micros` into standard currency unit by dividing by `1_000_000`

- The extractor returns an empty DataFrame without calling the API when `campaign_ids` is empty

- The extractor for campaign metadata does not raise on retryable errors: it returns an empty DataFrame with `df.attrs["failed_campaign_ids"]` set to all requested IDs and `df.attrs["retryable"] = True`, because one `search` call covers every ID

- The extractor builds GAQL `WHERE campaign.id IN (...)` clause dynamically based on provided campaign IDs

- The extractor reads every `GoogleAdsException` error as `{error_field}.{ENUM_NAME}`, for example `quota_error.RESOURCE_EXHAUSTED`, and logs it with `request_id`

- The extractor checks authentication errors first: any `authentication_error`, a raw `RefreshError` or a gRPC error with `Getting metadata from plugin failed` (expired or revoked refresh token) is non-retryable

- The extractor marks `internal_error.INTERNAL_ERROR`, `internal_error.TRANSIENT_ERROR`, `internal_error.DEADLINE_EXCEEDED`, `quota_error.RESOURCE_EXHAUSTED`, `quota_error.RESOURCE_TEMPORARILY_EXHAUSTED` and `quota_error.EXCESSIVE_SHORT_TERM_QUERY_RESOURCE_CONSUMPTION` as retryable

- The extractor marks any other `GoogleAdsException` as non-retryable

- The extractor marks gRPC errors without Google Ads failure details as retryable for status `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `INTERNAL` or `RESOURCE_EXHAUSTED` and non-retryable otherwise

- The extractor marks Python `TimeoutError` and `ConnectionError` as retryable and any other error as non-retryable

## Transform

- The transformer validates required columns `date`, `customer_id`, `campaign_id`, `impressions`, `clicks`, `cost`, `conversions`, `conversion_value` for campaign insights and `customer_id`, `campaign_id`, `campaign_name` for campaign metadata

- The transformer works on a copy of the input DataFrame

- The transformer normalizes `customer_id` and `campaign_id` to `STRING` type

- The transformer coerces every metric with `pd.to_numeric(errors="coerce")` and fills invalid or missing values with `0`, so one bad value does not stop the whole day

- The transformer rounds `impressions` and `clicks` then casts them to `INT64` so every monthly table has the same schema

- The transformer converts cost into spend as `FLOAT64` without rounding, so currencies with decimals such as USD keep their fractional part, then drops `cost`

- The transformer enforces floating-point schema for `conversions` and `conversion_value`

- The transformer normalizes date into `UTC` timestamp and floors to daily granularity

- The transformer derives `year` dimension from normalized date

- The transformer derives `month` dimension using `YYYY-MM` format from normalized date

- The transformer enriches a constant platform column with value `Google`

- The transformer parses `campaign_name` using pipe `|` delimiter into `objective` (0), `budget_group` (1), `region` (2), `category_level_1` (3), `optimization` (6), `track` (7), `pillar` (8) and `group` (9)

- The transformer fills missing parsed values with `unknown` to preserve schema consistency

## Load

- The loader uses `mode="upsert"` to support idempotent loading and deduplication

- The loader uses primary key(s) defined in `keys=[...]` to overwrite existing matching records

- The loader delegates execution to `InternalGoogleBigqueryLoader` for standardized BigQuery operations

- The loader uses `keys=["date"]` to deduplicate campaign insights records at daily granularity

- The loader applies table partitioning on `partition={"field": "date"}` for campaign insights

- The loader applies table clustering on `cluster=["campaign_id"]` for campaign insights

- The loader uses composite primary keys `keys=["customer_id", "campaign_id"]` for campaign metadata

- The loader does not apply table partitioning for campaign metadata

- The loader applies table clustering on `cluster=["campaign_id"]` for campaign metadata