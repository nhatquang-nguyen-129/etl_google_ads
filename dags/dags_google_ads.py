import os
import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

from datetime import (
    datetime,
    timedelta
)
import time

import pandas as pd

from etl.extract_campaign_insights import extract_campaign_insights
from etl.extract_campaign_metadata import extract_campaign_metadata
from etl.transform_campaign_insights import transform_campaign_insights
from etl.transform_campaign_metadata import transform_campaign_metadata
from etl.load_campaign_insights import load_campaign_insights
from etl.load_campaign_metadata import load_campaign_metadata

from dbt.run import dbt_google_ads

COMPANY = os.getenv("COMPANY")
PROJECT = os.getenv("PROJECT")
DEPARTMENT = os.getenv("DEPARTMENT")
ACCOUNT = os.getenv("ACCOUNT")

def dags_google_ads(
    *,
    google_ads_credentials: dict,
    customer_id: str,
    start_date: str,
    end_date: str,
) -> None:
    """
    DAG Orchestration for Google Ads campaign insights
    ---
    Principles:
        1. Extract campaign insights per day
        2. Transform and load daily insights
        3. Collect changed campaign IDs
        4. Process metadata for collected IDs
        5. Materialize campaign mart with dbt
    ---
    Returns:
        None
    """

    print(
        "🔄 [DAGS] Trigger to update Google Ads campaign insights for customer_id "
        f"{customer_id} from "
        f"{start_date} to "
        f"{end_date}..."
    )

    # ETL for Google Ads campaign insights
    DAGS_INSIGHTS_ATTEMPTS = 3

    DAGS_INSIGHTS_COOLDOWN = 60

    dags_start_date = datetime.strptime(start_date, "%Y-%m-%d").date()

    dags_end_date = datetime.strptime(end_date, "%Y-%m-%d").date()

    total_campaign_ids: set[str] = set()

    while dags_start_date <= dags_end_date:

        dags_split_date = dags_start_date.strftime("%Y-%m-%d")

        for attempt in range(1, DAGS_INSIGHTS_ATTEMPTS + 1):

            try:

        # Extract
                print(
                    "🔄 [DAGS] Trigger to extract Google Ads campaign insights from customer_id "
                    f"{customer_id} for "
                    f"{dags_split_date} with "
                    f"{attempt}/{DAGS_INSIGHTS_ATTEMPTS} attempt(s)..."
                )

                insights = extract_campaign_insights(
                    google_ads_credentials=google_ads_credentials,
                    customer_id=customer_id,
                    start_date=dags_split_date,
                    end_date=dags_split_date,
                )

                if insights.empty:

                    break

        # Transform
                print(
                    "🔄 [DAGS] Trigger to transform Google Ads campaign insights from customer_id "
                    f"{customer_id} for "
                    f"{dags_split_date} with "
                    f"{len(insights)} row(s)..."
                )

                insights = transform_campaign_insights(insights)

        # Load
                year = pd.to_datetime(insights["date"].iloc[0]).year

                month = pd.to_datetime(insights["date"].iloc[0]).month

                daily_campaign_ids = set(insights["campaign_id"].dropna().unique())

                total_campaign_ids.update(daily_campaign_ids)

                _campaign_insights_direction = (
                    f"{PROJECT}."
                    f"{COMPANY}_dataset_google_api_raw."
                    f"{COMPANY}_table_google_{DEPARTMENT}_{ACCOUNT}_campaign_m{month:02d}{year}"
                )

                print(
                    "🔄 [DAGS] Trigger to load Google Ads campaign insights from customer_id "
                    f"{customer_id} for "
                    f"{dags_split_date} to direction "
                    f"{_campaign_insights_direction}..."
                )

                load_campaign_insights(
                    df=insights,
                    direction=_campaign_insights_direction,
                )

                break

            except Exception as e:

                retryable = getattr(e, "retryable", False)

                if not retryable:

                    raise RuntimeError(
                        "❌ [DAGS] Failed to process Google Ads campaign insights from customer_id "
                        f"{customer_id} for "
                        f"{dags_split_date} due to non-retryable error then DAG execution will be suspended."
                    ) from e

                if attempt == DAGS_INSIGHTS_ATTEMPTS:

                    raise RuntimeError(
                        "❌ [DAGS] Failed to process Google Ads campaign insights from customer_id "
                        f"{customer_id} for "
                        f"{dags_split_date} with "
                        f"{attempt}/{DAGS_INSIGHTS_ATTEMPTS} attempt(s) due to exceeded attempt limit then DAG execution will be suspended."
                    ) from e

                print(
                    "⚠️ [DAGS] Failed to process Google Ads campaign insights from customer_id "
                    f"{customer_id} for "
                    f"{dags_split_date} with "
                    f"{attempt}/{DAGS_INSIGHTS_ATTEMPTS} attempt(s) due to "
                    f"{e}."
                )

                wait_to_retry = 60 + (attempt - 1) * 30

                print(
                    "🔄 [DAGS] Waiting "
                    f"{wait_to_retry} second(s) before retrying Google Ads campaign insights processing with "
                    f"{attempt}/{DAGS_INSIGHTS_ATTEMPTS} attempt(s)..."
                )

                time.sleep(wait_to_retry)

        dags_start_date += timedelta(days=1)

        if dags_start_date <= dags_end_date:

            print(
                "🔄 [DAGS] Waiting "
                f"{DAGS_INSIGHTS_COOLDOWN} second(s) before processing next date of Google Ads campaign insights..."
            )

            time.sleep(DAGS_INSIGHTS_COOLDOWN)

    # ETL for Google Ads campaign metadata
    DAGS_CAMPAIGN_ATTEMPTS = 3

    if not total_campaign_ids:

        print(
            "⚠️ [DAGS] Failed to trigger Google Ads campaign metadata extraction for customer_id "
            f"{customer_id} from "
            f"{start_date} to "
            f"{end_date} due to no campaign_id appended then DAG execution will be suspended."
        )

        return

    remaining_campaign_ids = list(total_campaign_ids)

    dfs_campaign_metadata = []

    for attempt in range(1, DAGS_CAMPAIGN_ATTEMPTS + 1):

        # Extract
        print(
            "🔄 [DAGS] Trigger to extract Google Ads campaign metadata from customer_id "
            f"{customer_id} for "
            f"{len(remaining_campaign_ids)} campaign_id(s) with "
            f"{attempt}/{DAGS_CAMPAIGN_ATTEMPTS} attempt(s)..."
        )

        df_campaign_metadata = extract_campaign_metadata(
            google_ads_credentials=google_ads_credentials,
            customer_id=customer_id,
            campaign_ids=remaining_campaign_ids,
        )

        if not df_campaign_metadata.empty:

            dfs_campaign_metadata.append(df_campaign_metadata)

        failed_campaign_ids = df_campaign_metadata.attrs.get("failed_campaign_ids", [])

        retryable = df_campaign_metadata.attrs.get("retryable", False)

        if not dfs_campaign_metadata and (not failed_campaign_ids or attempt == DAGS_CAMPAIGN_ATTEMPTS):

            raise RuntimeError(
                "❌ [DAGS] Failed to trigger Google Ads campaign metadata extraction from customer_id "
                f"{customer_id} for "
                f"{len(total_campaign_ids)} campaign_id(s) due to no row extracted then DAG execution will be suspended."
            )

        if not failed_campaign_ids:

            print(
                "✅ [DAGS] Successfully triggered to extract Google Ads campaign metadata from customer_id "
                f"{customer_id} with "
                f"{len(set(pd.concat(dfs_campaign_metadata)["campaign_id"].dropna()))}/{len(total_campaign_ids)} row(s)."
            )

            break

        if not retryable:

            print(
                "❌ [DAGS] Failed to trigger Google Ads campaign metadata extraction from customer_id "
                f"{customer_id} for "
                f"{len(remaining_campaign_ids)} campaign_id(s) due to unexpected non-retryable error then DAG execution will be suspended."
            )

            break

        if attempt == DAGS_CAMPAIGN_ATTEMPTS:

            print(
                "⚠️ [DAGS] Failed to trigger Google Ads campaign metadata extraction from customer_id "
                f"{customer_id} for "
                f"{len(failed_campaign_ids)} campaign_id(s) due to exceeded attempt limit then remaining campaign_id(s) will be skipped."
            )

            break

        remaining_campaign_ids = failed_campaign_ids

        wait_to_retry = 60 + (attempt - 1) * 30

        print(
            "🔄 [DAGS] Waiting "
            f"{wait_to_retry} second(s) before retrying Google Ads campaign metadata extraction with "
            f"{attempt}/{DAGS_CAMPAIGN_ATTEMPTS} attempt(s)..."
        )

        time.sleep(wait_to_retry)

    df_campaign_metadatas = pd.concat(dfs_campaign_metadata, ignore_index=True)

        # Transform
    print(
        "🔄 [DAGS] Trigger to transform Google Ads campaign metadata with "
        f"{len(df_campaign_metadatas)} row(s)..."
    )

    df_campaign_metadatas = transform_campaign_metadata(df_campaign_metadatas)

        # Load
    _campaign_metadata_direction = (
        f"{PROJECT}."
        f"{COMPANY}_dataset_google_api_raw."
        f"{COMPANY}_table_google_{DEPARTMENT}_{ACCOUNT}_campaign_metadata"
    )

    print(
        "🔄 [DAGS] Trigger to load Google Ads campaign metadata for "
        f"{len(df_campaign_metadatas)} row(s) to "
        f"{_campaign_metadata_direction}..."
    )

    load_campaign_metadata(
        df=df_campaign_metadatas,
        direction=_campaign_metadata_direction,
    )

    # Materialization with dbt
    print(
        "🔄 [DAGS] Trigger to materialize Google Ads campaign insights with dbt..."
    )

    dbt_google_ads(
        google_cloud_project=PROJECT,
        select="tag:campaign",
    )
