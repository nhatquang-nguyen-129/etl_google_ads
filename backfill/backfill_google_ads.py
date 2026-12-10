import os
import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import argparse
from datetime import datetime
import json
import traceback

from google.cloud import secretmanager
from google.api_core.client_options import ClientOptions

from dags.dags_google_ads import dags_google_ads

COMPANY = os.getenv("COMPANY")
PROJECT = os.getenv("PROJECT")
DEPARTMENT = os.getenv("DEPARTMENT")
ACCOUNT = os.getenv("ACCOUNT")

if not all([
    COMPANY,
    PROJECT,
    DEPARTMENT,
    ACCOUNT,
]):

    raise EnvironmentError(
        "❌ [BACKFILL] Failed to execute Google Ads backfill due to missing required environment variables."
    )

def backfill() -> None:
    """
    Backfill Google Ads
    ---
    Principles:
        1. Parse start and end dates
        2. Validate date range order
        3. Initialize Secret Manager client
        4. Retrieve customer ID and credentials
        5. Execute Google Ads DAGs
    ---
    Returns:
        None
    """

    # CLI arguments parser for manual date range
    parser = argparse.ArgumentParser(
        description="Manual Google Ads ETL executor"
    )

    parser.add_argument(
        "--start_date",
        required=True,
        help="Start date in YYYY-MM-DD format",
    )

    parser.add_argument(
        "--end_date",
        required=True,
        help="End date in YYYY-MM-DD format",
    )

    args = parser.parse_args()

    try:

        start_date = datetime.strptime(args.start_date, "%Y-%m-%d").strftime("%Y-%m-%d")

        end_date = datetime.strptime(args.end_date, "%Y-%m-%d").strftime("%Y-%m-%d")

    except ValueError as e:

        raise ValueError(
            "❌ [BACKFILL] Failed to execute Google Ads backfill due to start_date and end_date not in YYYY-MM-DD format."
        ) from e

    if start_date > end_date:

        raise ValueError(
            "❌ [BACKFILL] Failed to execute Google Ads backfill due to start_date later than end_date."
        )

    print(
        "🔄 [BACKFILL] Trigger to execute Google Ads backfill for "
        f"{ACCOUNT} account of "
        f"{DEPARTMENT} department in "
        f"{COMPANY} company from "
        f"{start_date} to "
        f"{end_date} to Google Cloud project "
        f"{PROJECT}..."
    )

    # Initialize Google Secret Manager
    try:

        print(
            "🔍 [BACKFILL] Initializing Google Secret Manager client..."
        )

        google_secret_client = secretmanager.SecretManagerServiceClient(
            client_options=ClientOptions(
                api_endpoint="secretmanager.googleapis.com"
            )
        )

        print(
            "✅ [BACKFILL] Successfully initialized Google Secret Manager client."
        )

    except Exception as e:

        raise RuntimeError(
            "❌ [BACKFILL] Failed to initialize Google Secret Manager client due to "
            f"{e}."
        ) from e

    # Resolve customer_id from Google Secret Manager
    secret_customer_id = (
        f"{COMPANY}_secret_{DEPARTMENT}_google_account_id_{ACCOUNT}"
    )

    secret_customer_name = (
        f"projects/{PROJECT}/secrets/{secret_customer_id}/versions/latest"
    )

    try:

        print(
            "🔍 [BACKFILL] Retrieving Google Ads secret_customer_id "
            f"{secret_customer_id} from Google Secret Manager..."
        )

        secret_customer_response = google_secret_client.access_secret_version(
            name=secret_customer_name,
            timeout=10.0,
        )

        google_customer_id = (
            secret_customer_response.payload.data.decode("utf-8")
            .replace("-", "")
            .replace(" ", "")
            .strip()
        )

        print(
            "✅ [BACKFILL] Successfully retrieved Google Ads customer_id "
            f"{google_customer_id} from Google Secret Manager."
        )

    except Exception as e:

        raise RuntimeError(
            "❌ [BACKFILL] Failed to retrieve Google Ads customer_id from Google Secret Manager due to "
            f"{e}."
        ) from e

    # Resolve JSON credentials from Google Secret Manager
    secret_credentials_json = (
        f"{COMPANY}_secret_all_google_token_access_user"
    )

    secret_credentials_name = (
        f"projects/{PROJECT}/secrets/{secret_credentials_json}/versions/latest"
    )

    try:

        print(
            "🔍 [BACKFILL] Retrieving Google Ads secret_credentials_json "
            f"{secret_credentials_json} from Google Secret Manager..."
        )

        secret_credentials_response = google_secret_client.access_secret_version(
            name=secret_credentials_name,
        )

        google_ads_credentials = json.loads(
            secret_credentials_response.payload.data.decode("UTF-8")
        )

        print(
            "✅ [BACKFILL] Successfully retrieved Google Ads credentials from Google Secret Manager."
        )

    except Exception as e:

        raise RuntimeError(
            "❌ [BACKFILL] Failed to retrieve Google Ads credentials from Google Secret Manager due to "
            f"{e}."
        ) from e

    # Execute DAGS
    dags_google_ads(
        google_ads_credentials=google_ads_credentials,
        customer_id=google_customer_id,
        start_date=start_date,
        end_date=end_date,
    )

    # Entrypoint
if __name__ == "__main__":

    try:

        backfill()

    except Exception:

        print(
            "❌ [BACKFILL] Failed to execute Google Ads backfill due to..."
        )

        traceback.print_exc()

        sys.exit(1)
