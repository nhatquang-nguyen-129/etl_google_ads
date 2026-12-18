import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import pandas as pd

from google.ads.googleads.client import GoogleAdsClient
from google.ads.googleads.errors import GoogleAdsException
from google.auth.exceptions import RefreshError
import grpc

def extract_campaign_metadata(
    google_ads_credentials: dict,
    customer_id: str,
    campaign_ids: list[str],
) -> pd.DataFrame:
    """
    Extract Google Ads campaign metadata
    ---
    Principles:
        1. Skip empty campaign ID list
        2. Initialize Google Ads client
        3. Query campaigns with search
        4. Return retryable failures via attrs
        5. Return records as DataFrame
    ---
    Returns:
        1. pandas.DataFrame:
            Flattened Google Ads campaign metadata records
    """

    # Validate input
    if not campaign_ids:

        print(
            "⚠️ [EXTRACT] Failed to extract Google Ads campaign metadata for customer_id "
            f"{customer_id} due to no input campaign_ids then extraction will be suspended."
        )

        return pd.DataFrame()

    # Initialize Google Ads client
    google_ads_config = {
        "developer_token": google_ads_credentials["developer_token"],
        "client_id": google_ads_credentials["client_id"],
        "client_secret": google_ads_credentials["client_secret"],
        "refresh_token": google_ads_credentials["refresh_token"],
        "login_customer_id": google_ads_credentials["login_customer_id"],
        "use_proto_plus": True,
    }

    try:

        print(
            "🔍 [EXTRACT] Initializing Google Ads client for customer_id "
            f"{customer_id}..."
        )

        google_ads_client = GoogleAdsClient.load_from_dict(
            google_ads_config
        )

        print(
            "✅ [EXTRACT] Successfully initialized Google Ads client."
        )

    except Exception as e:

        error = RuntimeError(
            "❌ [EXTRACT] Failed to initialize Google Ads client due to "
            f"{e}."
        )

        error.retryable = False

        raise error from e

    # Make Google Ads API call for campaign metadata
    rows: list[dict] = []

    campaign_ids_str = ", ".join(str(cid) for cid in campaign_ids)

    fields = [
        "campaign.id",
        "campaign.name",
        "campaign.status",
        "customer.id",
        "customer.currency_code",
        "customer.time_zone",
    ]

    query = (
        f"SELECT {', '.join(fields)} "
        "FROM campaign "
        f"WHERE campaign.id IN ({campaign_ids_str})"
    )

    try:

        print(
            "🔍 [EXTRACT] Extracting Google Ads campaign metadata for customer_id "
            f"{customer_id} with "
            f"{len(campaign_ids)} campaign_id(s)..."
        )

        google_ads_service = google_ads_client.get_service("GoogleAdsService")

        response = google_ads_service.search(
            customer_id=customer_id,
            query=query,
        )

        for row in response:

            campaign = row.campaign

            rows.append({
                "customer_id": str(row.customer.id),
                "campaign_id": str(campaign.id),
                "campaign_name": campaign.name,
                "campaign_status": campaign.status.name,
                "currency": row.customer.currency_code,
                "time_zone": row.customer.time_zone,
            })

        df = pd.DataFrame(rows)

        print(
            "✅ [EXTRACT] Successfully extracted Google Ads campaign metadata for customer_id "
            f"{customer_id} with "
            f"{len(df)}/{len(campaign_ids)} row(s)."
        )

        return df

    except GoogleAdsException as e:

        error_codes = []

        for failure in e.failure.errors:

            error_field = type(failure.error_code).pb(failure.error_code).WhichOneof("error_code")

            error_codes.append(
                f"{error_field}."
                f"{getattr(failure.error_code, error_field).name}"
            )

        # Expired token
        if any(
            error_code.startswith("authentication_error.")
            for error_code in error_codes
        ):

            error = RuntimeError(
                "❌ [EXTRACT] Failed to extract Google Ads campaign metadata for customer_id "
                f"{customer_id} with "
                f"{len(campaign_ids)} campaign_id(s) due to authentication error "
                f"{error_codes} with request_id "
                f"{e.request_id} then Google Ads credentials must be verified or regenerated with auth/google_ads_oauth.py."
            )

            error.retryable = False

            raise error from e

        # Retryable API error
        retryable_error_codes = {
            "internal_error.INTERNAL_ERROR",
            "internal_error.TRANSIENT_ERROR",
            "internal_error.DEADLINE_EXCEEDED",
            "quota_error.RESOURCE_EXHAUSTED",
            "quota_error.RESOURCE_TEMPORARILY_EXHAUSTED",
            "quota_error.EXCESSIVE_SHORT_TERM_QUERY_RESOURCE_CONSUMPTION",
        }

        if any(
            error_code in retryable_error_codes
            for error_code in error_codes
        ):

            print(
                "⚠️ [EXTRACT] Failed to extract Google Ads campaign metadata for customer_id "
                f"{customer_id} with "
                f"{len(campaign_ids)} campaign_id(s) due to "
                f"{error_codes} with request_id "
                f"{e.request_id} then this request is eligible to retry."
            )

            df = pd.DataFrame()

            df.attrs["failed_campaign_ids"] = list(campaign_ids)

            df.attrs["retryable"] = True

            return df

        # Non-retryable API error
        error = RuntimeError(
            "❌ [EXTRACT] Failed to extract Google Ads campaign metadata for customer_id "
            f"{customer_id} with "
            f"{len(campaign_ids)} campaign_id(s) due to "
            f"{error_codes} with request_id "
            f"{e.request_id} then this request is not eligible to retry."
        )

        error.retryable = False

        raise error from e

        # Expired token
    except RefreshError as e:

        error = RuntimeError(
            "❌ [EXTRACT] Failed to extract Google Ads campaign metadata for customer_id "
            f"{customer_id} with "
            f"{len(campaign_ids)} campaign_id(s) due to refresh token failure "
            f"{e} then Google Ads credentials must be regenerated with auth/google_ads_oauth.py."
        )

        error.retryable = False

        raise error from e

    except grpc.RpcError as e:

        grpc_status = e.code().name if callable(getattr(e, "code", None)) else "UNKNOWN"

        grpc_details = (e.details() if callable(getattr(e, "details", None)) else "") or ""

        # Expired token
        if "Getting metadata from plugin failed" in grpc_details:

            error = RuntimeError(
                "❌ [EXTRACT] Failed to extract Google Ads campaign metadata for customer_id "
                f"{customer_id} with "
                f"{len(campaign_ids)} campaign_id(s) due to refresh token failure "
                f"{grpc_details} then Google Ads credentials must be regenerated with auth/google_ads_oauth.py."
            )

            error.retryable = False

            raise error from e

        # Retryable request error
        retryable_grpc_statuses = {
            "UNAVAILABLE",
            "DEADLINE_EXCEEDED",
            "INTERNAL",
            "RESOURCE_EXHAUSTED",
        }

        if grpc_status in retryable_grpc_statuses:

            print(
                "⚠️ [EXTRACT] Failed to extract Google Ads campaign metadata for customer_id "
                f"{customer_id} with "
                f"{len(campaign_ids)} campaign_id(s) due to gRPC status "
                f"{grpc_status} then this request is eligible to retry."
            )

            df = pd.DataFrame()

            df.attrs["failed_campaign_ids"] = list(campaign_ids)

            df.attrs["retryable"] = True

            return df

        # Non-retryable request error
        error = RuntimeError(
            "❌ [EXTRACT] Failed to extract Google Ads campaign metadata for customer_id "
            f"{customer_id} with "
            f"{len(campaign_ids)} campaign_id(s) due to gRPC status "
            f"{grpc_status} with details "
            f"{grpc_details} then this request is not eligible to retry."
        )

        error.retryable = False

        raise error from e

        # Retryable request timeout error
    except TimeoutError as e:

        print(
            "⚠️ [EXTRACT] Failed to extract Google Ads campaign metadata for customer_id "
            f"{customer_id} with "
            f"{len(campaign_ids)} campaign_id(s) due to request timeout error then this request is eligible to retry."
        )

        df = pd.DataFrame()

        df.attrs["failed_campaign_ids"] = list(campaign_ids)

        df.attrs["retryable"] = True

        return df

        # Retryable request connection error
    except ConnectionError as e:

        print(
            "⚠️ [EXTRACT] Failed to extract Google Ads campaign metadata for customer_id "
            f"{customer_id} with "
            f"{len(campaign_ids)} campaign_id(s) due to request connection error then this request is eligible to retry."
        )

        df = pd.DataFrame()

        df.attrs["failed_campaign_ids"] = list(campaign_ids)

        df.attrs["retryable"] = True

        return df

        # Unknown non-retryable error
    except Exception as e:

        error = RuntimeError(
            "❌ [EXTRACT] Failed to extract Google Ads campaign metadata for customer_id "
            f"{customer_id} with "
            f"{len(campaign_ids)} campaign_id(s) due to "
            f"{e}."
        )

        error.retryable = False

        raise error from e
