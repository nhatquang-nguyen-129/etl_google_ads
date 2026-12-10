import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import pandas as pd

from google.ads.googleads.client import GoogleAdsClient
from google.ads.googleads.errors import GoogleAdsException
from google.auth.exceptions import RefreshError
import grpc

def extract_campaign_insights(
    google_ads_credentials: dict,
    customer_id: str,
    start_date: str,
    end_date: str,
) -> pd.DataFrame:
    """
    Extract Google Ads campaign insights
    ---
    Principles:
        1. Initialize Google Ads client
        2. Build campaign insights GAQL query
        3. Stream results with search_stream
        4. Flatten rows into records
        5. Return records as DataFrame
    ---
    Returns:
        1. pandas.DataFrame:
            Flattened Google Ads campaign insight records
    """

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

    # Make Google Ads API call for campaign insights
    rows: list[dict] = []

    batch_count = 0

    _QUERY_CAMPAIGN_INSIGHTS = f"""
        SELECT
            segments.date,
            customer.id,
            campaign.id,
            campaign.advertising_channel_type,
            metrics.impressions,
            metrics.clicks,
            metrics.cost_micros,
            metrics.conversions,
            metrics.conversions_value
        FROM campaign
        WHERE segments.date BETWEEN '{start_date}' AND '{end_date}'
    """

    try:

        print(
            "🔍 [EXTRACT] Extracting Google Ads campaign insights for customer_id "
            f"{customer_id} from start_date "
            f"{start_date} to end_date "
            f"{end_date}..."
        )

        google_ads_service = google_ads_client.get_service("GoogleAdsService")

        request = google_ads_client.get_type("SearchGoogleAdsStreamRequest")

        request.customer_id = customer_id

        request.query = _QUERY_CAMPAIGN_INSIGHTS

        stream = google_ads_service.search_stream(request=request)

        for batch in stream:

            batch_count += 1

            for row in batch.results:

                rows.append({
                    "date": row.segments.date,
                    "customer_id": row.customer.id,
                    "campaign_id": row.campaign.id,
                    "channel_type": row.campaign.advertising_channel_type.name,
                    "impressions": row.metrics.impressions,
                    "clicks": row.metrics.clicks,
                    "cost": row.metrics.cost_micros / 1_000_000,
                    "conversions": row.metrics.conversions,
                    "conversion_value": row.metrics.conversions_value,
                })

        df = pd.DataFrame(rows)

        print(
            "✅ [EXTRACT] Successfully extracted Google Ads campaign insights with "
            f"{len(df)} row(s) for customer_id "
            f"{customer_id} from "
            f"{start_date} to "
            f"{end_date} with "
            f"{batch_count} batch(es)."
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
                "❌ [EXTRACT] Failed to extract Google Ads campaign insights for customer_id "
                f"{customer_id} from "
                f"{start_date} to "
                f"{end_date} due to authentication error "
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

            error = RuntimeError(
                "⚠️ [EXTRACT] Failed to extract Google Ads campaign insights for customer_id "
                f"{customer_id} from "
                f"{start_date} to "
                f"{end_date} due to "
                f"{error_codes} with request_id "
                f"{e.request_id} then this request is eligible to retry."
            )

            error.retryable = True

            raise error from e

        # Non-retryable API error
        error = RuntimeError(
            "❌ [EXTRACT] Failed to extract Google Ads campaign insights for customer_id "
            f"{customer_id} from "
            f"{start_date} to "
            f"{end_date} due to "
            f"{error_codes} with request_id "
            f"{e.request_id} then this request is not eligible to retry."
        )

        error.retryable = False

        raise error from e

        # Expired token
    except RefreshError as e:

        error = RuntimeError(
            "❌ [EXTRACT] Failed to extract Google Ads campaign insights for customer_id "
            f"{customer_id} from "
            f"{start_date} to "
            f"{end_date} due to refresh token failure "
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
                "❌ [EXTRACT] Failed to extract Google Ads campaign insights for customer_id "
                f"{customer_id} from "
                f"{start_date} to "
                f"{end_date} due to refresh token failure "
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

            error = RuntimeError(
                "⚠️ [EXTRACT] Failed to extract Google Ads campaign insights for customer_id "
                f"{customer_id} from "
                f"{start_date} to "
                f"{end_date} due to gRPC status "
                f"{grpc_status} then this request is eligible to retry."
            )

            error.retryable = True

            raise error from e

        # Non-retryable request error
        error = RuntimeError(
            "❌ [EXTRACT] Failed to extract Google Ads campaign insights for customer_id "
            f"{customer_id} from "
            f"{start_date} to "
            f"{end_date} due to gRPC status "
            f"{grpc_status} with details "
            f"{grpc_details} then this request is not eligible to retry."
        )

        error.retryable = False

        raise error from e

        # Retryable request timeout error
    except TimeoutError as e:

        error = RuntimeError(
            "⚠️ [EXTRACT] Failed to extract Google Ads campaign insights for customer_id "
            f"{customer_id} from "
            f"{start_date} to "
            f"{end_date} due to request timeout error then this request is eligible to retry."
        )

        error.retryable = True

        raise error from e

        # Retryable request connection error
    except ConnectionError as e:

        error = RuntimeError(
            "⚠️ [EXTRACT] Failed to extract Google Ads campaign insights for customer_id "
            f"{customer_id} from "
            f"{start_date} to "
            f"{end_date} due to request connection error then this request is eligible to retry."
        )

        error.retryable = True

        raise error from e

        # Unknown non-retryable error
    except Exception as e:

        error = RuntimeError(
            "❌ [EXTRACT] Failed to extract Google Ads campaign insights for customer_id "
            f"{customer_id} from "
            f"{start_date} to "
            f"{end_date} due to "
            f"{e}."
        )

        error.retryable = False

        raise error from e
