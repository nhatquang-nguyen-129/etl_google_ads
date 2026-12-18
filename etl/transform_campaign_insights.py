import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import pandas as pd

def transform_campaign_insights(
    df: pd.DataFrame,
) -> pd.DataFrame:
    """
    Transform Google Ads campaign insights
    ---
    Principles:
        1. Validate required input columns
        2. Cast ID columns to string
        3. Cast metric columns to numeric
        4. Convert cost into spend
        5. Derive date, year and month
    ---
    Returns:
        1. pandas.DataFrame:
            Enforced campaign insights records
    """

    # Validate input
    print(
        "🔄 [TRANSFORM] Validating column(s) for "
        f"{len(df)} row(s) of Google Ads campaign insights..."
    )

    if df.empty:

        raise ValueError(
            "❌ [TRANSFORM] Failed to validate column(s) for Google Ads campaign insights due to empty input DataFrame."
        )

    required_cols = {
        "date",
        "customer_id",
        "campaign_id",
        "impressions",
        "clicks",
        "cost",
        "conversions",
        "conversion_value",
    }

    actual_cols = {
        str(col).strip()
        for col in df.columns
    }

    missing_cols = required_cols - actual_cols

    extra_cols = actual_cols - required_cols

    print(
        "✅ [TRANSFORM] Successfully validated DataFrame for Google Ads campaign insights with "
        f"{df.shape} shape with total column(s) "
        f"{len(actual_cols)}/{len(required_cols)} column(s) including "
        f"{len(missing_cols)} missing column(s) and "
        f"{len(extra_cols)} extra column(s)."
    )

    if missing_cols:

        raise ValueError(
            "❌ [TRANSFORM] Failed to transform validated DataFrame for Google Ads campaign insights due to missing required column(s) "
            f"{sorted(missing_cols)}."
        )

    # Parse columns
    df = df.copy()

    df["customer_id"] = df["customer_id"].astype(str)

    df["campaign_id"] = df["campaign_id"].astype(str)

    # Fix metric types so every monthly table has the same schema
    df["impressions"] = pd.to_numeric(df["impressions"], errors="coerce").fillna(0).round().astype("int64")

    df["clicks"] = pd.to_numeric(df["clicks"], errors="coerce").fillna(0).round().astype("int64")

    df["spend"] = pd.to_numeric(df["cost"], errors="coerce").fillna(0).astype("float64")

    df["conversions"] = pd.to_numeric(df["conversions"], errors="coerce").fillna(0).astype("float64")

    df["conversion_value"] = pd.to_numeric(df["conversion_value"], errors="coerce").fillna(0).astype("float64")

    df = df.assign(
        date=pd.to_datetime(df["date"], errors="coerce", utc=True).dt.floor("D"),
        year=pd.to_datetime(df["date"], errors="coerce", utc=True).dt.year,
        month=pd.to_datetime(df["date"], errors="coerce", utc=True).dt.strftime("%Y-%m"),
    )

    df = df.drop(
        columns=[
            "cost",
        ],
        errors="ignore",
    )

    print(
        "✅ [TRANSFORM] Successfully transformed Google Ads campaign insights with "
        f"{len(df)} row(s)."
    )

    return df
