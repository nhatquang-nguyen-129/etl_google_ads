import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import pandas as pd

def transform_campaign_metadata(
    df: pd.DataFrame
) -> pd.DataFrame:
    """
    Transform Google Ads campaign metadata
    ---
    Principles:
        1. Validate required input columns
        2. Copy DataFrame before changes
        3. Add constant Google platform
        4. Split campaign name by pipe
        5. Fill missing parts with unknown
    ---
    Returns:
        1. pandas.DataFrame:
            Enforced campaign metadata records
    """

    # Validate input
    print(
        "🔄 [TRANSFORM] Validating column(s) for "
        f"{len(df)} row(s) of Google Ads campaign metadata..."
    )

    if df.empty:

        raise ValueError(
            "❌ [TRANSFORM] Failed to validate column(s) for Google Ads campaign metadata due to empty input DataFrame."
        )

    required_cols = {
        "customer_id",
        "campaign_id",
        "campaign_name",
    }

    actual_cols = {
        str(col).strip()
        for col in df.columns
    }

    missing_cols = required_cols - actual_cols

    extra_cols = actual_cols - required_cols

    print(
        "✅ [TRANSFORM] Successfully validated DataFrame for Google Ads campaign metadata with "
        f"{df.shape} shape with total column(s) "
        f"{len(actual_cols)}/{len(required_cols)} column(s) including "
        f"{len(missing_cols)} missing column(s) and "
        f"{len(extra_cols)} extra column(s)."
    )

    if missing_cols:

        raise ValueError(
            "❌ [TRANSFORM] Failed to transform validated DataFrame for Google Ads campaign metadata due to missing required column(s) "
            f"{sorted(missing_cols)}."
        )

    df = df.copy()

    df["platform"] = "Google"

    df = df.assign(
        objective=df["campaign_name"].fillna("").str.split("|").str[0].fillna("unknown"),
        budget_group=df["campaign_name"].fillna("").str.split("|").str[1].fillna("unknown"),
        region=df["campaign_name"].fillna("").str.split("|").str[2].fillna("unknown"),
        category_level_1=df["campaign_name"].fillna("").str.split("|").str[3].fillna("unknown"),
        optimization=df["campaign_name"].fillna("").str.split("|").str[6].fillna("unknown"),
        track=df["campaign_name"].fillna("").str.split("|").str[7].fillna("unknown"),
        pillar=df["campaign_name"].fillna("").str.split("|").str[8].fillna("unknown"),
        group=df["campaign_name"].fillna("").str.split("|").str[9].fillna("unknown"),
    )

    print(
        "✅ [TRANSFORM] Successfully transformed Google Ads campaign metadata with "
        f"{len(df)} row(s)."
    )

    return df
