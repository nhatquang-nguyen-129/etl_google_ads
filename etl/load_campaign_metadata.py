import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import pandas as pd

from plugins.google_bigquery import InternalGoogleBigqueryLoader

def load_campaign_metadata(
    *,
    df: pd.DataFrame,
    direction: str,
) -> None:
    """
    Load Google Ads campaign metadata
    ---
    Principles:
        1. Skip empty input DataFrame
        2. Initialize internal BigQuery loader
        3. Set customer and campaign keys
        4. Skip table partitioning
        5. Cluster table by campaign ID
    ---
    Returns:
        None
    """

    if df.empty:

        print(
            "⚠️ [LOADER] Empty Google Ads campaign metadata DataFrame then loading will be suspended."
        )

        return

    print(
        "🔄 [LOADER] Loading Google Ads campaign metadata with "
        f"{len(df)} row(s) to Google BigQuery table "
        f"{direction}..."
    )

    loader = InternalGoogleBigqueryLoader()

    loader.load(
        df=df,
        direction=direction,
        mode="upsert",
        keys=[
            "customer_id",
            "campaign_id",
        ],
        partition=None,
        cluster=[
            "campaign_id",
        ],
    )
