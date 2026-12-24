import re
import unicodedata

import pandas as pd


# Carrier files that write a name in one word -> the column name in the Snowflake table.
COLUMN_ALIASES = {
    "SHIPMENTDATE": "SHIPMENT_DATE",
    "ACCOUNTNUMBER": "ACCOUNT_NUMBER",
}


def normalize_column(col_name: str) -> str:
    """Convert arbitrary names into Snowflake-ready uppercase column names."""
    s = str(col_name)
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode("utf-8")
    s = s.replace("(", "").replace(")", "")
    s = re.sub(r"\W+", "_", s)
    s = s.upper().strip("_")
    return COLUMN_ALIASES.get(s, s)


def normalize_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    """Clean dataframe column names and null values before writing to Snowflake."""
    if df is None or df.empty:
        raise ValueError("Received empty dataframe for ingestion")

    normalized = df.copy()
    normalized.columns = [normalize_column(col) for col in normalized.columns]
    normalized = normalized.where(pd.notnull(normalized), None)
    return normalized
