"""The table definition and the sample file must fit together. No Snowflake needed."""

import re
from pathlib import Path

import pandas as pd

from src.transformations import normalize_dataframe

ROOT = Path(__file__).resolve().parent.parent
SETUP_SQL = (ROOT / "sql" / "setup_snowflake.sql").read_text(encoding="utf-8")
SAMPLE_FILE = ROOT / "datasets" / "source_lmc" / "dhl_outbound_sample.csv"


def table_columns() -> set[str]:
    body = re.search(r"LMC_RAW_DATA\s*\((.*)\);", SETUP_SQL, re.DOTALL).group(1)
    return {line.split()[0] for line in body.strip().splitlines()}


def test_outbound_sample_columns_exist_in_the_table():
    sample = normalize_dataframe(pd.read_csv(SAMPLE_FILE, nrows=5))

    assert set(sample.columns) - table_columns() == set()


def test_setup_sql_never_combines_or_replace_with_if_not_exists():
    # Snowflake rejects a CREATE statement that uses both.
    for statement in SETUP_SQL.upper().split(";"):
        assert not ("OR REPLACE" in statement and "IF NOT EXISTS" in statement), statement.strip()
