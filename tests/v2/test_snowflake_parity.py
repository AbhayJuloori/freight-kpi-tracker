import importlib.util
from pathlib import Path

import pandas as pd

_SPEC = importlib.util.spec_from_file_location(
    "snowflake_dbt", Path(__file__).resolve().parents[2] / "scripts" / "snowflake_dbt.py"
)
_MODULE = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_MODULE)  # snowflake imports are inside functions, so this needs no extra
parity = _MODULE.parity


def _mart():
    return pd.DataFrame(
        {
            "lane_id": ["IL-TX", "PA-OH"],
            "week_start": ["2024-06-17", "2024-03-11"],
            "shipments": [12, 3],
            "billed_cost": [24428.49, 7871.61],
        }
    )


def test_parity_ignores_column_case_row_order_and_float_noise():
    snowflake = _mart().iloc[::-1].rename(columns=str.upper)
    snowflake["BILLED_COST"] += 1e-9
    assert parity(snowflake, _mart(), ["lane_id", "week_start"])["equal"]


def test_parity_reports_the_column_that_differs():
    snowflake = _mart()
    snowflake.loc[0, "shipments"] = 13
    result = parity(snowflake, _mart(), ["lane_id", "week_start"])
    assert not result["equal"] and result["mismatched_columns"] == ["shipments"]


def test_parity_fails_on_missing_rows():
    result = parity(_mart().iloc[:1], _mart(), ["lane_id", "week_start"])
    assert not result["equal"] and result["mismatched_columns"] == ["<rows>"]
