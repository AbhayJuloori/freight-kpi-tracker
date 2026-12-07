"""Tests for the Excel variance, accrual and exceptions workbook."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest
from openpyxl import load_workbook

from freight_v2.config import SeedSource
from freight_v2.run_builder import build_run
from freight_v2.workbook import SHEETS, STATUSES, build_workbook, priced_shipments


@pytest.fixture(scope="module")
def built(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, dict, object]:
    run_dir = build_run(
        artifact_root=tmp_path_factory.mktemp("workbook-runs"),
        seed_source=SeedSource.TEST,
        rows=500,
        random_seed=611,
        anomaly_seed=612,
        fixture_name="workbook",
    )
    output = tmp_path_factory.mktemp("workbook") / "variance.xlsx"
    summary = build_workbook(run_dir, output, threshold=0.02, invoice_lag_days=10)
    return run_dir, summary, load_workbook(output)


def test_sheet_names(built):
    _, _, wb = built
    assert tuple(wb.sheetnames) == SHEETS


def test_row_counts_match_the_run(built):
    run_dir, summary, wb = built
    shipments = pd.read_parquet(run_dir / "shipments.parquet")
    assert wb["Shipments"].max_row - 1 == len(shipments) == summary["shipments"]
    assert wb["Budget vs Actual"].max_row - 1 == summary["budget_rows"]
    assert wb["Cost by Lane"].max_row == summary["lanes"] + 2  # header and total row
    assert wb["Accruals"].max_row == summary["accrual_shipments"] + 2
    assert wb["Exceptions"].max_row - 1 == summary["exceptions"] > 0


def test_variance_cells_are_formulas(built):
    _, _, wb = built
    bva = wb["Budget vs Actual"]
    assert bva["D2"].value.startswith("=SUMIFS(Shipments!$J$2:")
    assert bva["E2"].value.startswith("=SUMIFS(Shipments!$I$2:")
    assert bva["F2"].value == "=E2-D2"
    assert bva["G2"].value == '=IF(D2=0,"",F2/D2)'
    assert bva["H2"].value == '=IF(ABS(G2)>VarianceThreshold,"Review","")'
    rules = [r for cf in bva.conditional_formatting for r in cf.rules]
    assert rules and rules[0].formula == ["ABS($G2)>VarianceThreshold"]
    assert wb["Cost by Lane"]["B2"].value.startswith("=SUMIFS(")
    accruals = wb["Accruals"]
    assert accruals.cell(accruals.max_row, 6).value.startswith("=SUM(F2:")


def test_named_inputs_and_status_validation(built):
    _, _, wb = built
    assert {"VarianceThreshold", "InvoiceLagDays", "Cutoff"} <= set(wb.defined_names)
    assert wb["Assumptions"]["B2"].value == 0.02
    assert wb["Assumptions"]["B5"].value == "SYNTHETIC"
    validations = wb["Exceptions"].data_validations.dataValidation
    assert validations and validations[0].formula1 == '"' + ",".join(STATUSES) + '"'
    assert {c.value for c in wb["Exceptions"]["L"][1:]} == {"Open"}


def test_accruals_follow_the_lag_rule(built):
    run_dir, summary, _ = built
    s = priced_shipments(run_dir)
    cutoff = pd.Timestamp(summary["cutoff"])
    window = s[(s.delivery_date <= cutoff) & (s.delivery_date > cutoff - pd.Timedelta(days=10))]
    assert len(window) == summary["accrual_shipments"]
    assert round(window.contract_cost.sum(), 2) == summary["accrual_total"]


def test_contract_cost_matches_billed_cost_for_clean_shipments(built):
    run_dir, _, _ = built
    s = priced_shipments(run_dir)
    truth = pd.read_parquet(run_dir / "anomaly_ground_truth.parquet")
    clean = s[~s.shipment_id.isin(truth.loc[truth.is_anomaly.astype(bool), "shipment_id"])]
    assert ((clean.total_cost - clean.contract_cost).abs() <= 0.02).mean() > 0.99
