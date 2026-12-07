"""Excel variance and accrual workbook built from one freight run. All data is synthetic.

Sheets:
  Assumptions       variance threshold, invoice lag and period-end cutoff (inputs the formulas use)
  Shipments         one row per shipment: billed cost and contract-rate cost (the source rows)
  Cost by Lane      monthly billed cost per lane, SUMIFS over Shipments
  Budget vs Actual  per month and lane: contract-rate budget vs billed actual, variance formulas and
                    conditional formatting where |variance %| exceeds the threshold
  Accruals          delivered by the cutoff but not yet invoiced under the lag assumption, accrued
                    at contract-rate cost
  Exceptions        shipments flagged by the cost reconciliation detectors, with owner and status

The budget is what the month's shipments cost at contract rates and the published fuel curve, the
same repricing as dbt/models/intermediate/int_shipment_costs.sql. The data has no invoice dates, so
the invoice lag is an assumption shown on the Assumptions sheet.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
from openpyxl import Workbook
from openpyxl.formatting.rule import FormulaRule
from openpyxl.styles import Font, PatternFill
from openpyxl.utils import get_column_letter
from openpyxl.workbook.defined_name import DefinedName
from openpyxl.worksheet.datavalidation import DataValidation

COST_METHOD_FAMILY = "cost_reconciliation"
STATUSES = ("Open", "In review", "Resolved")
MONEY = "#,##0.00;[Red]-#,##0.00"
PCT = "0.0%"
BOLD = Font(bold=True)
FLAG_FILL = PatternFill("solid", start_color="F8CBAD", end_color="F8CBAD")
SHEETS = ("Assumptions", "Shipments", "Cost by Lane", "Budget vs Actual", "Accruals", "Exceptions")


def priced_shipments(run_dir: Path) -> pd.DataFrame:
    """Shipments with contract-rate cost, delivery date and month."""
    shipments = pd.read_parquet(run_dir / "shipments.parquet")
    rates = pd.read_parquet(run_dir / "carrier_rates.parquet")[
        ["rate_id", "base_rate_per_cwt", "minimum_charge"]
    ].rename(columns={"base_rate_per_cwt": "contract_rate", "minimum_charge": "contract_minimum"})
    fuel = pd.read_parquet(run_dir / "fuel_surcharges.parquet")[
        ["week_start", "mode", "surcharge_rate"]
    ]
    s = shipments.merge(rates, on="rate_id", how="left")
    s["week_start"] = s.ship_date - pd.to_timedelta(s.ship_date.dt.weekday, unit="D")
    s = s.merge(fuel, on=["week_start", "mode"], how="left")
    base = (s.weight_lbs / 100 * s.contract_rate).where(
        lambda v: v > s.contract_minimum, s.contract_minimum
    )
    s["contract_cost"] = (base * (1 + s.surcharge_rate)).round(2)
    s["delivery_date"] = s.ship_date + pd.to_timedelta(s.transit_days, unit="D")
    s["month"] = s.ship_date.dt.strftime("%Y-%m")
    return s.sort_values("shipment_id").reset_index(drop=True)


def cost_exceptions(run_dir: Path) -> pd.DataFrame:
    flags = pd.read_parquet(run_dir / "anomaly_flags.parquet")
    hit = flags[(flags.method_family == COST_METHOD_FAMILY) & (flags.is_flagged == 1)]
    return (
        hit.groupby("shipment_id")
        .agg(
            methods=("method", lambda m: ", ".join(sorted(set(m)))),
            max_score=("score", "max"),
            estimated_excess_cost=("estimated_excess_cost", "max"),
        )
        .reset_index()
    )


def _header(ws, names: list[str]) -> None:
    ws.append(names)
    for cell in ws[1]:
        cell.font = BOLD
    ws.freeze_panes = "A2"
    for i, name in enumerate(names, 1):
        ws.column_dimensions[get_column_letter(i)].width = max(12, len(name) + 2)


def build_workbook(
    run_dir: Path,
    output: Path,
    threshold: float = 0.02,
    invoice_lag_days: int = 10,
    cutoff: str | None = None,
) -> dict:
    """Write the workbook and return the figures it should show, computed in pandas."""
    s = priced_shipments(run_dir)
    cutoff_ts = pd.Timestamp(cutoff) if cutoff else s.ship_date.max().normalize()
    wb = Workbook()

    a = wb.active
    a.title = "Assumptions"
    a.append(["Input", "Value", "Note"])
    a.append(
        [
            "Variance threshold",
            threshold,
            "Budget vs Actual rows beyond this |variance %| are shaded",
        ]
    )
    a.append(
        [
            "Invoice lag (days)",
            invoice_lag_days,
            "Assumed days from delivery to invoice; the data has no invoice dates",
        ]
    )
    a.append(
        [
            "Period-end cutoff",
            cutoff_ts.to_pydatetime(),
            "Accruals cover deliveries up to this date",
        ]
    )
    a.append(
        ["Data", "SYNTHETIC", f"Freight run {s.run_id.iloc[0]}; not real shipments or invoices"]
    )
    a.append(
        [
            "Budget",
            "Contract-rate cost",
            "Weight x contract rate (or minimum charge) x (1 + published fuel surcharge)",
        ]
    )
    a["B2"].number_format = PCT
    a["B4"].number_format = "yyyy-mm-dd"
    for cell in a[1]:
        cell.font = BOLD
    a.column_dimensions["A"].width, a.column_dimensions["B"].width = 22, 20
    a.column_dimensions["C"].width = 80
    for name, ref in (
        ("VarianceThreshold", "$B$2"),
        ("InvoiceLagDays", "$B$3"),
        ("Cutoff", "$B$4"),
    ):
        wb.defined_names[name] = DefinedName(name, attr_text=f"Assumptions!{ref}")

    sh = wb.create_sheet("Shipments")
    cols = [
        "shipment_id",
        "month",
        "lane_id",
        "carrier_id",
        "mode",
        "ship_date",
        "delivery_date",
        "weight_lbs",
        "billed_cost",
        "contract_cost",
    ]
    _header(sh, cols)
    for r in s.itertuples(index=False):
        sh.append(
            [
                r.shipment_id,
                r.month,
                r.lane_id,
                r.carrier_id,
                r.mode,
                r.ship_date.to_pydatetime(),
                r.delivery_date.to_pydatetime(),
                r.weight_lbs,
                r.total_cost,
                r.contract_cost,
            ]
        )
    n = len(s) + 1  # last data row
    for row in sh.iter_rows(min_row=2, min_col=6, max_col=7):
        for cell in row:
            cell.number_format = "yyyy-mm-dd"
    rng = {
        c: f"Shipments!${get_column_letter(i)}$2:${get_column_letter(i)}${n}"
        for i, c in enumerate(cols, 1)
    }

    months = sorted(s.month.unique())
    lanes = sorted(s.lane_id.unique())
    cl = wb.create_sheet("Cost by Lane")
    _header(cl, ["lane_id", *months, "Total"])
    for i, lane in enumerate(lanes, 2):
        row = [lane]
        for j, _ in enumerate(months, 2):
            col = get_column_letter(j)
            row.append(
                f"=SUMIFS({rng['billed_cost']},{rng['lane_id']},$A{i},{rng['month']},{col}$1)"
            )
        last = get_column_letter(len(months) + 1)
        row.append(f"=SUM(B{i}:{last}{i})")
        cl.append(row)
    total_row = len(lanes) + 2
    cl.append(
        ["Total"]
        + [
            f"=SUM({get_column_letter(j)}2:{get_column_letter(j)}{total_row - 1})"
            for j in range(2, len(months) + 3)
        ]
    )
    for cell in cl[total_row]:
        cell.font = BOLD
    for row in cl.iter_rows(min_row=2, min_col=2):
        for cell in row:
            cell.number_format = MONEY

    bva = wb.create_sheet("Budget vs Actual")
    _header(
        bva,
        [
            "month",
            "lane_id",
            "shipments",
            "budget_contract",
            "actual_billed",
            "variance",
            "variance_pct",
            "flag",
        ],
    )
    pairs = [
        (m, lane) for m in months for lane in lanes if ((s.month == m) & (s.lane_id == lane)).any()
    ]
    for i, (m, lane) in enumerate(pairs, 2):
        keys = f"{rng['month']},$A{i},{rng['lane_id']},$B{i}"
        bva.append(
            [
                m,
                lane,
                f"=COUNTIFS({keys})",
                f"=SUMIFS({rng['contract_cost']},{keys})",
                f"=SUMIFS({rng['billed_cost']},{keys})",
                f"=E{i}-D{i}",
                f'=IF(D{i}=0,"",F{i}/D{i})',
                f'=IF(ABS(G{i})>VarianceThreshold,"Review","")',
            ]
        )
    last_bva = len(pairs) + 1
    for row in bva.iter_rows(min_row=2, min_col=4, max_col=6):
        for cell in row:
            cell.number_format = MONEY
    for (cell,) in bva.iter_rows(min_row=2, min_col=7, max_col=7):
        cell.number_format = PCT
    bva.conditional_formatting.add(
        f"A2:H{last_bva}", FormulaRule(formula=["ABS($G2)>VarianceThreshold"], fill=FLAG_FILL)
    )

    acc = wb.create_sheet("Accruals")
    lag = pd.Timedelta(days=invoice_lag_days)
    accrued = s[(s.delivery_date <= cutoff_ts) & (s.delivery_date > cutoff_ts - lag)]
    _header(
        acc,
        [
            "shipment_id",
            "lane_id",
            "carrier_id",
            "ship_date",
            "delivery_date",
            "accrual_contract_cost",
        ],
    )
    for r in accrued.itertuples(index=False):
        acc.append(
            [
                r.shipment_id,
                r.lane_id,
                r.carrier_id,
                r.ship_date.to_pydatetime(),
                r.delivery_date.to_pydatetime(),
                r.contract_cost,
            ]
        )
    acc_total = len(accrued) + 2
    acc.append(["Total accrual", None, None, None, None, f"=SUM(F2:F{acc_total - 1})"])
    acc[f"A{acc_total}"].font = acc[f"F{acc_total}"].font = BOLD
    for row in acc.iter_rows(min_row=2, min_col=4, max_col=5):
        for cell in row:
            cell.number_format = "yyyy-mm-dd"
    for (cell,) in acc.iter_rows(min_row=2, min_col=6, max_col=6):
        cell.number_format = MONEY

    ex = wb.create_sheet("Exceptions")
    exc = cost_exceptions(run_dir).merge(s, on="shipment_id", how="left")
    _header(
        ex,
        [
            "shipment_id",
            "lane_id",
            "carrier_id",
            "ship_date",
            "methods",
            "max_score",
            "billed_cost",
            "contract_cost",
            "variance",
            "estimated_excess_cost",
            "owner",
            "status",
        ],
    )
    for i, r in enumerate(exc.itertuples(index=False), 2):
        ex.append(
            [
                r.shipment_id,
                r.lane_id,
                r.carrier_id,
                r.ship_date.to_pydatetime(),
                r.methods,
                r.max_score,
                r.total_cost,
                r.contract_cost,
                f"=G{i}-H{i}",
                r.estimated_excess_cost,
                "Unassigned",
                "Open",
            ]
        )
    status = DataValidation(type="list", formula1='"' + ",".join(STATUSES) + '"', allow_blank=False)
    ex.add_data_validation(status)
    if len(exc):
        status.add(f"L2:L{len(exc) + 1}")
    for (cell,) in ex.iter_rows(min_row=2, min_col=4, max_col=4):
        cell.number_format = "yyyy-mm-dd"
    for row in ex.iter_rows(min_row=2, min_col=7, max_col=10):
        for cell in row:
            cell.number_format = MONEY

    output.parent.mkdir(parents=True, exist_ok=True)
    wb.save(output)

    grouped = s.groupby(["month", "lane_id"]).agg(
        budget=("contract_cost", "sum"), actual=("total_cost", "sum")
    )
    pct = (grouped.actual - grouped.budget) / grouped.budget
    return {
        "output": str(output),
        "run_id": s.run_id.iloc[0],
        "shipments": len(s),
        "months": len(months),
        "lanes": len(lanes),
        "budget_rows": len(pairs),
        "budget_total": round(float(grouped.budget.sum()), 2),
        "actual_total": round(float(grouped.actual.sum()), 2),
        "rows_over_threshold": int((pct.abs() > threshold).sum()),
        "accrual_shipments": len(accrued),
        "accrual_total": round(float(accrued.contract_cost.sum()), 2),
        "exceptions": len(exc),
        "threshold": threshold,
        "invoice_lag_days": invoice_lag_days,
        "cutoff": cutoff_ts.date().isoformat(),
    }
