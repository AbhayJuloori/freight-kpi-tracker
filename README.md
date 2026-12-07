# Freight KPI Tracker v2

[![CI](https://github.com/AbhayJuloori/freight-kpi-tracker/actions/workflows/ci.yml/badge.svg)](https://github.com/AbhayJuloori/freight-kpi-tracker/actions/workflows/ci.yml)

**Project page:** [abhayjuloori.github.io/work/freight-kpi-tracker](https://abhayjuloori.github.io/work/freight-kpi-tracker/), an investigation workbench built on the accepted evidence run below.

Freight v2 is a portable freight-operations investigation system. It turns one validated
network snapshot into reproducible cost baselines, normalized exception evidence, held-out
evaluation, and a ranked operational review queue. The public portfolio consumes a bounded
static evidence bundle; it does not require Snowflake, Power BI, a hosted database, an API key,
or a live Python service.

The original Snowflake/Power BI implementation remains documented as project history. It is not
the current runtime.

![Project page workbench: network view, ranked review list, evidence for the selected review, and the precision/recall trade-off](docs/images/workbench.png)

## What the system does

```text
FAF5 lane/mode distribution prior or deterministic test fixture
  -> time-versioned carrier rates + weekly fuel scenario + normal shipments
  -> isolated typed anomaly injection and separate ground truth
  -> immutable Parquet/JSON run with SHA-256 manifest
  -> baseline-only expected-cost model
  -> calibration-selected detectors
  -> held-out evaluation
  -> transparent alert prioritization
  -> validated static portfolio evidence
```

The analytical windows are fixed:

- baseline: 2023-01-02 through 2023-12-31;
- calibration: 2024-01-01 through 2024-03-31;
- held-out evaluation: 2024-04-01 through 2024-06-30.

Every carrier/lane/mode rate calendar has six contiguous effective periods. Every shipment must
resolve exactly one active rate version and one mode/week fuel record. Missing, overlapping, or
duplicate temporal keys fail validation.

## Accepted evidence run

The accepted public run is `2c9e22a8-27ff-4231-b164-f235b3f5a4bd`, generated from the local
`faf5_2022_2024.csv` distribution source and 75,000 synthetic shipment invoices. The source file
and every run artifact are checksum-bound in the manifest.

Held-out evaluation at the calibration-selected operating point:

| Metric | Result |
|---|---:|
| Evaluation shipments | 12,500 |
| Precision | 98.3% |
| Recall | 100.0% |
| F1 | 0.991 |
| False-positive rate | 0.36% |
| Review volume | 2,162 (17.30%) |
| False negatives | 0 |
| Estimated excess-cost coverage | 100.0% |

These are exception-detection metrics, not predicted-cause classification metrics. Per-anomaly
tables are one-vs-rest. The selected configuration was chosen only from calibration data using
the recorded cost-aware rule; evaluation metrics were computed afterward.

![Held-out confusion matrix](docs/images/confusion_matrix_heldout.png)

The chart is drawn from the accepted run's `evaluation.json` by `scripts/readme_figures.py`.

## Leakage and aggregation controls

- Normal operations are constructed before anomaly injection.
- Operational shipments never contain `is_anomaly`, cause labels, or generated `expected_*`
  counterfactual columns.
- Cost anomalies cannot mechanically alter service outcomes; only the typed service injector can.
- Baseline statistics are fit on the baseline window only and carry a tamper-detecting fingerprint.
- Rolling signals use strictly preceding observed weeks.
- Evaluation rows cannot change baseline or calibration assignments.
- The evaluator requires the exact shipment x six-detector matrix and fixed method-family
  semantics.
- Lane-week deviation remains contextual group evidence and cannot independently send every
  shipment in a lane-week to review.
- A direct service-level rule identifies late shipments at least two days beyond the mode contract;
  carrier service trends remain a separate, strictly trailing signal.
- Shipment KPIs deduplicate `shipment_id`; group evidence deduplicates `evidence_unit_id`; method
  agreement counts distinct method families. The 75,000/78,814 historical join-fan-out failure is
  preserved as a regression test.

See [methodology](docs/methodology.md), [model card](docs/model-card.md), and
[known v1 defects](docs/history/known-v1-defects.md).

## Fuel and source boundary

FAF5 data seeds supported lane and mode distributions. It does not provide the synthetic carrier
invoices displayed by the project. `tons_2024` is a static scenario prior for the full synthetic
run, not a time-varying historical predictor.

Fuel is a deterministic synthetic weekly diesel-index curve with smooth seasonal and trend
components. It contains 78 distinct weekly values per mode and is explicitly **not observed EIA
data**. The exact curve basis is stored on every fuel row. A future observed-data adapter would
need its own source checksum before the project could make an observed-fuel claim.

## Install and run

Requires Python 3.11 or 3.12.

```bash
make install
make test
make lint

# Small deterministic fixture
make fixture

# Full FAF5-seeded immutable run
.venv-v2/bin/freight-v2 build \
  --seed-source FAF5 \
  --faf5-path data/raw/faf5_2022_2024.csv \
  --rows 75000 \
  --output artifacts/runs

# Accept, validate, and export one run
.venv-v2/bin/freight-v2 accept --artifact-root artifacts/runs --latest
.venv-v2/bin/freight-v2 validate --artifact-root artifacts/runs --run accepted
make export-portfolio \
  PORTFOLIO_DATA='/absolute/path/to/portfolio/public/data/freight/v2'
```

New builds are immutable and refuse to overwrite an existing run. Public export is staged and
validated before atomically replacing the exact target bundle.

## dbt models

`dbt/` holds a dbt project over one run's Parquet tables. The same SQL runs on two targets: `dev`,
a local DuckDB file (what CI runs), and `snowflake` (see [Snowflake run](#snowflake-run) below).

DAG: six `stg_*` views over the run tables, then `int_shipment_costs`, then three marts:
`mart_lane_week_kpis`, `mart_alert_exposure` and `mart_billing_exception_quality`. Model docs are dbt `{% docs %}` blocks in `dbt/models/docs.md`; `dbt docs generate` builds the catalog.

- `int_shipment_costs` reprices every shipment. The contract base cost is the greater of weight x
  rate per cwt and the minimum charge. The fuel surcharge comes from the published curve for the
  shipment's mode and week. A variance over $0.02 from the unrounded contract cost is a billing
  exception: billing rounds base, fuel and total, each by at most half a cent, so a correct
  invoice stays within about 1.6 cents. The data has no distance, so the unit cost is cost per lb,
  not cost per mile.
- `mart_lane_week_kpis` adds detector exposure per lane-week: shipments flagged by any detector,
  shipments scoring 0.8 to 1.0 of a detector threshold, and the highest score-to-threshold ratio.
- `mart_alert_exposure` matches shipments to alerts on lane, mode, carrier scope and window, and
  counts each shipment once per lane, mode and severity when windows overlap.
- Tests: `unique`, `not_null` and `accepted_values` on keys and enums, plus `relationships` from
  shipments to rate cards and from flags to shipments. A custom `unique_combination` test checks
  mart grains. Singular tests check three things: billed components add up, the lane-week mart
  keeps every shipment and dollar, and no clean shipment is a billing exception (within two cents of contract).

```bash
make fixture
make dbt        # installs the [dbt] extra, then dbt build: 10 models, 27 tests
```

On the 5,000-shipment fixture (`dbt/results/billing_exception_quality.csv`, written by the
build), the repricing rule marks 270 shipments. Every one is an injected
anomaly, and none of the 4,653 clean shipments is marked. It catches all carrier overcharge (75),
duplicate fuel surcharge (49), persistent lane drift (60) and rate card override (49) anomalies.
It catches 37 of 49 weight-class mismatches. Service deterioration and data-quality corruption
are not billing errors, and the rule does not target them. The generator bills with the same
contract formula, so this checks the warehouse logic, not detector skill on real invoices. CI
runs `make dbt` after the tests.

### Snowflake run

`make dbt-snowflake` loads the fixture run's six Parquet tables into `FREIGHT_KPI.RAW` with the
Snowflake connector (`write_pandas`), runs `dbt build --target snowflake`, then writes evidence to
`docs/snowflake/` (`scripts/snowflake_dbt.py`, kept outside the `freight_v2` package so the
runtime never imports Snowflake). Auth is key-pair: the account, user and
private-key path come from the environment, and the key must live outside the repository. CI does
not run it.

To run on both targets, the marts use `sum(case when ...)` instead of DuckDB's aggregate `filter`
clause, and the CSV export hook runs only on DuckDB.

Run on 2026-12-07 (Snowflake 10.43.102, AWS us-east-2, X-Small warehouse, dbt 1.12.8):

- RAW load: 5,000 shipments, 288 rate cards, 234 fuel weeks, 323 alerts, 30,000 detector flags and
  5,000 ground-truth rows.
- `dbt build`: 37 of 37 nodes passed (10 models, 27 tests) in 7.5 s.
- Parity: every row and column of all three marts pulled back from Snowflake matches the DuckDB
  build of the same run (906 lane-week rows, 27 alert-exposure rows, 8 anomaly-type rows; numbers
  within 1e-6 relative).

The evidence stays in the repository after the trial account ends:

- `docs/snowflake/run_summary.json`: versions, row counts, dbt status counts and the parity result.
- `docs/snowflake/marts/*.csv`: the marts as pulled from Snowflake.
- `docs/snowflake/dbt_query_history.csv`: the 40 Snowflake query IDs that build issued, all
  successful, from `information_schema.query_history` filtered on the dbt query tag and the
  invocation id that `query-comment` writes into each query.
- `docs/snowflake/snowsight_lane_week_mart.jpg`: the lane-week mart queried in Snowsight.

The account identifier and user are not written to these files.

## Excel variance and accrual workbook

`make workbook` writes `results/freight_variance.xlsx` from one fixture run
([`src/freight_v2/workbook.py`](src/freight_v2/workbook.py)). Every figure in it comes from the
synthetic run, and the Assumptions sheet says so.

| Sheet | Contents |
|---|---|
| Assumptions | Variance threshold (2%), invoice lag (10 days) and period-end cutoff, as named cells the formulas read (`VarianceThreshold`, `InvoiceLagDays`, `Cutoff`) |
| Shipments | One row per shipment with billed cost and contract-rate cost, the source rows for every formula |
| Cost by Lane | Billed cost per lane and month as `SUMIFS` over Shipments, with row and column totals |
| Budget vs Actual | Per month and lane: contract-rate budget, billed actual, variance and variance %, all formulas; a `Review` flag and conditional shading where the variance % exceeds the threshold |
| Accruals | Shipments delivered by the cutoff but inside the invoice lag, so not yet invoiced, accrued at contract-rate cost, with a `SUM` total |
| Exceptions | Shipments flagged by the cost reconciliation detectors (IQR, robust residual), with billed vs contract variance, an owner column and a status drop-down (Open, In review, Resolved) |

The budget is what each month's shipments cost at contract rates and the published fuel curve, the
same repricing as `int_shipment_costs`. The data has no invoice dates, so the 10-day invoice lag is
an assumption you can change on the Assumptions sheet.

```bash
make fixture
make workbook   # installs the [excel] extra (openpyxl), then writes the workbook
```

On the 5,000-shipment fixture (4 lanes, 18 months, cutoff 2024-06-30):

- Billed cost is $3,738,574.41 against a contract-rate budget of $3,688,071.14, $50,503.27 (1.4%) over.
- 27 of 72 lane-months exceed the 2% threshold.
- 80 shipments delivered in the last 10 days accrue $54,195.60.
- 249 shipments sit on the exceptions sheet.

The formulas were checked by recalculating the workbook with the `formulas` package. The grand
total, the accrual total and the 27 review flags matched the pandas figures above. Tests open the
workbook and check the sheet names, the formula cells, the conditional formatting rule, the named
inputs, the status validation and the row counts against the run.

## Secure partner data exchange

`freight-v2 exchange-export` and `exchange-import` ([`src/freight_v2/exchange.py`](src/freight_v2/exchange.py))
move one run's shipments to a partner and back with these controls:

- **Masking.** Shipment, carrier and rate IDs become salted SHA-256 digests. City names are dropped and only states are kept. The run has no free-text contact fields, so city is the most specific location detail it carries.
- **Encryption.** The Parquet extract is encrypted with Fernet (AES-128-CBC with an HMAC-SHA256 tag), so a changed byte fails decryption.
- **Manifest.** It records row count, columns, cost and weight totals, SHA-256 of the plaintext and the ciphertext, and an HMAC-SHA256 signature keyed with the exchange key. Someone without the key cannot edit the manifest to match a tampered file.
- **Secrets.** The key comes from `FREIGHT_EXCHANGE_KEY` and the salt from `FREIGHT_EXCHANGE_SALT`. Neither is written to disk or committed. `make exchange-demo` generates a throwaway pair for one shell.

**Failure behavior.** Import runs these checks in order and stops at the first failure. It then exits with status 1, names the check, and writes nothing to the output folder:

1. Manifest signature. Fails on an edited manifest or the wrong key.
2. Ciphertext checksum.
3. Fernet decryption. Fails on the wrong key or a tampered token.
4. Plaintext checksum.
5. Row count and totals against the manifest.
6. With `--source-run-dir`: row count, totals and the set of masked shipment IDs against the source run.

A load that drops or duplicates rows, or changes a cost, fails reconciliation instead of loading partly.

```bash
make fixture
make exchange-demo   # export, then import and reconcile against the source run
```

On the 5,000-shipment fixture, all nine checks pass: 5,000 rows, total cost $3,738,574.41 and
weight 45,329,790.4 lbs match the source, and 0 masked IDs differ. Tests cover:

- a round trip;
- masked IDs and dropped cities in the extract, with no raw IDs in the ciphertext or manifest;
- a tampered file, caught by its checksum;
- a tampered file with a recomputed checksum, caught by the signature;
- a wrong key;
- a signed manifest whose row count disagrees with the file;
- a source run with one row missing;
- missing environment secrets;
- a failed CLI import, which writes no output.

## Current and historical stack

Current: Python 3.11, pandas, NumPy, PyArrow/Parquet, DuckDB as an optional embedded analytical
dependency, dbt models and tests (DuckDB in CI, also run on Snowflake), pytest, and Ruff. The public interface is a statically hosted Next.js application.

Historical: Snowflake warehousing, SQL analytical views, Power BI-ready extracts, and a Dash
dashboard. The expired trial account and removed key are not runtime requirements. See
[historical architecture](docs/history/snowflake-powerbi.md).

## Limitations

- Shipment invoices, carrier behavior, rate schedules, fuel history, and anomalies are synthetic.
- FAF5 contributes distribution priors, not observed shipment labels or invoices.
- The public snapshot is static and supports three prevalidated sensitivity states.
- Detector flags identify review-worthy exceptions; they do not prove billing intent or causality.
- Session decisions in the portfolio are local and reset on reload.
