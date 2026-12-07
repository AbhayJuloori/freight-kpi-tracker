"""Run the dbt project on Snowflake and keep evidence of the run in the repository.

    python scripts/snowflake_dbt.py load --run-dir RUN      # Parquet tables -> <DB>.RAW
    (cd dbt && dbt build --target snowflake --profiles-dir .)  # staging, intermediate, marts, tests
    python scripts/snowflake_dbt.py evidence --output docs/snowflake

Connection values come only from the environment, the same variables the dbt `snowflake` target
reads: SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PRIVATE_KEY_FILE (key-pair auth; the key must
live outside the repository), optional SNOWFLAKE_ROLE, SNOWFLAKE_WAREHOUSE and
FREIGHT_SNOWFLAKE_DATABASE.

`evidence` writes what is needed to show the run happened after the account is gone: each mart as
pulled from Snowflake, a parity check of every mart against the DuckDB build of the same run, the
dbt run results, and the Snowflake query IDs of that dbt build (matched on the dbt query tag and
the invocation id in each query comment). The account identifier and user are not written.
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd

TABLES = (
    "shipments",
    "carrier_rates",
    "fuel_surcharges",
    "operational_alerts",
    "anomaly_flags",
    "anomaly_ground_truth",
)
MARTS = {  # mart -> key columns that identify a row
    "mart_lane_week_kpis": ["lane_id", "mode", "week_start"],
    "mart_alert_exposure": ["lane_id", "mode", "severity"],
    "mart_billing_exception_quality": ["anomaly_type"],
}
QUERY_TAG = "freight_kpi_dbt"
REPO = Path(__file__).resolve().parents[1]


def _database() -> str:
    return os.environ.get("FREIGHT_SNOWFLAKE_DATABASE", "FREIGHT_KPI")


def connect():
    import snowflake.connector

    missing = [
        v
        for v in ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PRIVATE_KEY_FILE")
        if not os.environ.get(v)
    ]
    if missing:
        raise SystemExit(f"set {', '.join(missing)} in the environment")
    key = Path(os.environ["SNOWFLAKE_PRIVATE_KEY_FILE"]).expanduser().resolve()
    if key.is_relative_to(REPO):
        raise SystemExit("the Snowflake private key must live outside the repository")
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        authenticator="SNOWFLAKE_JWT",
        private_key_file=str(key),
        role=os.environ.get("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
    )


def load_run(conn, run_dir: Path) -> dict[str, int]:
    """Replace <DB>.RAW tables with one run's Parquet tables; returns rows loaded per table."""
    from snowflake.connector.pandas_tools import write_pandas

    db = _database()
    cur = conn.cursor()
    cur.execute(f"create database if not exists {db}")
    cur.execute(f"create schema if not exists {db}.RAW")
    loaded = {}
    for table in TABLES:
        frame = pd.read_parquet(run_dir / f"{table}.parquet")
        frame.columns = [c.upper() for c in frame.columns]
        ok, _, rows, _ = write_pandas(
            conn,
            frame,
            table.upper(),
            database=db,
            schema="RAW",
            auto_create_table=True,
            overwrite=True,
            use_logical_type=True,
        )
        if not ok or rows != len(frame):
            raise SystemExit(f"{table}: loaded {rows} of {len(frame)} rows")
        loaded[table] = rows
    return loaded


def _normalise(frame: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    frame = frame.rename(columns=str.lower)
    for column in frame.columns:
        if "date" in column or column.endswith("_start"):
            frame[column] = pd.to_datetime(frame[column]).dt.date.astype(str)
    return frame.sort_values(keys).reset_index(drop=True)


def parity(snowflake: pd.DataFrame, duckdb: pd.DataFrame, keys: list[str]) -> dict:
    """Row-by-row comparison on the key columns; numeric columns within 1e-6 relative."""
    sf, dd = _normalise(snowflake, keys), _normalise(duckdb, keys)
    result = {"snowflake_rows": len(sf), "duckdb_rows": len(dd), "mismatched_columns": []}
    if list(sf.columns) != list(dd.columns) or len(sf) != len(dd):
        result["mismatched_columns"] = sorted(set(sf.columns) ^ set(dd.columns)) or ["<rows>"]
        result["equal"] = False
        return result
    for column in sf.columns:
        a, b = sf[column], dd[column]
        if pd.api.types.is_numeric_dtype(b) and not pd.api.types.is_bool_dtype(b):
            a, b = pd.to_numeric(a).astype(float), b.astype(float)
            same = ((a - b).abs() <= 1e-6 * b.abs().clip(lower=1.0)) | (a.isna() & b.isna())
        else:
            same = (a.astype(str) == b.astype(str)) | (a.isna() & b.isna())
        if not bool(same.all()):
            result["mismatched_columns"].append(column)
    result["equal"] = not result["mismatched_columns"]
    return result


def evidence(conn, out_dir: Path, duckdb_path: Path, run_results: Path) -> dict:
    import duckdb

    db = _database()
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "marts").mkdir(exist_ok=True)
    cur = conn.cursor()
    version, region = cur.execute("select current_version(), current_region()").fetchone()
    local = duckdb.connect(str(duckdb_path), read_only=True)
    marts = {}
    for mart, keys in MARTS.items():
        sf = cur.execute(f"select * from {db}.ANALYTICS.{mart.upper()}").fetch_pandas_all()
        dd = local.execute(f"select * from main.{mart}").df()
        marts[mart] = parity(sf, dd, keys)
        _normalise(sf, keys).to_csv(out_dir / "marts" / f"{mart}.csv", index=False)
    raw = {
        t: cur.execute(f"select count(*) from {db}.RAW.{t.upper()}").fetchone()[0] for t in TABLES
    }
    results = json.loads(run_results.read_text())
    invocation = results["metadata"]["invocation_id"]
    # dbt's default query comment carries the invocation id, so this keeps only this build's queries
    queries = cur.execute(
        f"""select query_id, query_type, execution_status, start_time, total_elapsed_time,
                   rows_produced, warehouse_size
            from table({db}.information_schema.query_history(result_limit => 10000))
            where query_tag = '{QUERY_TAG}' and query_text like '%{invocation}%'
            order by start_time"""
    ).fetch_pandas_all()
    queries.columns = [c.lower() for c in queries.columns]
    queries["start_time"] = queries["start_time"].astype(str)
    queries.to_csv(out_dir / "dbt_query_history.csv", index=False)
    summary = {
        "captured_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "snowflake_version": version,
        "snowflake_region": region,
        "database": db,
        "dbt": {
            "version": results["metadata"]["dbt_version"],
            "generated_at": results["metadata"]["generated_at"],
            "invocation_id": results["metadata"]["invocation_id"],
            "args": " ".join(
                str(results["args"].get(k, "")) for k in ("which", "target") if k in results["args"]
            ),
            "nodes": len(results["results"]),
            "status_counts": pd.Series([r["status"] for r in results["results"]])
            .value_counts()
            .to_dict(),
            "elapsed_seconds": round(results["elapsed_time"], 1),
        },
        "raw_rows": raw,
        "dbt_queries_tagged": len(queries),
        "dbt_queries_succeeded": int((queries["execution_status"] == "SUCCESS").sum()),
        "mart_parity_with_duckdb": marts,
    }
    (out_dir / "run_summary.json").write_text(json.dumps(summary, indent=2, default=str) + "\n")
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="scripts/snowflake_dbt.py")
    sub = parser.add_subparsers(dest="command", required=True)
    load = sub.add_parser("load")
    load.add_argument("--run-dir", type=Path, required=True)
    ev = sub.add_parser("evidence")
    ev.add_argument("--output", type=Path, default=Path("docs/snowflake"))
    ev.add_argument("--duckdb", type=Path, default=Path("dbt/target/freight.duckdb"))
    ev.add_argument("--run-results", type=Path, default=Path("dbt/target/run_results.json"))
    args = parser.parse_args(argv)
    conn = connect()
    try:
        if args.command == "load":
            print(json.dumps(load_run(conn, args.run_dir), indent=2))
        else:
            summary = evidence(conn, args.output, args.duckdb, args.run_results)
            print(json.dumps(summary, indent=2, default=str))
            if not all(m["equal"] for m in summary["mart_parity_with_duckdb"].values()):
                return 1
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
