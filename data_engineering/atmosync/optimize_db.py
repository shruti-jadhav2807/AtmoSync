"""Apply and benchmark PostgreSQL 16 indexes and materialized views for AtmoSync."""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Sequence

from data_engineering.atmosync.config import PROJECT_ROOT, DatabaseConfig
from data_engineering.atmosync.db import get_connection

OPTIMIZATION_SQL_PATH = (
    PROJECT_ROOT / "data_engineering" / "sql" / "002_optimize_indexes_and_matviews.sql"
)


@dataclass(frozen=True)
class ExplainSummary:
    label: str
    execution_time_ms: float
    planning_time_ms: float
    node_types: tuple[str, ...]
    actual_rows: int


def extract_node_types(plan_node: dict[str, Any]) -> list[str]:
    """Recursively collect PostgreSQL EXPLAIN plan node types."""
    nodes = [str(plan_node.get("Node Type", "Unknown"))]
    for child in plan_node.get("Plans", []) or []:
        nodes.extend(extract_node_types(child))
    return nodes


def parse_explain_json(label: str, explain_payload: list[dict[str, Any]]) -> ExplainSummary:
    """Parse PostgreSQL EXPLAIN (ANALYZE, FORMAT JSON) output into structured metrics."""
    root = explain_payload[0]
    plan = root["Plan"]
    return ExplainSummary(
        label=label,
        execution_time_ms=round(float(root.get("Execution Time", 0.0)), 3),
        planning_time_ms=round(float(root.get("Planning Time", 0.0)), 3),
        node_types=tuple(extract_node_types(plan)),
        actual_rows=int(plan.get("Actual Rows", 0)),
    )


def apply_optimizations(
    sql_path: Path = OPTIMIZATION_SQL_PATH,
    db_config: DatabaseConfig | None = None,
) -> None:
    """Execute idempotent PostgreSQL optimization DDL and ANALYZE statements."""
    sql_text = sql_path.read_text(encoding="utf-8")
    with get_connection(db_config) as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(sql_text)


def benchmark_query_plans(db_config: DatabaseConfig | None = None) -> list[ExplainSummary]:
    """Run read-only EXPLAIN ANALYZE comparisons on representative AtmoSync queries."""
    query = """
    SELECT container_id, timestamp_utc, temperature_c, humidity_pct, vibration_g
    FROM public.sensor_readings
    WHERE timestamp_utc >= NOW() - INTERVAL '365 days'
    ORDER BY timestamp_utc DESC, container_id
    LIMIT 100
    """
    summaries: list[ExplainSummary] = []
    with get_connection(db_config) as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute("SET LOCAL enable_indexscan = off; SET LOCAL enable_indexonlyscan = off; SET LOCAL enable_bitmapscan = off;")
                cur.execute(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {query}")
                seq_raw = cur.fetchone()[0]
                summaries.append(parse_explain_json("seq_scan_forced", seq_raw))

        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {query}")
                idx_raw = cur.fetchone()[0]
                summaries.append(parse_explain_json("indexed_default", idx_raw))

        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute("SELECT to_regclass('marts.mv_container_risk_overview') IS NOT NULL;")
                has_mv = bool(cur.fetchone()[0])
                if has_mv:
                    cur.execute(
                        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "
                        "SELECT * FROM marts.mv_container_risk_overview WHERE is_at_risk IS TRUE"
                    )
                    mv_raw = cur.fetchone()[0]
                    summaries.append(parse_explain_json("mv_container_risk_overview", mv_raw))
    return summaries


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Apply and benchmark AtmoSync PostgreSQL optimizations.")
    parser.add_argument("--apply", action="store_true", help="Apply 002_optimize_indexes_and_matviews.sql")
    parser.add_argument("--benchmark", action="store_true", help="Run read-only EXPLAIN ANALYZE benchmarks")
    parser.add_argument("--print-sql", action="store_true", help="Print optimization SQL and exit")
    args = parser.parse_args(argv)

    if args.print_sql or (not args.apply and not args.benchmark):
        print(OPTIMIZATION_SQL_PATH.read_text(encoding="utf-8"))
        return 0

    if args.apply:
        apply_optimizations()
        print(f"Applied PostgreSQL optimizations from {OPTIMIZATION_SQL_PATH.name}")

    if args.benchmark:
        results = benchmark_query_plans()
        print(json.dumps([r.__dict__ for r in results], indent=2))

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
