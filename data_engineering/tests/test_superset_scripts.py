"""Offline structural tests for Superset RBAC roles and extended Week 4 dashboard specs."""

from __future__ import annotations

from dashboard_visualization.create_dashboard import (
    DASHBOARD_TITLE,
    HISTORICAL_TREND_WINDOW,
    build_chart_definitions,
    build_dashboard_layout,
)
from dashboard_visualization.setup_superset import (
    ANALYST_EXTRA_PERMISSIONS,
    ANALYST_ROLE_NAME,
    FORBIDDEN_VIEWER_PERMISSIONS,
    MARTS_TABLES,
    VIEWER_READ_ONLY_PERMISSIONS,
    VIEWER_ROLE_NAME,
)


def test_superset_roles_and_scoped_marts_tables() -> None:
    assert VIEWER_ROLE_NAME == "AtmoSync Viewer"
    assert ANALYST_ROLE_NAME == "AtmoSync Analyst"
    assert MARTS_TABLES == (
        "dim_containers",
        "fct_sensor_readings",
        "mart_container_health_summary",
        "mart_at_risk_containers",
        "mart_market_arbitrage",
    )
    viewer_set = set(VIEWER_READ_ONLY_PERMISSIONS)
    for perm in FORBIDDEN_VIEWER_PERMISSIONS:
        assert perm not in viewer_set
    analyst_set = viewer_set | set(ANALYST_EXTRA_PERMISSIONS)
    assert ("can_write", "Dashboard") in analyst_set
    assert ("can_execute_sql_query", "SQLLab") in analyst_set
    assert ("can_write", "Database") not in analyst_set
    assert ("can_add", "UserDBModelView") not in analyst_set
    assert ("all_database_access", "all_database_access") not in analyst_set


def test_extended_dashboard_covers_all_17_charts_and_6_filters() -> None:
    ds_ids = {f"marts.{tbl}": idx + 1 for idx, tbl in enumerate(MARTS_TABLES)}
    specs = build_chart_definitions(ds_ids)
    names = [s["slice_name"] for s in specs]
    assert len(names) == 17
    for required in (
        "Total Sensor Readings",
        "Active Containers",
        "Average Temperature (°C)",
        "Average Humidity (%)",
        "Containers with Statistical Anomalies",
        "At-Risk Containers",
        "Total Arbitrage Opportunity (Mock INR)",
        "Temperature Trend (°C)",
        "Humidity Trend (%)",
        "Container-wise Temperature Comparison",
        "Vibration Analysis by Container",
        "Container-wise Spoilage Risk Score",
        "Statistical Anomaly Comparison",
        "Market Revenue vs. Rerouting Cost (Mock INR)",
        "Container Health Summary",
        "At-Risk Containers & Spoilage Indicators",
        "Market Arbitrage & Rerouting Opportunities (Mock Data)",
    ):
        assert required in names

    chart_ids = {name: idx + 1 for idx, name in enumerate(names)}
    position, metadata = build_dashboard_layout(chart_ids, ds_ids)
    assert position["HEADER_ID"]["meta"]["text"] == DASHBOARD_TITLE
    filter_names = [f["name"] for f in metadata["native_filter_configuration"]]
    assert filter_names == [
        "Container ID",
        "Commodity (Product)",
        "Destination",
        "Route",
        "Risk Status",
        "Time Range",
    ]

    specs_by_name = {s["slice_name"]: s for s in specs}
    assert specs_by_name["Total Sensor Readings"]["params"]["adhoc_filters"][0]["comparator"] == "No filter"
    for trend_name in ("Temperature Trend (°C)", "Humidity Trend (%)"):
        trend_spec = specs_by_name[trend_name]
        assert trend_spec["params"]["adhoc_filters"][0]["comparator"] == HISTORICAL_TREND_WINDOW
        assert trend_spec["query_context"]["queries"][0]["filters"][0]["val"] == HISTORICAL_TREND_WINDOW
