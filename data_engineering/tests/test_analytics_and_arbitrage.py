"""Unit tests for AtmoSync Week 3 spoilage-risk heuristics and mock arbitrage calculations."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import psycopg
import pytest

from data_engineering.atmosync.analytics import (
    analyze_fleet,
    assess_container_risk,
    compute_linear_slope,
    estimate_hours_to_threshold,
    evaluate_arbitrage,
    fetch_records_from_db,
    load_commodity_profiles,
    load_rerouting_corridors,
)
from data_engineering.atmosync.config import DEFAULT_CSV_PATH, load_database_config
from data_engineering.atmosync.ingest import SensorReadingRecord, parse_and_validate_csv


def test_seed_profiles_and_corridors_are_marked_mock() -> None:
    profiles = load_commodity_profiles()
    corridors = load_rerouting_corridors()
    assert set(profiles) == {"avocado", "tomato", "mango", "spinach", "banana"}
    assert set(corridors) == {"C001", "C002", "C003", "C004", "C005"}
    assert all(p.is_mock_data for p in profiles.values())
    assert all(c.is_mock_data for c in corridors.values())


def test_estimate_hours_to_threshold_cases() -> None:
    assert estimate_hours_to_threshold(10.22, 10.00, 0.12) == 0.0
    assert estimate_hours_to_threshold(8.50, 10.00, 0.25) == 6.0
    assert estimate_hours_to_threshold(5.50, 10.00, -0.05) is None
    assert estimate_hours_to_threshold(5.50, 10.00, 0.01) is None


def test_linear_slope_and_synthetic_warming_scenario() -> None:
    assert compute_linear_slope([5.0, 5.2, 5.4, 5.6]) == 0.2
    profiles = load_commodity_profiles()
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    records = []
    for hour in range(18):
        temp = 6.8 if hour < 12 else 6.8 + (hour - 11) * 0.25
        records.append(
            SensorReadingRecord(
                timestamp_utc=t0 + timedelta(hours=hour),
                container_id="C999",
                product="tomato",
                route="Nashik-Delhi",
                temperature_c=round(temp, 2),
                humidity_pct=72.0,
                vibration_g=2.2,
            )
        )
    # 12 baseline values equal -> zero stddev guard should still work without ZeroDivisionError
    assessment = assess_container_risk(records, profiles["tomato"])
    assert assessment.baseline_stddev_temp_c == 0.0
    assert assessment.latest_temp_c == 8.3
    assert assessment.temp_slope_c_per_hr > 0.02
    assert assessment.estimated_hours_to_critical_temp is not None
    assert assessment.estimated_hours_to_critical_temp > 0.0


def test_real_csv_spoilage_risk_and_arbitrage_formula() -> None:
    records = parse_and_validate_csv(DEFAULT_CSV_PATH)
    assessments, arbitrages = analyze_fleet(records)
    by_id = {a.container_id: a for a in assessments}
    arb_by_id = {x.container_id: x for x in arbitrages}

    assert by_id["C002"].risk_status == "HIGH_RISK"
    assert by_id["C002"].is_at_risk is True
    assert by_id["C002"].estimated_hours_to_critical_temp == 0.0
    assert by_id["C002"].spoilage_risk_score >= 60.0

    for healthy_id in ("C003", "C004", "C005"):
        assert by_id[healthy_id].risk_status == "NORMAL"
        assert arb_by_id[healthy_id].rerouting_feasibility == "NOT_NEEDED"
        assert arb_by_id[healthy_id].net_potential_benefit_inr < 0.0

    c002_arb = arb_by_id["C002"]
    assert c002_arb.rerouting_feasibility == "RECOMMENDED"
    expected_net = round(
        c002_arb.alternative_market_revenue_inr
        - c002_arb.original_market_revenue_inr
        - c002_arb.additional_rerouting_cost_inr,
        2,
    )
    assert c002_arb.net_potential_benefit_inr == expected_net
    assert c002_arb.net_potential_benefit_inr == 303280.0
    assert c002_arb.is_mock_data is True

    # Ensure evaluate_arbitrage respects the exact formula on custom inputs
    recomputed = evaluate_arbitrage(by_id["C002"], load_commodity_profiles()["tomato"], load_rerouting_corridors()["C002"])
    assert recomputed == c002_arb


def test_humidity_breach_triggers_watch_and_monitor_feasibility() -> None:
    profiles = load_commodity_profiles()
    corridors = load_rerouting_corridors()
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    records = []
    for hour in range(13):
        hum = 65.0 + (hour % 2) * 0.4 if hour < 12 else 88.5
        records.append(
            SensorReadingRecord(
                timestamp_utc=t0 + timedelta(hours=hour),
                container_id="C001",
                product="avocado",
                route="Pune-Mumbai",
                temperature_c=5.0,
                humidity_pct=hum,
                vibration_g=2.0,
            )
        )

    assessment = assess_container_risk(records, profiles["avocado"])
    assert assessment.risk_status == "WATCH"
    assert assessment.is_at_risk is True
    assert assessment.estimated_hours_to_critical_temp is None
    assert "latest_humidity=88.50%" in assessment.risk_reason
    arb = evaluate_arbitrage(assessment, profiles["avocado"], corridors["C001"])
    assert arb.rerouting_feasibility == "MONITOR"
    assert arb.net_potential_benefit_inr > 0.0


def test_score_driven_high_risk_and_edge_skips() -> None:
    profiles = load_commodity_profiles()
    corridors = load_rerouting_corridors()
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    records = []
    # Warming mango below critical 9.5C, high z-score + safe_temp_max breach (> 8.0C)
    for hour in range(15):
        temp = 5.0 + (hour % 2) * 0.2 if hour < 12 else 8.2 + (hour - 12) * 0.45
        hum = 62.0 + (hour % 2) * 0.3 if hour < 12 else 74.0
        records.append(
            SensorReadingRecord(
                timestamp_utc=t0 + timedelta(hours=hour),
                container_id="C003",
                product="mango",
                route="Mumbai-Bengaluru",
                temperature_c=round(temp, 2),
                humidity_pct=hum,
                vibration_g=2.2,
            )
        )

    assessment = assess_container_risk(records, profiles["mango"])
    assert assessment.latest_temp_c < profiles["mango"].critical_temp_c
    assert assessment.spoilage_risk_score >= 60.0
    assert assessment.risk_status == "HIGH_RISK"
    assert assessment.estimated_hours_to_critical_temp is not None
    assert 0.0 < assessment.estimated_hours_to_critical_temp < 168.0
    arb = evaluate_arbitrage(assessment, profiles["mango"], corridors["C003"])
    assert arb.rerouting_feasibility == "RECOMMENDED"
    assert arb.net_potential_benefit_inr == round(
        arb.alternative_market_revenue_inr
        - arb.original_market_revenue_inr
        - arb.additional_rerouting_cost_inr,
        2,
    )

    unknown_rec = [
        SensorReadingRecord(
            timestamp_utc=t0,
            container_id="C998",
            product="blueberry",
            route="Test-Route",
            temperature_c=4.0,
            humidity_pct=70.0,
            vibration_g=1.5,
        )
    ]
    a_empty, arb_empty = analyze_fleet(unknown_rec, profiles=profiles, corridors=corridors)
    assert a_empty == []
    assert arb_empty == []


def test_python_and_postgresql_marts_exact_parity() -> None:
    try:
        conn = psycopg.connect(**load_database_config().connect_kwargs(), connect_timeout=3)
    except psycopg.OperationalError as exc:
        pytest.skip(f"PostgreSQL unavailable for Python-SQL parity test: {exc}")

    try:
        records = fetch_records_from_db()
        assessments, arbitrages = analyze_fleet(records)
        py_risk = {a.container_id: a for a in assessments}
        py_arb = {x.container_id: x for x in arbitrages}

        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT container_id, total_readings, latest_temp_zscore, latest_humidity_zscore,
                       temp_slope_c_per_hr, estimated_hours_to_critical_temp,
                       spoilage_risk_score, risk_status, is_at_risk
                FROM marts.mart_at_risk_containers
                ORDER BY container_id
                """
            )
            risk_rows = cur.fetchall()
            cur.execute(
                """
                SELECT container_id, original_market_revenue_inr, alternative_market_revenue_inr,
                       additional_rerouting_cost_inr, net_potential_benefit_inr, rerouting_feasibility
                FROM marts.mart_market_arbitrage
                ORDER BY container_id
                """
            )
            arb_rows = cur.fetchall()

        assert len(risk_rows) == len(py_risk) == 5
        for cid, total_r, tz, hz, slope, eta, score, status, at_risk in risk_rows:
            a = py_risk[cid]
            assert a.total_readings == total_r
            assert a.latest_temp_zscore == float(tz)
            assert a.latest_humidity_zscore == float(hz)
            assert a.temp_slope_c_per_hr == float(slope)
            assert a.estimated_hours_to_critical_temp == (float(eta) if eta is not None else None)
            assert a.spoilage_risk_score == float(score)
            assert a.risk_status == status
            assert a.is_at_risk == at_risk

        assert len(arb_rows) == len(py_arb) == 5
        for cid, orig_rev, alt_rev, cost, net_b, feas in arb_rows:
            x = py_arb[cid]
            assert x.original_market_revenue_inr == float(orig_rev)
            assert x.alternative_market_revenue_inr == float(alt_rev)
            assert x.additional_rerouting_cost_inr == float(cost)
            assert x.net_potential_benefit_inr == float(net_b)
            assert x.rerouting_feasibility == feas
    finally:
        conn.close()
