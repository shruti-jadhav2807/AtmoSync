"""Unit tests for AtmoSync Week 4 alerting, dbt automation, and PostgreSQL optimization SQL."""

from __future__ import annotations

import json
import logging
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from data_engineering.atmosync.alerts import (
    AlertConfig,
    _load_state,
    dispatch_email_alert,
    dispatch_slack_alert,
    load_alert_config,
    main as alerts_main,
    process_alerts,
)
from data_engineering.atmosync.analytics import analyze_fleet, load_commodity_profiles
from data_engineering.atmosync.config import DEFAULT_CSV_PATH
from data_engineering.atmosync.ingest import SensorReadingRecord, parse_and_validate_csv
from data_engineering.atmosync.optimize_db import OPTIMIZATION_SQL_PATH, parse_explain_json
from dbt_transformations.automate_dbt import (
    AUTOMATION_LOG_PATH,
    LAST_RUN_JSON_PATH,
    build_dbt_steps,
    run_automation,
    windows_scheduler_command,
)


def test_alert_threshold_and_duplicate_suppression(tmp_path: Path) -> None:
    records = parse_and_validate_csv(DEFAULT_CSV_PATH)
    assessments, _ = analyze_fleet(records)

    cfg = AlertConfig(
        min_risk_score=50.0,
        min_abs_zscore=2.0,
        max_hours_to_critical=24.0,
        include_watch=False,
        log_file=tmp_path / "alerts.jsonl",
        state_file=tmp_path / "alert_state.json",
    )

    first = process_alerts(assessments, cfg, send_external=False, dry_run=False)
    assert first.evaluated_containers == 5
    assert first.triggered_alerts == 1
    assert first.suppressed_duplicates == 0
    assert first.events[0].container_id == "C002"
    assert first.events[0].risk_status == "HIGH_RISK"
    assert cfg.log_file.exists()
    logged = [json.loads(line) for line in cfg.log_file.read_text(encoding="utf-8").splitlines()]
    assert len(logged) == 1
    assert logged[0]["container_id"] == "C002"

    # Re-running on identical readings suppresses the duplicate alert
    second = process_alerts(assessments, cfg, send_external=False, dry_run=False)
    assert second.triggered_alerts == 0
    assert second.suppressed_duplicates == 1

    # Advancing C002 timestamp simulates a newer reading event and triggers a new alert
    next_records = list(records)
    latest_c002 = max((r for r in records if r.container_id == "C002"), key=lambda r: r.timestamp_utc)
    next_records.append(
        SensorReadingRecord(
            timestamp_utc=latest_c002.timestamp_utc + timedelta(hours=1),
            container_id="C002",
            product=latest_c002.product,
            route=latest_c002.route,
            temperature_c="10.45",
            humidity_pct="74.10",
            vibration_g="3.10",
        )
    )
    updated_assessments, _ = analyze_fleet(next_records, profiles=load_commodity_profiles())
    third = process_alerts(updated_assessments, cfg, send_external=False, dry_run=False)
    assert third.triggered_alerts == 1
    assert third.events[0].container_id == "C002"


def test_alert_external_dispatch_called_only_when_configured(tmp_path: Path) -> None:
    records = parse_and_validate_csv(DEFAULT_CSV_PATH)
    assessments, _ = analyze_fleet(records)
    cfg = AlertConfig(
        min_risk_score=50.0,
        min_abs_zscore=2.0,
        max_hours_to_critical=24.0,
        include_watch=False,
        log_file=tmp_path / "alerts.jsonl",
        state_file=tmp_path / "alert_state.json",
        slack_webhook_url="https://hooks.slack.com/services/T000/B000/XXX",
    )
    with patch("data_engineering.atmosync.alerts.dispatch_slack_alert") as mock_slack:
        summary = process_alerts(assessments, cfg, send_external=True, dry_run=False)
        assert summary.triggered_alerts == 1
        assert summary.external_channels_status["slack"] == "sent"
        assert "disabled" in summary.external_channels_status["email"]
        mock_slack.assert_called_once()


def test_dbt_automation_steps_scheduler_and_dry_run(tmp_path: Path) -> None:
    steps = build_dbt_steps(include_seed=True, select="marts", vars_json='{"drift_zscore_cutoff": 2.0}')
    assert steps[0] == ["seed"]
    assert steps[1] == ["run", "--select", "marts", "--vars", '{"drift_zscore_cutoff": 2.0}']
    assert steps[2] == ["test", "--select", "marts", "--vars", '{"drift_zscore_cutoff": 2.0}']

    sched = windows_scheduler_command(interval_hours=2)
    assert "schtasks /Create" in sched
    assert "AtmoSync_dbt_Automation" in sched

    live_before = LAST_RUN_JSON_PATH.read_text(encoding="utf-8") if LAST_RUN_JSON_PATH.exists() else None
    log_before_size = AUTOMATION_LOG_PATH.stat().st_size if AUTOMATION_LOG_PATH.exists() else 0

    iso_log = tmp_path / "automation.log"
    iso_json = tmp_path / "last_automation_run.json"
    ok, dry_results = run_automation(dry_run=True, log_file=iso_log, summary_path=iso_json)
    assert ok is True
    assert [r.status for r in dry_results] == ["DRY_RUN", "DRY_RUN", "DRY_RUN"]
    assert iso_log.exists()
    assert json.loads(iso_json.read_text(encoding="utf-8"))["overall_status"] == "DRY_RUN"

    if live_before is not None:
        assert LAST_RUN_JSON_PATH.read_text(encoding="utf-8") == live_before
    if AUTOMATION_LOG_PATH.exists():
        assert AUTOMATION_LOG_PATH.stat().st_size == log_before_size


def test_postgres_optimization_sql_and_explain_parser() -> None:
    sql_text = OPTIMIZATION_SQL_PATH.read_text(encoding="utf-8")
    assert "CREATE INDEX IF NOT EXISTS idx_sensor_readings_ts_container_cover" in sql_text
    assert "CREATE MATERIALIZED VIEW IF NOT EXISTS marts.mv_container_risk_overview" in sql_text
    assert "CLUSTER BY" not in sql_text.upper()

    sample_explain = [
        {
            "Planning Time": 0.42,
            "Execution Time": 1.15,
            "Plan": {
                "Node Type": "Limit",
                "Actual Rows": 100,
                "Plans": [{"Node Type": "Index Only Scan", "Actual Rows": 100}],
            },
        }
    ]
    parsed = parse_explain_json("indexed_default", sample_explain)
    assert parsed.execution_time_ms == 1.15
    assert parsed.node_types == ("Limit", "Index Only Scan")
    assert parsed.actual_rows == 100


def test_alerts_ignore_empty_or_single_reading_without_misleading_alert(tmp_path: Path) -> None:
    cfg = AlertConfig(
        min_risk_score=50.0,
        min_abs_zscore=2.0,
        max_hours_to_critical=24.0,
        include_watch=False,
        log_file=tmp_path / "alerts.jsonl",
        state_file=tmp_path / "alert_state.json",
    )
    empty_summary = process_alerts([], cfg, dry_run=True)
    assert empty_summary.evaluated_containers == 0
    assert empty_summary.triggered_alerts == 0

    single_rec = [
        SensorReadingRecord(
            timestamp_utc="2026-12-01T00:00:00Z",
            container_id="C888",
            product="tomato",
            route="Nashik-Delhi",
            temperature_c="7.00",
            humidity_pct="72.00",
            vibration_g="2.10",
        )
    ]
    assessments, _ = analyze_fleet(single_rec, profiles=load_commodity_profiles())
    assert len(assessments) == 1
    assert assessments[0].estimated_hours_to_critical_temp is None
    single_summary = process_alerts(assessments, cfg, dry_run=True)
    assert single_summary.triggered_alerts == 0


def _make_arbitrage_cfg(tmp_path: Path, **overrides: object) -> AlertConfig:
    defaults: dict[str, object] = {
        "min_risk_score": 50.0,
        "min_abs_zscore": 2.0,
        "max_hours_to_critical": 24.0,
        "include_watch": False,
        "log_file": tmp_path / "alerts.jsonl",
        "state_file": tmp_path / "alert_state.json",
        "enable_risk_alerts": False,
        "enable_arbitrage_alerts": True,
        "min_arbitrage_benefit_inr": 25000.0,
    }
    defaults.update(overrides)
    return AlertConfig(**defaults)  # type: ignore[arg-type]


def test_arbitrage_triggers_positive_and_respects_threshold_zero_negative_dest_and_feasibility(tmp_path: Path) -> None:
    records = parse_and_validate_csv(DEFAULT_CSV_PATH)
    assessments, arbitrages = analyze_fleet(records)
    arb_by_id = {x.container_id: x for x in arbitrages}

    # 1. Positive eligible opportunities trigger (C001 MONITOR 231,730 & C002 RECOMMENDED 303,280);
    # C003/C004/C005 have negative net benefits and NOT_NEEDED feasibility so are ignored.
    cfg = _make_arbitrage_cfg(tmp_path)
    summary = process_alerts(assessments, cfg, arbitrages=arbitrages)
    assert summary.evaluated_arbitrages == 5
    assert summary.triggered_alerts == 2
    assert {ev.container_id for ev in summary.events} == {"C001", "C002"}
    assert all(ev.alert_type == "ARBITRAGE" and ev.is_mock_data for ev in summary.events)
    assert all("MOCK DATA" in ev.risk_indicator for ev in summary.events)

    logged = [json.loads(line) for line in cfg.log_file.read_text(encoding="utf-8").splitlines()]
    assert len(logged) == 2

    # 2. Below configured threshold does not trigger (300,000 blocks C001 231,730, keeps C002 303,280)
    high_thresh_cfg = _make_arbitrage_cfg(
        tmp_path,
        log_file=tmp_path / "alerts_hi.jsonl",
        state_file=tmp_path / "state_hi.json",
        min_arbitrage_benefit_inr=300000.0,
    )
    hi_summary = process_alerts(assessments, high_thresh_cfg, arbitrages=arbitrages)
    assert [ev.container_id for ev in hi_summary.events] == ["C002"]

    # 3-6 + invalid NaN financial values: zero, negative, missing destination, ineligible feasibility, NaN
    c001 = arb_by_id["C001"]
    edge_cases = [
        replace(c001, net_potential_benefit_inr=0.0),
        arb_by_id["C003"],  # negative benefit + NOT_NEEDED
        replace(c001, alternative_destination="   "),
        replace(c001, rerouting_feasibility="NOT_NEEDED"),
        replace(c001, net_potential_benefit_inr=float("nan")),
    ]
    edge_cfg = _make_arbitrage_cfg(
        tmp_path,
        log_file=tmp_path / "alerts_edge.jsonl",
        state_file=tmp_path / "state_edge.json",
        min_arbitrage_benefit_inr=0.0,
    )
    edge_summary = process_alerts(assessments, edge_cfg, arbitrages=edge_cases)
    assert edge_summary.triggered_alerts == 0


def test_arbitrage_deduplication_suppresses_repeat_and_emits_on_meaningful_change(tmp_path: Path) -> None:
    records = parse_and_validate_csv(DEFAULT_CSV_PATH)
    assessments, arbitrages = analyze_fleet(records)
    c001_arb = next(x for x in arbitrages if x.container_id == "C001")
    cfg = _make_arbitrage_cfg(tmp_path)

    first = process_alerts(assessments, cfg, arbitrages=[c001_arb])
    assert first.triggered_alerts == 1

    # Unchanged opportunity suppressed
    second = process_alerts(assessments, cfg, arbitrages=[c001_arb])
    assert second.triggered_alerts == 0
    assert second.suppressed_duplicates == 1

    # Changed destination triggers a new alert
    changed_dest = replace(c001_arb, alternative_destination="Thane APMC")
    third = process_alerts(assessments, cfg, arbitrages=[changed_dest])
    assert third.triggered_alerts == 1

    # Changed net benefit triggers a new alert
    changed_net = replace(changed_dest, net_potential_benefit_inr=255000.0)
    fourth = process_alerts(assessments, cfg, arbitrages=[changed_net])
    assert fourth.triggered_alerts == 1


def test_arbitrage_slack_and_smtp_payloads_and_missing_credentials_graceful(tmp_path: Path, monkeypatch: object) -> None:
    records = parse_and_validate_csv(DEFAULT_CSV_PATH)
    assessments, arbitrages = analyze_fleet(records)
    c002_arb = next(x for x in arbitrages if x.container_id == "C002")

    # Risk + Arbitrage together without key collision and without external creds
    both_cfg = _make_arbitrage_cfg(
        tmp_path,
        enable_risk_alerts=True,
        enable_arbitrage_alerts=True,
        slack_webhook_url=None,
        smtp_host=None,
        email_to=None,
    )
    c002_assess = [a for a in assessments if a.container_id == "C002"]
    safe_summary = process_alerts(c002_assess, both_cfg, send_external=True, arbitrages=[c002_arb])
    assert {ev.alert_type for ev in safe_summary.events} == {"RISK", "ARBITRAGE"}
    assert "disabled" in safe_summary.external_channels_status["slack"]
    assert "disabled" in safe_summary.external_channels_status["email"]

    # Mock HTTP urlopen and smtplib.SMTP to verify actual outbound Slack JSON and email message payloads
    arb_event = next(ev for ev in safe_summary.events if ev.alert_type == "ARBITRAGE")
    ext_cfg = replace(
        both_cfg,
        slack_webhook_url="https://hooks.slack.com/services/T000/B000/MOCK",
        smtp_host="smtp.example.com",
        smtp_port=587,
        smtp_user="alerts@example.com",
        smtp_password="mock-password",
        email_from="alerts@example.com",
        email_to="ops@example.com",
    )

    mock_http_resp = MagicMock()
    mock_http_resp.status = 200
    mock_http_ctx = MagicMock()
    mock_http_ctx.__enter__.return_value = mock_http_resp
    mock_smtp_server = MagicMock()
    mock_smtp_ctx = MagicMock()
    mock_smtp_ctx.__enter__.return_value = mock_smtp_server

    with patch("data_engineering.atmosync.alerts.urllib.request.urlopen", return_value=mock_http_ctx) as mock_urlopen:
        dispatch_slack_alert(ext_cfg.slack_webhook_url or "", arb_event)
        mock_urlopen.assert_called_once()
        sent_req = mock_urlopen.call_args.args[0]
        slack_body = json.loads(sent_req.data.decode("utf-8"))["text"]
        for expected in ("AtmoSync", "MOCK DATA", "C002", "tomato", "Delhi", "Indore", "303,280.00", "RECOMMENDED"):
            assert expected in slack_body

    with patch("data_engineering.atmosync.alerts.smtplib.SMTP", return_value=mock_smtp_ctx):
        dispatch_email_alert(ext_cfg, arb_event)
        mock_smtp_server.starttls.assert_called_once()
        mock_smtp_server.send_message.assert_called_once()
        email_msg = mock_smtp_server.send_message.call_args.args[0]
        email_text = email_msg.get_content()
        assert "MOCK DATA" in email_msg["Subject"]
        for expected in (
            "AtmoSync",
            "C002",
            "tomato",
            "Delhi",
            "Indore",
            "360,000.00",
            "684,000.00",
            "20,720.00",
            "303,280.00",
            "RECOMMENDED",
            "MOCK DATA",
        ):
            assert expected in email_text

    # Verify load_alert_config picks up newly defined environment variables cleanly
    monkeypatch.setenv("ALERT_ENABLE_RISK", "false")  # type: ignore[attr-defined]
    monkeypatch.setenv("ALERT_ENABLE_ARBITRAGE", "true")  # type: ignore[attr-defined]
    monkeypatch.setenv("ALERT_MIN_ARBITRAGE_BENEFIT_INR", "75000")  # type: ignore[attr-defined]
    loaded = load_alert_config(tmp_path / "nonexistent.env")
    assert loaded.enable_risk_alerts is False
    assert loaded.enable_arbitrage_alerts is True
    assert loaded.min_arbitrage_benefit_inr == 75000.0


def test_alerts_dry_run_preserves_state_logs_and_skips_external(tmp_path: Path) -> None:
    records = parse_and_validate_csv(DEFAULT_CSV_PATH)
    assessments, arbitrages = analyze_fleet(records)

    # Case 1: Fresh paths should not be created during dry_run=True even with send_external=True
    fresh_cfg = _make_arbitrage_cfg(
        tmp_path,
        log_file=tmp_path / "fresh_alerts.jsonl",
        state_file=tmp_path / "fresh_state.json",
        enable_risk_alerts=True,
        enable_arbitrage_alerts=True,
        slack_webhook_url="https://hooks.slack.com/services/T000/B000/MOCK",
        smtp_host="smtp.example.com",
        smtp_user="alerts@example.com",
        smtp_password="mock-password",
        email_from="alerts@example.com",
        email_to="ops@example.com",
    )
    with (
        patch("data_engineering.atmosync.alerts.dispatch_slack_alert") as mock_slack,
        patch("data_engineering.atmosync.alerts.dispatch_email_alert") as mock_email,
    ):
        summary = process_alerts(
            assessments,
            fresh_cfg,
            send_external=True,
            dry_run=True,
            arbitrages=arbitrages,
        )
        assert summary.triggered_alerts == 3  # C002 RISK + C001/C002 ARBITRAGE
        assert not fresh_cfg.log_file.exists()
        assert not fresh_cfg.state_file.exists()
        mock_slack.assert_not_called()
        mock_email.assert_not_called()

    # Case 2: Existing state & log files remain byte-for-byte unchanged during dry_run=True
    existing_log = tmp_path / "existing_alerts.jsonl"
    existing_state = tmp_path / "existing_state.json"
    sentinel_log = '{"container_id": "C999"}\n'
    sentinel_state = '{\n  "C999": "C999|HIGH_RISK|2026-11-25T00:00:00Z"\n}'
    existing_log.write_text(sentinel_log, encoding="utf-8")
    existing_state.write_text(sentinel_state, encoding="utf-8")

    existing_cfg = replace(fresh_cfg, log_file=existing_log, state_file=existing_state)
    with (
        patch("data_engineering.atmosync.alerts.dispatch_slack_alert") as mock_slack,
        patch("data_engineering.atmosync.alerts.dispatch_email_alert") as mock_email,
    ):
        summary_existing = process_alerts(
            assessments,
            existing_cfg,
            send_external=True,
            dry_run=True,
            arbitrages=arbitrages,
        )
        assert summary_existing.triggered_alerts == 3
        assert existing_log.read_text(encoding="utf-8") == sentinel_log
        assert existing_state.read_text(encoding="utf-8") == sentinel_state
        mock_slack.assert_not_called()
        mock_email.assert_not_called()


def test_cli_dry_run_reset_state_preserves_state_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    state_file = tmp_path / "cli_alert_state.json"
    log_file = tmp_path / "cli_alerts.jsonl"
    sentinel_state = json.dumps({"C002": "C002|HIGH_RISK|2026-11-25T16:00:00Z"}, indent=2)
    state_file.write_text(sentinel_state, encoding="utf-8")

    monkeypatch.setenv("ALERT_STATE_FILE", str(state_file))
    monkeypatch.setenv("ALERT_LOG_FILE", str(log_file))
    monkeypatch.setenv("ALERT_ENABLE_RISK", "true")
    monkeypatch.setenv("ALERT_ENABLE_ARBITRAGE", "true")
    monkeypatch.setenv("ALERT_MIN_ARBITRAGE_BENEFIT_INR", "25000")

    root_handlers_before = len(logging.getLogger().handlers)
    rc = alerts_main(["--source", "csv", "--csv", str(DEFAULT_CSV_PATH), "--dry-run", "--reset-state"])
    captured = capsys.readouterr()

    assert rc == 0
    assert state_file.exists()
    assert state_file.read_text(encoding="utf-8") == sentinel_state
    assert not log_file.exists()
    assert "Skipping --reset-state because --dry-run is enabled" in captured.out
    assert "Risk alerts suppressed=1" in captured.out
    assert "Arbitrage alerts suppressed=0" in captured.out

    # Normal --reset-state (without --dry-run) still clears old state cleanly and does not duplicate handlers
    reset_state_file = tmp_path / "cli_reset_state.json"
    reset_log_file = tmp_path / "cli_reset_alerts.jsonl"
    reset_state_file.write_text(json.dumps({"OLD": "OLD|HIGH_RISK|2026-01-01T00:00:00Z"}), encoding="utf-8")
    monkeypatch.setenv("ALERT_STATE_FILE", str(reset_state_file))
    monkeypatch.setenv("ALERT_LOG_FILE", str(reset_log_file))

    rc_reset = alerts_main(["--source", "csv", "--csv", str(DEFAULT_CSV_PATH), "--reset-state"])
    assert rc_reset == 0
    assert len(logging.getLogger().handlers) == root_handlers_before
    persisted = json.loads(reset_state_file.read_text(encoding="utf-8"))
    assert "OLD" not in persisted
    assert "C002" in persisted
    assert "arbitrage:C002" in persisted


def test_cross_type_deduplication_and_separate_counters(tmp_path: Path) -> None:
    records = parse_and_validate_csv(DEFAULT_CSV_PATH)
    assessments, arbitrages = analyze_fleet(records)
    c002_assess = [a for a in assessments if a.container_id == "C002"]
    c002_arb = [x for x in arbitrages if x.container_id == "C002"]
    cfg = _make_arbitrage_cfg(tmp_path, enable_risk_alerts=True, enable_arbitrage_alerts=True)

    # Run 1: both RISK and ARBITRAGE emit for C002 under independent state keys
    run1 = process_alerts(c002_assess, cfg, arbitrages=c002_arb)
    assert run1.triggered_alerts == 2
    assert {ev.alert_type for ev in run1.events} == {"RISK", "ARBITRAGE"}
    assert run1.suppressed_risk_duplicates == 0
    assert run1.suppressed_arbitrage_duplicates == 0
    assert run1.suppressed_duplicates == 0
    state1 = json.loads(cfg.state_file.read_text(encoding="utf-8"))
    assert set(state1.keys()) == {"C002", "arbitrage:C002"}

    # Run 2: unchanged RISK suppressed while changed ARBITRAGE still emits
    updated_arb = [replace(c002_arb[0], net_potential_benefit_inr=345000.0)]
    run2 = process_alerts(c002_assess, cfg, arbitrages=updated_arb)
    assert run2.triggered_alerts == 1
    assert run2.events[0].alert_type == "ARBITRAGE"
    assert run2.suppressed_risk_duplicates == 1
    assert run2.suppressed_arbitrage_duplicates == 0
    assert run2.suppressed_duplicates == run2.suppressed_risk_duplicates + run2.suppressed_arbitrage_duplicates == 1

    # Run 3: unchanged updated ARBITRAGE suppressed while newer RISK reading emits
    newer_risk = [replace(c002_assess[0], latest_reading_utc=c002_assess[0].latest_reading_utc + timedelta(hours=1))]
    run3 = process_alerts(newer_risk, cfg, arbitrages=updated_arb)
    assert run3.triggered_alerts == 1
    assert run3.events[0].alert_type == "RISK"
    assert run3.suppressed_risk_duplicates == 0
    assert run3.suppressed_arbitrage_duplicates == 1
    assert run3.suppressed_duplicates == run3.suppressed_risk_duplicates + run3.suppressed_arbitrage_duplicates == 1

    # Run 4: both unchanged -> both counters increment and suppressed_duplicates == sum
    run4 = process_alerts(newer_risk, cfg, arbitrages=updated_arb)
    assert run4.triggered_alerts == 0
    assert run4.suppressed_risk_duplicates == 1
    assert run4.suppressed_arbitrage_duplicates == 1
    assert run4.suppressed_duplicates == run4.suppressed_risk_duplicates + run4.suppressed_arbitrage_duplicates == 2

    final_state = json.loads(cfg.state_file.read_text(encoding="utf-8"))
    assert final_state["C002"] == run3.events[0].dedup_key
    assert final_state["arbitrage:C002"] == run2.events[0].dedup_key


def test_load_state_handles_missing_empty_invalid_and_non_dict(tmp_path: Path) -> None:
    missing = tmp_path / "missing.json"
    assert _load_state(missing) == {}
    assert not missing.exists()

    empty_file = tmp_path / "empty.json"
    empty_file.write_text("   \n", encoding="utf-8")
    assert _load_state(empty_file) == {}
    assert empty_file.read_text(encoding="utf-8") == "   \n"

    invalid_json = tmp_path / "invalid.json"
    invalid_json.write_text("{broken json", encoding="utf-8")
    assert _load_state(invalid_json) == {}
    assert invalid_json.read_text(encoding="utf-8") == "{broken json"

    for idx, payload in enumerate(('["C001", "C002"]', '"not-a-dict"', "123", "null")):
        non_dict = tmp_path / f"non_dict_{idx}.json"
        non_dict.write_text(payload, encoding="utf-8")
        assert _load_state(non_dict) == {}
        assert non_dict.read_text(encoding="utf-8") == payload

    valid_dict = tmp_path / "valid.json"
    valid_dict.write_text(json.dumps({"C002": "key", "bad": 42}), encoding="utf-8")
    assert _load_state(valid_dict) == {"C002": "key"}
