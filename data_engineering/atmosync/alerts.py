"""Configurable container risk & arbitrage alerting with deduplication and optional Slack/SMTP dispatch."""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import smtplib
import urllib.request
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from email.message import EmailMessage
from pathlib import Path
from typing import Sequence

from dotenv import load_dotenv

from data_engineering.atmosync.analytics import (
    ArbitrageEvaluation,
    ContainerRiskAssessment,
    analyze_fleet,
    fetch_records_from_db,
)
from data_engineering.atmosync.config import DEFAULT_CSV_PATH, PROJECT_ROOT
from data_engineering.atmosync.ingest import parse_and_validate_csv

logger = logging.getLogger("atmosync.alerts")

DEFAULT_LOGS_DIR = PROJECT_ROOT / "data_engineering" / "logs"
DEFAULT_ALERT_LOG_FILE = DEFAULT_LOGS_DIR / "alerts.jsonl"
DEFAULT_ALERT_STATE_FILE = DEFAULT_LOGS_DIR / "alert_state.json"
DEFAULT_ELIGIBLE_FEASIBILITIES: tuple[str, ...] = ("RECOMMENDED", "MONITOR")


@dataclass(frozen=True)
class AlertConfig:
    min_risk_score: float
    min_abs_zscore: float
    max_hours_to_critical: float
    include_watch: bool
    log_file: Path
    state_file: Path
    slack_webhook_url: str | None = None
    smtp_host: str | None = None
    smtp_port: int = 587
    smtp_user: str | None = None
    smtp_password: str | None = None
    email_from: str | None = None
    email_to: str | None = None
    enable_risk_alerts: bool = True
    enable_arbitrage_alerts: bool = True
    min_arbitrage_benefit_inr: float = 25000.0
    eligible_arbitrage_feasibilities: tuple[str, ...] = DEFAULT_ELIGIBLE_FEASIBILITIES


@dataclass(frozen=True)
class AlertEvent:
    container_id: str
    product: str
    route: str
    risk_status: str
    risk_indicator: str
    risk_score: float
    timestamp_utc: str
    reason: str
    dedup_key: str
    emitted_at_utc: str
    alert_type: str = "RISK"
    original_destination: str | None = None
    alternative_destination: str | None = None
    original_market_revenue_inr: float | None = None
    alternative_market_revenue_inr: float | None = None
    additional_rerouting_cost_inr: float | None = None
    net_potential_benefit_inr: float | None = None
    rerouting_feasibility: str | None = None
    is_mock_data: bool = True


@dataclass(frozen=True)
class AlertRunSummary:
    evaluated_containers: int
    triggered_alerts: int
    suppressed_duplicates: int
    external_channels_status: dict[str, str]
    events: tuple[AlertEvent, ...]
    evaluated_arbitrages: int = 0
    suppressed_risk_duplicates: int = 0
    suppressed_arbitrage_duplicates: int = 0


def _configure_cli_logging() -> None:
    """Configure concise CLI logging without attaching duplicate handlers across repeated calls."""
    root_logger = logging.getLogger()
    if not root_logger.handlers:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        )
    if logger.level == logging.NOTSET or logger.level > logging.INFO:
        logger.setLevel(logging.INFO)


def _parse_bool_env(name: str, default: str) -> bool:
    return os.getenv(name, default).strip().lower() in ("1", "true", "yes")


def _parse_csv_tuple_env(name: str, default: tuple[str, ...]) -> tuple[str, ...]:
    raw = os.getenv(name, "")
    if not raw.strip():
        return default
    parts = tuple(item.strip().upper() for item in raw.split(",") if item.strip())
    return parts or default


def load_alert_config(env_path: Path | None = None) -> AlertConfig:
    """Load alert thresholds and optional external channel credentials from .env / environment."""
    target = env_path or (PROJECT_ROOT / ".env")
    if target.exists():
        load_dotenv(dotenv_path=target, override=False)

    return AlertConfig(
        min_risk_score=float(os.getenv("ALERT_MIN_RISK_SCORE", "50.0")),
        min_abs_zscore=float(os.getenv("ALERT_MIN_ABS_ZSCORE", "2.0")),
        max_hours_to_critical=float(os.getenv("ALERT_MAX_HOURS_TO_CRITICAL", "24.0")),
        include_watch=_parse_bool_env("ALERT_ALLOW_WATCH", "false"),
        log_file=Path(os.getenv("ALERT_LOG_FILE", str(DEFAULT_ALERT_LOG_FILE))),
        state_file=Path(os.getenv("ALERT_STATE_FILE", str(DEFAULT_ALERT_STATE_FILE))),
        slack_webhook_url=os.getenv("ALERT_SLACK_WEBHOOK_URL") or None,
        smtp_host=os.getenv("ALERT_SMTP_HOST") or None,
        smtp_port=int(os.getenv("ALERT_SMTP_PORT", "587")),
        smtp_user=os.getenv("ALERT_SMTP_USER") or None,
        smtp_password=os.getenv("ALERT_SMTP_PASSWORD") or None,
        email_from=os.getenv("ALERT_EMAIL_FROM") or os.getenv("ALERT_SMTP_USER") or None,
        email_to=os.getenv("ALERT_EMAIL_TO") or None,
        enable_risk_alerts=_parse_bool_env("ALERT_ENABLE_RISK", "true"),
        enable_arbitrage_alerts=_parse_bool_env("ALERT_ENABLE_ARBITRAGE", "true"),
        min_arbitrage_benefit_inr=float(os.getenv("ALERT_MIN_ARBITRAGE_BENEFIT_INR", "25000.0")),
        eligible_arbitrage_feasibilities=_parse_csv_tuple_env(
            "ALERT_ELIGIBLE_FEASIBILITIES",
            DEFAULT_ELIGIBLE_FEASIBILITIES,
        ),
    )


def evaluate_alert_condition(assessment: ContainerRiskAssessment, cfg: AlertConfig) -> tuple[bool, str]:
    """Determine if a container crosses configured risk thresholds and return primary indicator."""
    if not cfg.enable_risk_alerts:
        return False, ""
    if assessment.risk_status == "HIGH_RISK" or assessment.spoilage_risk_score >= cfg.min_risk_score:
        return True, f"spoilage_risk_score={assessment.spoilage_risk_score:.2f}"
    if (
        assessment.estimated_hours_to_critical_temp is not None
        and assessment.estimated_hours_to_critical_temp <= cfg.max_hours_to_critical
    ):
        return True, f"estimated_hours_to_critical_temp={assessment.estimated_hours_to_critical_temp:.2f}h"
    if abs(assessment.latest_temp_zscore) >= cfg.min_abs_zscore:
        return True, f"latest_temp_zscore={assessment.latest_temp_zscore:.2f}"
    if cfg.include_watch and assessment.risk_status == "WATCH":
        return True, f"watch_status_score={assessment.spoilage_risk_score:.2f}"
    return False, ""


def evaluate_arbitrage_condition(arb: ArbitrageEvaluation, cfg: AlertConfig) -> tuple[bool, str]:
    """Determine if an evaluated arbitrage opportunity satisfies configurable alert criteria."""
    if not cfg.enable_arbitrage_alerts:
        return False, ""
    if not (arb.container_id and arb.container_id.strip()):
        return False, ""
    if not (arb.alternative_destination and arb.alternative_destination.strip()):
        return False, ""

    financials = (
        arb.original_market_revenue_inr,
        arb.alternative_market_revenue_inr,
        arb.additional_rerouting_cost_inr,
        arb.net_potential_benefit_inr,
    )
    if any(not isinstance(val, (int, float)) or not math.isfinite(float(val)) for val in financials):
        return False, ""
    if (
        arb.original_market_revenue_inr < 0
        or arb.alternative_market_revenue_inr < 0
        or arb.additional_rerouting_cost_inr < 0
    ):
        return False, ""

    feasibility = (arb.rerouting_feasibility or "").strip().upper()
    if feasibility not in cfg.eligible_arbitrage_feasibilities:
        return False, ""
    if arb.net_potential_benefit_inr <= 0 or arb.net_potential_benefit_inr < cfg.min_arbitrage_benefit_inr:
        return False, ""

    return (
        True,
        f"net_potential_benefit_inr={arb.net_potential_benefit_inr:.2f} (MOCK DATA, {feasibility})",
    )


def _load_state(path: Path) -> dict[str, str]:
    """Load deduplication state safely without modifying or deleting malformed files."""
    if not path.exists():
        return {}
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError as exc:
        logger.warning("Unable to read alert state file %s (%s); using empty state.", path, exc)
        return {}
    if not raw.strip():
        logger.warning("Alert state file %s is empty; using empty state.", path)
        return {}
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as exc:
        logger.warning("Invalid JSON in alert state file %s (%s); using empty state.", path, exc)
        return {}
    if not isinstance(parsed, dict):
        logger.warning(
            "Expected JSON object in alert state file %s, got %s; using empty state.",
            path,
            type(parsed).__name__,
        )
        return {}
    return {k: v for k, v in parsed.items() if isinstance(k, str) and isinstance(v, str)}


def _save_state(path: Path, state: dict[str, str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(state, indent=2, sort_keys=True), encoding="utf-8")


def format_slack_text(event: AlertEvent) -> str:
    """Render concise Slack text for risk or MOCK DATA arbitrage alert events."""
    if event.alert_type == "ARBITRAGE":
        return (
            f"[AtmoSync ARBITRAGE - MOCK DATA] Container {event.container_id} "
            f"({event.product}) | {event.original_destination} -> {event.alternative_destination} | "
            f"Orig Rev: INR {event.original_market_revenue_inr:,.2f} | "
            f"Alt Rev: INR {event.alternative_market_revenue_inr:,.2f} | "
            f"Rerouting Cost: INR {event.additional_rerouting_cost_inr:,.2f} | "
            f"Net Benefit (MOCK DATA): INR {event.net_potential_benefit_inr:,.2f} | "
            f"Feasibility: {event.rerouting_feasibility} | "
            f"Reading ts={event.timestamp_utc} | Alert ts={event.emitted_at_utc}"
        )
    return (
        f"[AtmoSync {event.risk_status}] Container {event.container_id} "
        f"({event.product}, {event.route}) | {event.risk_indicator} | "
        f"ts={event.timestamp_utc} | alert_ts={event.emitted_at_utc} | {event.reason}"
    )


def format_email_subject_and_body(event: AlertEvent) -> tuple[str, str]:
    """Render SMTP email subject and body for risk or MOCK DATA arbitrage alert events."""
    if event.alert_type == "ARBITRAGE":
        subject = (
            f"[AtmoSync ARBITRAGE - MOCK DATA] Container {event.container_id} "
            f"({event.product}) -> {event.alternative_destination}"
        )
        body = "\n".join(
            [
                "Project: AtmoSync (MOCK DATA ESTIMATE - NOT LIVE COMMERCIAL QUOTES)",
                f"Container ID: {event.container_id}",
                f"Product: {event.product}",
                f"Original Destination: {event.original_destination}",
                f"Recommended Alternative Destination: {event.alternative_destination}",
                f"Original Market Revenue (MOCK DATA): INR {event.original_market_revenue_inr:,.2f}",
                f"Alternative Market Revenue (MOCK DATA): INR {event.alternative_market_revenue_inr:,.2f}",
                f"Additional Rerouting Cost (MOCK DATA): INR {event.additional_rerouting_cost_inr:,.2f}",
                f"Net Potential Benefit (MOCK DATA): INR {event.net_potential_benefit_inr:,.2f}",
                f"Rerouting Feasibility: {event.rerouting_feasibility}",
                f"Reading Timestamp (UTC): {event.timestamp_utc}",
                f"Alert Timestamp (UTC): {event.emitted_at_utc}",
                "Disclaimer: All revenue, cost, and benefit figures are simulated MOCK DATA.",
            ]
        )
        return subject, body

    subject = f"[AtmoSync {event.risk_status}] Container {event.container_id} ({event.product})"
    body = "\n".join(
        [
            "Project: AtmoSync",
            f"Container ID: {event.container_id}",
            f"Product / Route: {event.product} / {event.route}",
            f"Risk Status: {event.risk_status}",
            f"Risk Indicator: {event.risk_indicator}",
            f"Risk Score: {event.risk_score}",
            f"Reading Timestamp (UTC): {event.timestamp_utc}",
            f"Alert Timestamp (UTC): {event.emitted_at_utc}",
            f"Reason: {event.reason}",
        ]
    )
    return subject, body


def dispatch_slack_alert(webhook_url: str, event: AlertEvent) -> None:
    payload = json.dumps({"text": format_slack_text(event)}).encode("utf-8")
    req = urllib.request.Request(
        webhook_url,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        if resp.status >= 300:
            raise RuntimeError(f"Slack webhook returned HTTP {resp.status}")


def dispatch_email_alert(cfg: AlertConfig, event: AlertEvent) -> None:
    assert cfg.smtp_host and cfg.email_from and cfg.email_to
    subject, body = format_email_subject_and_body(event)
    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = cfg.email_from
    msg["To"] = cfg.email_to
    msg.set_content(body)
    with smtplib.SMTP(cfg.smtp_host, cfg.smtp_port, timeout=15) as server:
        server.starttls()
        if cfg.smtp_user and cfg.smtp_password:
            server.login(cfg.smtp_user, cfg.smtp_password)
        server.send_message(msg)


def _record_and_dispatch_event(
    event: AlertEvent,
    state_key: str,
    state: dict[str, str],
    cfg: AlertConfig,
    send_external: bool,
    dry_run: bool,
    slack_status: str,
    email_status: str,
) -> tuple[str, str]:
    """Persist event JSONL/dedup state and dispatch external notifications if enabled."""
    if dry_run:
        return slack_status, email_status

    cfg.log_file.parent.mkdir(parents=True, exist_ok=True)
    with cfg.log_file.open("a", encoding="utf-8") as log_handle:
        log_handle.write(json.dumps(asdict(event)) + "\n")
    state[state_key] = event.dedup_key

    if send_external and cfg.slack_webhook_url:
        try:
            dispatch_slack_alert(cfg.slack_webhook_url, event)
            slack_status = "sent"
        except Exception as exc:  # noqa: BLE001
            slack_status = f"error: {exc}"
            logger.error("Slack dispatch failed for %s: %s", event.container_id, exc)

    if send_external and cfg.smtp_host and cfg.email_to:
        try:
            dispatch_email_alert(cfg, event)
            email_status = "sent"
        except Exception as exc:  # noqa: BLE001
            email_status = f"error: {exc}"
            logger.error("Email dispatch failed for %s: %s", event.container_id, exc)

    return slack_status, email_status


def process_alerts(
    assessments: Sequence[ContainerRiskAssessment],
    cfg: AlertConfig,
    send_external: bool = False,
    dry_run: bool = False,
    arbitrages: Sequence[ArbitrageEvaluation] | None = None,
) -> AlertRunSummary:
    """Evaluate risk and arbitrage assessments, deduplicate repeat alerts, log, and optionally notify."""
    state = _load_state(cfg.state_file)
    suppressed_risk = 0
    suppressed_arbitrage = 0
    emitted: list[AlertEvent] = []
    now_iso = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")

    slack_status = "disabled (ALERT_SLACK_WEBHOOK_URL not set)"
    email_status = "disabled (ALERT_SMTP_HOST / ALERT_EMAIL_TO not set)"
    if send_external and cfg.slack_webhook_url:
        slack_status = "configured"
    if send_external and cfg.smtp_host and cfg.email_to:
        email_status = "configured"

    assessment_by_cid = {item.container_id: item for item in assessments}

    for item in assessments:
        should_alert, indicator = evaluate_alert_condition(item, cfg)
        if not should_alert:
            continue

        ts_str = item.latest_reading_utc.isoformat(timespec="seconds").replace("+00:00", "Z")
        dedup_key = f"{item.container_id}|{item.risk_status}|{ts_str}"
        if state.get(item.container_id) == dedup_key:
            suppressed_risk += 1
            logger.info("Suppressed duplicate risk alert for %s (%s)", item.container_id, dedup_key)
            continue

        event = AlertEvent(
            container_id=item.container_id,
            product=item.product,
            route=item.route,
            risk_status=item.risk_status,
            risk_indicator=indicator,
            risk_score=item.spoilage_risk_score,
            timestamp_utc=ts_str,
            reason=item.risk_reason,
            dedup_key=dedup_key,
            emitted_at_utc=now_iso,
            alert_type="RISK",
        )
        emitted.append(event)
        slack_status, email_status = _record_and_dispatch_event(
            event=event,
            state_key=item.container_id,
            state=state,
            cfg=cfg,
            send_external=send_external,
            dry_run=dry_run,
            slack_status=slack_status,
            email_status=email_status,
        )

    arb_list = list(arbitrages or ())
    for arb in arb_list:
        should_alert, indicator = evaluate_arbitrage_condition(arb, cfg)
        if not should_alert:
            continue

        matched_assessment = assessment_by_cid.get(arb.container_id)
        ts_str = (
            matched_assessment.latest_reading_utc.isoformat(timespec="seconds").replace("+00:00", "Z")
            if matched_assessment is not None
            else now_iso
        )
        route = matched_assessment.route if matched_assessment is not None else f"-> {arb.original_destination}"
        dedup_key = (
            f"ARBITRAGE|{arb.container_id}|{arb.original_destination}->{arb.alternative_destination}|"
            f"{arb.rerouting_feasibility}|{arb.net_potential_benefit_inr:.2f}"
        )
        state_key = f"arbitrage:{arb.container_id}"
        if state.get(state_key) == dedup_key:
            suppressed_arbitrage += 1
            logger.info("Suppressed duplicate arbitrage alert for %s (%s)", arb.container_id, dedup_key)
            continue

        reason = (
            f"MOCK DATA arbitrage opportunity: {arb.original_destination} -> {arb.alternative_destination}, "
            f"net_benefit=INR {arb.net_potential_benefit_inr:,.2f} [{arb.rerouting_feasibility}]"
        )
        event = AlertEvent(
            container_id=arb.container_id,
            product=arb.product,
            route=route,
            risk_status=arb.risk_status,
            risk_indicator=indicator,
            risk_score=arb.spoilage_risk_score,
            timestamp_utc=ts_str,
            reason=reason,
            dedup_key=dedup_key,
            emitted_at_utc=now_iso,
            alert_type="ARBITRAGE",
            original_destination=arb.original_destination,
            alternative_destination=arb.alternative_destination,
            original_market_revenue_inr=arb.original_market_revenue_inr,
            alternative_market_revenue_inr=arb.alternative_market_revenue_inr,
            additional_rerouting_cost_inr=arb.additional_rerouting_cost_inr,
            net_potential_benefit_inr=arb.net_potential_benefit_inr,
            rerouting_feasibility=arb.rerouting_feasibility,
            is_mock_data=arb.is_mock_data,
        )
        emitted.append(event)
        slack_status, email_status = _record_and_dispatch_event(
            event=event,
            state_key=state_key,
            state=state,
            cfg=cfg,
            send_external=send_external,
            dry_run=dry_run,
            slack_status=slack_status,
            email_status=email_status,
        )

    if not dry_run and emitted:
        _save_state(cfg.state_file, state)

    evaluated_ids = {a.container_id for a in assessments} | {x.container_id for x in arb_list}
    suppressed_total = suppressed_risk + suppressed_arbitrage
    return AlertRunSummary(
        evaluated_containers=len(assessments) if assessments else len(evaluated_ids),
        triggered_alerts=len(emitted),
        suppressed_duplicates=suppressed_total,
        external_channels_status={"slack": slack_status, "email": email_status},
        events=tuple(emitted),
        evaluated_arbitrages=len(arb_list),
        suppressed_risk_duplicates=suppressed_risk,
        suppressed_arbitrage_duplicates=suppressed_arbitrage,
    )


def main(argv: Sequence[str] | None = None) -> int:
    _configure_cli_logging()
    parser = argparse.ArgumentParser(
        description="Evaluate AtmoSync container risk & mock arbitrage alerts with deduplication."
    )
    parser.add_argument("--source", choices=("csv", "db"), default="csv", help="Telemetry source (default: csv)")
    parser.add_argument("--csv", type=Path, default=DEFAULT_CSV_PATH, help="CSV path when --source csv")
    parser.add_argument("--send-external", action="store_true", help="Attempt Slack/SMTP delivery if configured")
    parser.add_argument("--dry-run", action="store_true", help="Evaluate alerts without writing state or logs")
    parser.add_argument("--reset-state", action="store_true", help="Clear deduplication state file before run")
    args = parser.parse_args(argv)

    cfg = load_alert_config()
    if args.reset_state:
        if args.dry_run:
            warning_msg = (
                "Skipping --reset-state because --dry-run is enabled; persistent alert state was not modified."
            )
            logger.warning(warning_msg)
            print(f"Warning: {warning_msg}")
        elif cfg.state_file.exists():
            cfg.state_file.unlink()
            logger.info("Cleared alert deduplication state file %s", cfg.state_file)

    records = parse_and_validate_csv(args.csv) if args.source == "csv" else fetch_records_from_db()
    assessments, arbitrages = analyze_fleet(records)
    summary = process_alerts(
        assessments,
        cfg,
        send_external=args.send_external,
        dry_run=args.dry_run,
        arbitrages=arbitrages,
    )

    print(
        f"Alert run complete: evaluated={summary.evaluated_containers}, "
        f"evaluated_arbitrages={summary.evaluated_arbitrages}, "
        f"triggered={summary.triggered_alerts}, "
        f"suppressed_duplicates={summary.suppressed_duplicates} "
        f"(Risk alerts suppressed={summary.suppressed_risk_duplicates}, "
        f"Arbitrage alerts suppressed={summary.suppressed_arbitrage_duplicates})"
    )
    print(f"External notifications: {summary.external_channels_status}")
    for ev in summary.events:
        if ev.alert_type == "ARBITRAGE":
            print(
                f"  ALERT [ARBITRAGE - MOCK DATA] {ev.container_id} ({ev.product}): "
                f"{ev.original_destination} -> {ev.alternative_destination} | "
                f"orig=INR {ev.original_market_revenue_inr:,.2f}, alt=INR {ev.alternative_market_revenue_inr:,.2f}, "
                f"cost=INR {ev.additional_rerouting_cost_inr:,.2f}, net=INR {ev.net_potential_benefit_inr:,.2f} "
                f"[{ev.rerouting_feasibility}] | alert_ts={ev.emitted_at_utc}"
            )
        else:
            print(
                f"  ALERT [{ev.risk_status}] {ev.container_id} ({ev.product}, {ev.route}) | "
                f"{ev.risk_indicator} | ts={ev.timestamp_utc} | {ev.reason}"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
