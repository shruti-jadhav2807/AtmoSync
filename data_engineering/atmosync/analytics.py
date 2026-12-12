"""Spoilage-risk heuristic scoring and mock market arbitrage analytics for AtmoSync.

All time-to-threshold estimates and market arbitrage values are transparent
statistical/mock demonstrations loaded from dbt seed CSVs (not biologically
validated shelf-life models or live commercial quotes).

Key documented assumptions:
- Baseline window: first 12 chronological readings per container.
- Thermal drift slope: OLS linear slope across trailing 12 readings (assuming 1h spacing).
- Time-to-critical-temperature: linear projection capped at 168.0h only when upward slope >= 0.02 C/hr.
- Spoilage risk score (0-100): bounded heuristic combining temperature/humidity |z-scores|,
  safe/critical thermal band breaches, and drift anomaly frequency + upward slope.
- Market arbitrage preservation factors (mock): HIGH_RISK uses commodity salvage_value_ratio_if_at_risk,
  WATCH uses 0.85, and NORMAL uses 1.00.
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import statistics
from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Iterable, Sequence

from data_engineering.atmosync.config import DEFAULT_CSV_PATH, PROJECT_ROOT, DatabaseConfig
from data_engineering.atmosync.db import get_connection
from data_engineering.atmosync.ingest import SensorReadingRecord, parse_and_validate_csv

logger = logging.getLogger("atmosync.analytics")

DEFAULT_COMMODITY_PROFILES_PATH = (
    PROJECT_ROOT / "dbt_transformations" / "seeds" / "mock_commodity_market_profiles.csv"
)
DEFAULT_REROUTE_CORRIDORS_PATH = (
    PROJECT_ROOT / "dbt_transformations" / "seeds" / "mock_rerouting_corridors.csv"
)


@dataclass(frozen=True)
class CommodityProfile:
    """Mock commodity thermal bounds and market pricing assumptions."""

    product: str
    safe_temp_min_c: float
    safe_temp_max_c: float
    critical_temp_c: float
    safe_humidity_min_pct: float
    safe_humidity_max_pct: float
    standard_payload_kg: float
    orig_market_price_inr_per_kg: float
    salvage_value_ratio_if_at_risk: float
    is_mock_data: bool


@dataclass(frozen=True)
class ReroutingCorridor:
    """Mock original vs. alternative market distance and diversion cost assumptions."""

    container_id: str
    original_route: str
    original_destination: str
    original_total_distance_km: float
    assumed_remaining_transit_hours: float
    assumed_avg_speed_kmph: float
    alternative_market_city: str
    alternative_distance_km: float
    alternative_market_price_multiplier: float
    reroute_cost_per_km_inr: float
    diversion_handling_fee_inr: float
    is_mock_data: bool


@dataclass(frozen=True)
class ContainerRiskAssessment:
    """Container-level statistical drift and heuristic spoilage-risk summary."""

    container_id: str
    product: str
    route: str
    total_readings: int
    latest_reading_utc: datetime
    latest_temp_c: float
    latest_humidity_pct: float
    latest_vibration_g: float
    baseline_avg_temp_c: float
    baseline_stddev_temp_c: float
    baseline_avg_humidity_pct: float
    baseline_stddev_humidity_pct: float
    latest_temp_drift_c: float
    latest_humidity_drift_pct: float
    latest_temp_zscore: float
    latest_humidity_zscore: float
    statistical_drift_anomaly_count: int
    critical_temp_c: float
    temp_slope_c_per_hr: float
    estimated_hours_to_critical_temp: float | None
    spoilage_risk_score: float
    risk_status: str
    is_at_risk: bool
    risk_reason: str


@dataclass(frozen=True)
class ArbitrageEvaluation:
    """Transparent mock alternative-market and rerouting net-benefit calculation."""

    container_id: str
    product: str
    original_destination: str
    alternative_destination: str
    original_distance_km: float
    alternative_distance_km: float
    estimated_alt_travel_hours: float
    assumed_remaining_transit_hours: float
    estimated_hours_to_critical_temp: float | None
    risk_status: str
    spoilage_risk_score: float
    original_market_revenue_inr: float
    alternative_market_revenue_inr: float
    additional_rerouting_cost_inr: float
    net_potential_benefit_inr: float
    rerouting_feasibility: str
    is_mock_data: bool


def load_commodity_profiles(path: Path = DEFAULT_COMMODITY_PROFILES_PATH) -> dict[str, CommodityProfile]:
    """Load mock commodity operational bands and pricing assumptions by product."""
    profiles: dict[str, CommodityProfile] = {}
    with path.open("r", newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            product = row["product"].strip().lower()
            profiles[product] = CommodityProfile(
                product=product,
                safe_temp_min_c=float(row["safe_temp_min_c"]),
                safe_temp_max_c=float(row["safe_temp_max_c"]),
                critical_temp_c=float(row["critical_temp_c"]),
                safe_humidity_min_pct=float(row["safe_humidity_min_pct"]),
                safe_humidity_max_pct=float(row["safe_humidity_max_pct"]),
                standard_payload_kg=float(row["standard_payload_kg"]),
                orig_market_price_inr_per_kg=float(row["orig_market_price_inr_per_kg"]),
                salvage_value_ratio_if_at_risk=float(row["salvage_value_ratio_if_at_risk"]),
                is_mock_data=row["is_mock_data"].strip().lower() == "true",
            )
    return profiles


def load_rerouting_corridors(path: Path = DEFAULT_REROUTE_CORRIDORS_PATH) -> dict[str, ReroutingCorridor]:
    """Load mock original vs. alternative market diversion parameters by container."""
    corridors: dict[str, ReroutingCorridor] = {}
    with path.open("r", newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            cid = row["container_id"].strip()
            corridors[cid] = ReroutingCorridor(
                container_id=cid,
                original_route=row["original_route"].strip(),
                original_destination=row["original_destination"].strip(),
                original_total_distance_km=float(row["original_total_distance_km"]),
                assumed_remaining_transit_hours=float(row["assumed_remaining_transit_hours"]),
                assumed_avg_speed_kmph=float(row["assumed_avg_speed_kmph"]),
                alternative_market_city=row["alternative_market_city"].strip(),
                alternative_distance_km=float(row["alternative_distance_km"]),
                alternative_market_price_multiplier=float(row["alternative_market_price_multiplier"]),
                reroute_cost_per_km_inr=float(row["reroute_cost_per_km_inr"]),
                diversion_handling_fee_inr=float(row["diversion_handling_fee_inr"]),
                is_mock_data=row["is_mock_data"].strip().lower() == "true",
            )
    return corridors


def _round_half_up(value: float, decimals: int) -> float:
    """Round half away from zero to match PostgreSQL NUMERIC ROUND(x, decimals)."""
    quant = Decimal("1") if decimals <= 0 else Decimal(f"1e-{decimals}")
    return float(Decimal(str(value)).quantize(quant, rounding=ROUND_HALF_UP))


def compute_linear_slope(values: Sequence[float]) -> float:
    """Compute OLS slope (units per reading step) for chronologically ordered values."""
    n = len(values)
    if n < 2:
        return 0.0
    x_mean = (n - 1) / 2.0
    y_mean = sum(values) / n
    denom = sum((idx - x_mean) ** 2 for idx in range(n))
    if denom == 0.0:
        return 0.0
    numer = sum((idx - x_mean) * (val - y_mean) for idx, val in enumerate(values))
    return _round_half_up(numer / denom, 4)


def estimate_hours_to_threshold(
    latest_temp_c: float,
    critical_temp_c: float,
    temp_slope_c_per_hr: float,
    min_positive_slope: float = 0.02,
    max_horizon_hours: float = 168.0,
) -> float | None:
    """Estimate hours until critical_temp_c via linear drift heuristic (NOT biological shelf-life).

    Returns:
        0.0 if critical_temp_c is already breached, capped positive hours when upward drift
        exceeds min_positive_slope, or None when temperature is stable or cooling.
    """
    if latest_temp_c >= critical_temp_c:
        return 0.0
    if temp_slope_c_per_hr < min_positive_slope:
        return None
    est = (critical_temp_c - latest_temp_c) / temp_slope_c_per_hr
    return _round_half_up(min(est, max_horizon_hours), 2)


def assess_container_risk(
    records: Sequence[SensorReadingRecord],
    profile: CommodityProfile,
    baseline_window: int = 12,
    slope_window: int = 12,
    zscore_cutoff: float = 2.0,
) -> ContainerRiskAssessment:
    """Assess baseline deviation, upward drift slope, and heuristic spoilage risk for one container."""
    ordered = sorted(records, key=lambda r: r.timestamp_utc)
    if not ordered:
        raise ValueError("Cannot assess risk on empty record list")

    baseline_slice = ordered[:baseline_window]
    temps_base = [float(r.temperature_c) for r in baseline_slice]
    hums_base = [float(r.humidity_pct) for r in baseline_slice]

    base_temp_avg = _round_half_up(statistics.fmean(temps_base), 2)
    base_temp_std = _round_half_up(statistics.stdev(temps_base), 4) if len(temps_base) > 1 else 0.0
    base_hum_avg = _round_half_up(statistics.fmean(hums_base), 2)
    base_hum_std = _round_half_up(statistics.stdev(hums_base), 4) if len(hums_base) > 1 else 0.0

    anomaly_count = 0
    latest_temp_z = 0.0
    latest_hum_z = 0.0
    for rec in ordered:
        tz = _round_half_up((float(rec.temperature_c) - base_temp_avg) / base_temp_std, 2) if base_temp_std else 0.0
        hz = _round_half_up((float(rec.humidity_pct) - base_hum_avg) / base_hum_std, 2) if base_hum_std else 0.0
        if abs(tz) >= zscore_cutoff or abs(hz) >= zscore_cutoff:
            anomaly_count += 1
        latest_temp_z = tz
        latest_hum_z = hz

    latest = ordered[-1]
    latest_temp = float(latest.temperature_c)
    latest_hum = float(latest.humidity_pct)
    latest_vib = float(latest.vibration_g)

    slope_slice = [float(r.temperature_c) for r in ordered[-slope_window:]]
    temp_slope = compute_linear_slope(slope_slice)
    est_hours = estimate_hours_to_threshold(latest_temp, profile.critical_temp_c, temp_slope)

    z_temp_pts = min(40.0, abs(latest_temp_z) * 8.0)
    z_hum_pts = min(20.0, abs(latest_hum_z) * 5.0)
    if latest_temp >= profile.critical_temp_c:
        band_pts = 25.0
    elif latest_temp > profile.safe_temp_max_c:
        band_pts = 12.5
    else:
        band_pts = 0.0
    freq_slope_pts = min(
        15.0,
        (anomaly_count / len(ordered)) * 25.0 + max(0.0, temp_slope * 40.0),
    )
    risk_score = _round_half_up(z_temp_pts + z_hum_pts + band_pts + freq_slope_pts, 2)
    humidity_out_of_band = (
        latest_hum < profile.safe_humidity_min_pct
        or latest_hum > profile.safe_humidity_max_pct
    )

    if risk_score >= 60.0 or latest_temp >= profile.critical_temp_c:
        risk_status = "HIGH_RISK"
    elif risk_score >= 20.0 or anomaly_count >= 5 or latest_temp > profile.safe_temp_max_c or humidity_out_of_band:
        risk_status = "WATCH"
    else:
        risk_status = "NORMAL"

    reasons: list[str] = []
    if latest_temp >= profile.critical_temp_c:
        reasons.append(f"latest_temp={latest_temp:.2f}C >= critical={profile.critical_temp_c:.2f}C")
    elif latest_temp > profile.safe_temp_max_c:
        reasons.append(f"latest_temp={latest_temp:.2f}C > safe_max={profile.safe_temp_max_c:.2f}C")
    if humidity_out_of_band:
        reasons.append(
            f"latest_humidity={latest_hum:.2f}% outside [{profile.safe_humidity_min_pct:.0f}%, {profile.safe_humidity_max_pct:.0f}%]"
        )
    if abs(latest_temp_z) >= zscore_cutoff:
        reasons.append(f"temp_zscore={latest_temp_z:.2f}")
    if abs(latest_hum_z) >= zscore_cutoff:
        reasons.append(f"humidity_zscore={latest_hum_z:.2f}")
    if temp_slope >= 0.02:
        reasons.append(f"upward_temp_slope=+{temp_slope:.3f}C/hr")
    if anomaly_count >= 5:
        reasons.append(f"drift_anomalies={anomaly_count}/{len(ordered)}")
    reason_text = "; ".join(reasons) if reasons else "Within baseline and operational limits"

    return ContainerRiskAssessment(
        container_id=latest.container_id,
        product=latest.product.lower(),
        route=latest.route,
        total_readings=len(ordered),
        latest_reading_utc=latest.timestamp_utc,
        latest_temp_c=latest_temp,
        latest_humidity_pct=latest_hum,
        latest_vibration_g=latest_vib,
        baseline_avg_temp_c=base_temp_avg,
        baseline_stddev_temp_c=base_temp_std,
        baseline_avg_humidity_pct=base_hum_avg,
        baseline_stddev_humidity_pct=base_hum_std,
        latest_temp_drift_c=_round_half_up(latest_temp - base_temp_avg, 2),
        latest_humidity_drift_pct=_round_half_up(latest_hum - base_hum_avg, 2),
        latest_temp_zscore=latest_temp_z,
        latest_humidity_zscore=latest_hum_z,
        statistical_drift_anomaly_count=anomaly_count,
        critical_temp_c=profile.critical_temp_c,
        temp_slope_c_per_hr=temp_slope,
        estimated_hours_to_critical_temp=est_hours,
        spoilage_risk_score=risk_score,
        risk_status=risk_status,
        is_at_risk=risk_status in ("HIGH_RISK", "WATCH"),
        risk_reason=reason_text,
    )


def evaluate_arbitrage(
    assessment: ContainerRiskAssessment,
    profile: CommodityProfile,
    corridor: ReroutingCorridor,
) -> ArbitrageEvaluation:
    """Calculate transparent mock Net Potential Benefit for alternative-market rerouting.

    Formula:
        Net Potential Benefit = Alternative Market Revenue
                                - Original Market Revenue
                                - Additional Rerouting Cost
    """
    est_alt_hours = _round_half_up(corridor.alternative_distance_km / corridor.assumed_avg_speed_kmph, 2)

    if assessment.risk_status == "HIGH_RISK":
        preservation_factor = profile.salvage_value_ratio_if_at_risk
    elif assessment.risk_status == "WATCH":
        preservation_factor = 0.85
    else:
        preservation_factor = 1.00

    base_value = profile.standard_payload_kg * profile.orig_market_price_inr_per_kg
    orig_revenue = _round_half_up(base_value * preservation_factor, 2)
    alt_revenue = _round_half_up(base_value * corridor.alternative_market_price_multiplier, 2)
    reroute_cost = _round_half_up(
        corridor.alternative_distance_km * corridor.reroute_cost_per_km_inr
        + corridor.diversion_handling_fee_inr,
        2,
    )
    net_benefit = _round_half_up(alt_revenue - orig_revenue - reroute_cost, 2)

    if assessment.risk_status == "HIGH_RISK" and net_benefit > 0:
        feasibility = "RECOMMENDED"
    elif assessment.risk_status == "WATCH" and net_benefit > 0:
        feasibility = "MONITOR"
    else:
        feasibility = "NOT_NEEDED"

    return ArbitrageEvaluation(
        container_id=assessment.container_id,
        product=assessment.product,
        original_destination=corridor.original_destination,
        alternative_destination=corridor.alternative_market_city,
        original_distance_km=corridor.original_total_distance_km,
        alternative_distance_km=corridor.alternative_distance_km,
        estimated_alt_travel_hours=est_alt_hours,
        assumed_remaining_transit_hours=corridor.assumed_remaining_transit_hours,
        estimated_hours_to_critical_temp=assessment.estimated_hours_to_critical_temp,
        risk_status=assessment.risk_status,
        spoilage_risk_score=assessment.spoilage_risk_score,
        original_market_revenue_inr=orig_revenue,
        alternative_market_revenue_inr=alt_revenue,
        additional_rerouting_cost_inr=reroute_cost,
        net_potential_benefit_inr=net_benefit,
        rerouting_feasibility=feasibility,
        is_mock_data=profile.is_mock_data and corridor.is_mock_data,
    )


def fetch_records_from_db(db_config: DatabaseConfig | None = None) -> list[SensorReadingRecord]:
    """Read raw telemetry rows from public.sensor_readings as validated records."""
    with get_connection(db_config) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT timestamp_utc, container_id, product, route,
                       temperature_c, humidity_pct, vibration_g
                FROM public.sensor_readings
                ORDER BY container_id, timestamp_utc, reading_id;
                """
            )
            rows = cur.fetchall()
    return [
        SensorReadingRecord(
            timestamp_utc=r[0],
            container_id=r[1],
            product=r[2],
            route=r[3],
            temperature_c=r[4],
            humidity_pct=r[5],
            vibration_g=r[6],
        )
        for r in rows
    ]


def analyze_fleet(
    records: Iterable[SensorReadingRecord],
    profiles: dict[str, CommodityProfile] | None = None,
    corridors: dict[str, ReroutingCorridor] | None = None,
) -> tuple[list[ContainerRiskAssessment], list[ArbitrageEvaluation]]:
    """Run container spoilage-risk and mock arbitrage evaluation across a fleet."""
    prof_map = profiles or load_commodity_profiles()
    corr_map = corridors or load_rerouting_corridors()

    grouped: dict[str, list[SensorReadingRecord]] = defaultdict(list)
    for rec in records:
        grouped[rec.container_id].append(rec)

    assessments: list[ContainerRiskAssessment] = []
    arbitrages: list[ArbitrageEvaluation] = []
    for cid in sorted(grouped):
        ordered = sorted(grouped[cid], key=lambda r: r.timestamp_utc)
        product_key = ordered[-1].product.strip().lower()
        profile = prof_map.get(product_key)
        if profile is None:
            logger.warning("Skipping container %s: missing commodity profile for %r", cid, product_key)
            continue
        assessment = assess_container_risk(ordered, profile)
        assessments.append(assessment)
        if cid in corr_map:
            arbitrages.append(evaluate_arbitrage(assessment, profile, corr_map[cid]))

    assessments.sort(key=lambda a: (-a.spoilage_risk_score, a.container_id))
    arbitrages.sort(key=lambda a: (-a.net_potential_benefit_inr, a.container_id))
    return assessments, arbitrages


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run AtmoSync spoilage-risk & mock arbitrage analysis.")
    parser.add_argument("--source", choices=("csv", "db"), default="csv", help="Telemetry source (default: csv)")
    parser.add_argument("--csv", type=Path, default=DEFAULT_CSV_PATH, help="CSV path when --source csv")
    parser.add_argument("--json", action="store_true", help="Output structured JSON instead of summary text")
    args = parser.parse_args(argv)

    records = parse_and_validate_csv(args.csv) if args.source == "csv" else fetch_records_from_db()
    assessments, arbitrages = analyze_fleet(records)

    if args.json:
        payload = {
            "disclaimer": "Statistical risk heuristics and MOCK sample pricing/corridor data only.",
            "assessments": [
                {**asdict(a), "latest_reading_utc": a.latest_reading_utc.isoformat()}
                for a in assessments
            ],
            "arbitrage": [asdict(x) for x in arbitrages],
        }
        print(json.dumps(payload, indent=2))
        return 0

    print("=== AtmoSync Fleet Spoilage-Risk & Mock Arbitrage Analysis ===")
    print("Note: Heuristic drift indicators + MOCK/SAMPLE market figures only.")
    for a in assessments:
        eta = "N/A (stable)" if a.estimated_hours_to_critical_temp is None else f"{a.estimated_hours_to_critical_temp:.2f}h"
        print(
            f"- {a.container_id} ({a.product}, {a.route}): status={a.risk_status}, "
            f"score={a.spoilage_risk_score:.2f}, temp={a.latest_temp_c:.2f}C (z={a.latest_temp_zscore:.2f}), "
            f"slope={a.temp_slope_c_per_hr:+.4f}C/hr, est_to_crit={eta} | {a.risk_reason}"
        )
    print("\n--- Mock Alternative-Market Arbitrage Opportunities ---")
    for arb in arbitrages:
        print(
            f"- {arb.container_id} ({arb.product}): {arb.original_destination} -> {arb.alternative_destination} "
            f"({arb.alternative_distance_km:.0f} km / {arb.estimated_alt_travel_hours:.1f}h) | "
            f"net_benefit=INR {arb.net_potential_benefit_inr:,.2f} [{arb.rerouting_feasibility}]"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
