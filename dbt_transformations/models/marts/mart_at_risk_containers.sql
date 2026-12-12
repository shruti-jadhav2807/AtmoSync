{{
    config(
        materialized='table',
        post_hook=[
            "CREATE INDEX IF NOT EXISTS idx_mart_at_risk_status ON {{ this }} (risk_status, spoilage_risk_score DESC)"
        ]
    )
}}

-- Container-level heuristic spoilage-risk summary (NOT biologically validated shelf-life).
SELECT
    r.container_id,
    r.product,
    r.route,
    r.origin_city,
    r.destination_city,
    r.total_readings,
    r.latest_reading_utc,
    r.latest_temp_c,
    r.latest_humidity_pct,
    r.latest_vibration_g,
    r.baseline_avg_temp_c,
    r.baseline_avg_humidity_pct,
    r.latest_temp_drift_c,
    r.latest_humidity_drift_pct,
    r.latest_temp_zscore,
    r.latest_humidity_zscore,
    r.safe_temp_min_c,
    r.safe_temp_max_c,
    r.critical_temp_c,
    r.temp_slope_c_per_hr,
    r.estimated_hours_to_critical_temp,
    r.spoilage_risk_score,
    r.risk_status,
    r.is_at_risk,
    r.risk_reason,
    r.statistical_drift_anomaly_count,
    h.avg_temp_c,
    h.avg_humidity_pct,
    h.avg_vibration_g,
    h.peak_abs_temp_zscore,
    h.peak_abs_humidity_zscore
FROM {{ ref('int_container_spoilage_risk') }} AS r
INNER JOIN {{ ref('mart_container_health_summary') }} AS h
    ON r.container_id = h.container_id
