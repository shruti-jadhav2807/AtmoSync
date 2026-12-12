-- Validates spoilage-risk score bounds, time-to-critical bounds, and risk_status <-> is_at_risk parity.
SELECT
    container_id,
    spoilage_risk_score,
    estimated_hours_to_critical_temp,
    risk_status,
    is_at_risk
FROM {{ ref('mart_at_risk_containers') }}
WHERE spoilage_risk_score < 0
   OR spoilage_risk_score > 100
   OR estimated_hours_to_critical_temp < 0
   OR estimated_hours_to_critical_temp > 168
   OR is_at_risk IS DISTINCT FROM (risk_status IN ('WATCH', 'HIGH_RISK'))
   OR (risk_status = 'HIGH_RISK' AND spoilage_risk_score < 60 AND latest_temp_c < critical_temp_c)
