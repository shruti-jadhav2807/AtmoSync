-- Ensures all mock arbitrage evaluations remain explicitly flagged, non-negative in costs/travel,
-- and strictly follow the documented rerouting_feasibility decision rule.
SELECT
    container_id,
    risk_status,
    net_potential_benefit_inr,
    rerouting_feasibility,
    additional_rerouting_cost_inr,
    estimated_alt_travel_hours,
    is_mock_data
FROM {{ ref('mart_market_arbitrage') }}
WHERE is_mock_data IS NOT TRUE
   OR additional_rerouting_cost_inr < 0
   OR estimated_alt_travel_hours < 0
   OR original_distance_km < 0
   OR alternative_distance_km < 0
   OR rerouting_feasibility IS DISTINCT FROM (
       CASE
           WHEN risk_status = 'HIGH_RISK' AND net_potential_benefit_inr > 0 THEN 'RECOMMENDED'
           WHEN risk_status = 'WATCH' AND net_potential_benefit_inr > 0 THEN 'MONITOR'
           ELSE 'NOT_NEEDED'
       END
   )
