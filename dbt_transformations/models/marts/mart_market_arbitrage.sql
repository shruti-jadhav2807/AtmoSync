{{
    config(
        materialized='table',
        post_hook=[
            "CREATE INDEX IF NOT EXISTS idx_mart_arbitrage_benefit ON {{ this }} (rerouting_feasibility, net_potential_benefit_inr DESC)"
        ]
    )
}}

-- Transparent MOCK market-arbitrage and rerouting evaluation.
-- Formula: Net Potential Benefit = Alternative Market Revenue - Original Market Revenue - Additional Rerouting Cost
WITH base_eval AS (
    SELECT
        r.container_id,
        r.product,
        c.original_route,
        c.original_destination,
        c.alternative_market_city AS alternative_destination,
        c.original_total_distance_km::numeric(10, 2) AS original_distance_km,
        c.alternative_distance_km::numeric(10, 2) AS alternative_distance_km,
        ROUND(
            (c.alternative_distance_km::numeric / NULLIF(c.assumed_avg_speed_kmph::numeric, 0)),
            2
        ) AS estimated_alt_travel_hours,
        c.assumed_remaining_transit_hours::numeric(8, 2) AS assumed_remaining_transit_hours,
        r.estimated_hours_to_critical_temp,
        r.risk_status,
        r.is_at_risk,
        r.spoilage_risk_score,
        r.latest_temp_c,
        r.critical_temp_c,
        p.standard_payload_kg::numeric(12, 2) AS standard_payload_kg,
        p.orig_market_price_inr_per_kg::numeric(10, 2) AS orig_market_price_inr_per_kg,
        ROUND(
            (
                p.standard_payload_kg
                * p.orig_market_price_inr_per_kg
                * CASE
                    WHEN r.risk_status = 'HIGH_RISK' THEN p.salvage_value_ratio_if_at_risk
                    WHEN r.risk_status = 'WATCH' THEN 0.85
                    ELSE 1.00
                  END
            )::numeric,
            2
        ) AS original_market_revenue_inr,
        ROUND(
            (
                p.standard_payload_kg
                * p.orig_market_price_inr_per_kg
                * c.alternative_market_price_multiplier
            )::numeric,
            2
        ) AS alternative_market_revenue_inr,
        ROUND(
            (
                c.alternative_distance_km * c.reroute_cost_per_km_inr
                + c.diversion_handling_fee_inr
            )::numeric,
            2
        ) AS additional_rerouting_cost_inr,
        (p.is_mock_data::boolean AND c.is_mock_data::boolean) AS is_mock_data
    FROM {{ ref('mart_at_risk_containers') }} AS r
    INNER JOIN {{ ref('mock_commodity_market_profiles') }} AS p
        ON r.product = LOWER(TRIM(p.product))
    INNER JOIN {{ ref('mock_rerouting_corridors') }} AS c
        ON r.container_id = TRIM(c.container_id)
),

with_benefit AS (
    SELECT
        *,
        ROUND(
            (
                alternative_market_revenue_inr
                - original_market_revenue_inr
                - additional_rerouting_cost_inr
            )::numeric,
            2
        ) AS net_potential_benefit_inr
    FROM base_eval
)

SELECT
    *,
    CASE
        WHEN risk_status = 'HIGH_RISK' AND net_potential_benefit_inr > 0 THEN 'RECOMMENDED'
        WHEN risk_status = 'WATCH' AND net_potential_benefit_inr > 0 THEN 'MONITOR'
        ELSE 'NOT_NEEDED'
    END AS rerouting_feasibility
FROM with_benefit
