-- Fails if any container's arbitrage net benefit diverges from:
-- Alternative Market Revenue - Original Market Revenue - Additional Rerouting Cost
SELECT
    container_id,
    alternative_market_revenue_inr,
    original_market_revenue_inr,
    additional_rerouting_cost_inr,
    net_potential_benefit_inr
FROM {{ ref('mart_market_arbitrage') }}
WHERE ABS(
    net_potential_benefit_inr
    - (
        alternative_market_revenue_inr
        - original_market_revenue_inr
        - additional_rerouting_cost_inr
    )
) > 0.05
