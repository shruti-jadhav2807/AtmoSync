-- Non-destructive PostgreSQL 16 optimization indexes and materialized view for AtmoSync.
-- Preserves all existing constraints, primary keys, and records.

-- 1. Covering index on public.sensor_readings for fleet-wide time-range trend queries (index-only scans).
CREATE INDEX IF NOT EXISTS idx_sensor_readings_ts_container_cover
    ON public.sensor_readings (timestamp_utc DESC, container_id)
    INCLUDE (temperature_c, humidity_pct, vibration_g);

-- 2. Expression index for product/commodity filtering across raw telemetry.
CREATE INDEX IF NOT EXISTS idx_sensor_readings_product_lower_ts
    ON public.sensor_readings (LOWER(TRIM(product)), container_id, timestamp_utc DESC);

-- 3. Update planner statistics on raw telemetry.
ANALYZE public.sensor_readings;

-- 4. Create optional Mart optimization materialized view and index when dbt marts exist.
DO $$
BEGIN
    IF to_regclass('marts.mart_at_risk_containers') IS NOT NULL
       AND to_regclass('marts.mart_market_arbitrage') IS NOT NULL THEN

        EXECUTE '
            CREATE MATERIALIZED VIEW IF NOT EXISTS marts.mv_container_risk_overview AS
            SELECT
                r.container_id,
                r.product,
                r.route,
                r.origin_city,
                r.destination_city,
                r.latest_reading_utc,
                r.latest_temp_c,
                r.latest_humidity_pct,
                r.critical_temp_c,
                r.temp_slope_c_per_hr,
                r.estimated_hours_to_critical_temp,
                r.spoilage_risk_score,
                r.risk_status,
                r.is_at_risk,
                r.risk_reason,
                a.alternative_destination,
                a.alternative_distance_km,
                a.estimated_alt_travel_hours,
                a.net_potential_benefit_inr,
                a.rerouting_feasibility,
                a.is_mock_data
            FROM marts.mart_at_risk_containers AS r
            LEFT JOIN marts.mart_market_arbitrage AS a
                ON r.container_id = a.container_id
            ORDER BY r.spoilage_risk_score DESC, r.container_id ASC
        ';

        EXECUTE '
            CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_container_risk_container_id
                ON marts.mv_container_risk_overview (container_id)
        ';

        EXECUTE 'REFRESH MATERIALIZED VIEW CONCURRENTLY marts.mv_container_risk_overview';
        EXECUTE 'ANALYZE marts.mart_at_risk_containers';
        EXECUTE 'ANALYZE marts.mart_market_arbitrage';
        EXECUTE 'ANALYZE marts.mv_container_risk_overview';
    END IF;
END
$$;
