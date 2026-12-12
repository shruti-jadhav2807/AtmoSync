{% set slope_window = var('slope_window_readings', 12) | int %}
{% set zscore_cutoff = var('drift_zscore_cutoff', 2.0) | float %}

WITH scored AS (
    SELECT *
    FROM {{ ref('int_container_baseline_drift') }}
),

container_bounds AS (
    SELECT
        container_id,
        MIN(product) AS product,
        MIN(route) AS route,
        MIN(origin_city) AS origin_city,
        MIN(destination_city) AS destination_city,
        COUNT(*)::int AS total_readings,
        MAX(reading_seq_num)::int AS max_seq_num,
        COUNT(*) FILTER (WHERE is_statistical_drift_anomaly)::int AS statistical_drift_anomaly_count
    FROM scored
    GROUP BY container_id
),

latest_row AS (
    SELECT
        s.container_id,
        s.timestamp_utc AS latest_reading_utc,
        s.temperature_c AS latest_temp_c,
        s.humidity_pct AS latest_humidity_pct,
        s.vibration_g AS latest_vibration_g,
        s.baseline_avg_temp_c,
        s.baseline_avg_humidity_pct,
        s.temp_drift_from_baseline_c AS latest_temp_drift_c,
        s.humidity_drift_from_baseline_pct AS latest_humidity_drift_pct,
        s.temp_baseline_zscore AS latest_temp_zscore,
        s.humidity_baseline_zscore AS latest_humidity_zscore
    FROM scored AS s
    INNER JOIN container_bounds AS b
        ON s.container_id = b.container_id
       AND s.reading_seq_num = b.max_seq_num
),

trailing_slope AS (
    SELECT
        s.container_id,
        COALESCE(
            ROUND(
                REGR_SLOPE(
                    s.temperature_c::double precision,
                    s.reading_seq_num::double precision
                )::numeric,
                4
            ),
            0.0000
        ) AS temp_slope_c_per_hr
    FROM scored AS s
    INNER JOIN container_bounds AS b
        ON s.container_id = b.container_id
    WHERE s.reading_seq_num > GREATEST(0, b.max_seq_num - {{ slope_window }})
    GROUP BY s.container_id
),

risk_components AS (
    SELECT
        b.container_id,
        b.product,
        b.route,
        b.origin_city,
        b.destination_city,
        b.total_readings,
        l.latest_reading_utc,
        l.latest_temp_c,
        l.latest_humidity_pct,
        l.latest_vibration_g,
        l.baseline_avg_temp_c,
        l.baseline_avg_humidity_pct,
        l.latest_temp_drift_c,
        l.latest_humidity_drift_pct,
        l.latest_temp_zscore,
        l.latest_humidity_zscore,
        b.statistical_drift_anomaly_count,
        p.safe_temp_min_c::numeric(6, 2) AS safe_temp_min_c,
        p.safe_temp_max_c::numeric(6, 2) AS safe_temp_max_c,
        p.critical_temp_c::numeric(6, 2) AS critical_temp_c,
        p.safe_humidity_min_pct::numeric(6, 2) AS safe_humidity_min_pct,
        p.safe_humidity_max_pct::numeric(6, 2) AS safe_humidity_max_pct,
        ts.temp_slope_c_per_hr,
        -- Linear-drift heuristic ONLY when upward slope >= 0.02 C/hr; NOT biological shelf life.
        CASE
            WHEN l.latest_temp_c >= p.critical_temp_c THEN 0.00::numeric(8, 2)
            WHEN ts.temp_slope_c_per_hr >= 0.02 THEN
                LEAST(
                    168.00,
                    ROUND(
                        ((p.critical_temp_c - l.latest_temp_c) / NULLIF(ts.temp_slope_c_per_hr, 0))::numeric,
                        2
                    )
                )::numeric(8, 2)
            ELSE NULL::numeric(8, 2)
        END AS estimated_hours_to_critical_temp,
        ROUND(
            (
                LEAST(40.0, ABS(COALESCE(l.latest_temp_zscore, 0)) * 8.0)
                + LEAST(20.0, ABS(COALESCE(l.latest_humidity_zscore, 0)) * 5.0)
                + CASE
                    WHEN l.latest_temp_c >= p.critical_temp_c THEN 25.0
                    WHEN l.latest_temp_c > p.safe_temp_max_c THEN 12.5
                    ELSE 0.0
                  END
                + LEAST(
                    15.0,
                    (b.statistical_drift_anomaly_count::numeric / NULLIF(b.total_readings, 0)) * 25.0
                    + GREATEST(0.0, ts.temp_slope_c_per_hr * 40.0)
                  )
            )::numeric,
            2
        ) AS spoilage_risk_score
    FROM container_bounds AS b
    INNER JOIN latest_row AS l
        ON b.container_id = l.container_id
    INNER JOIN trailing_slope AS ts
        ON b.container_id = ts.container_id
    INNER JOIN {{ ref('mock_commodity_market_profiles') }} AS p
        ON b.product = LOWER(TRIM(p.product))
)

SELECT
    *,
    CASE
        WHEN spoilage_risk_score >= 60.0 OR latest_temp_c >= critical_temp_c THEN 'HIGH_RISK'
        WHEN spoilage_risk_score >= 20.0
          OR statistical_drift_anomaly_count >= 5
          OR latest_temp_c > safe_temp_max_c
          OR latest_humidity_pct < safe_humidity_min_pct
          OR latest_humidity_pct > safe_humidity_max_pct THEN 'WATCH'
        ELSE 'NORMAL'
    END AS risk_status,
    (
        spoilage_risk_score >= 60.0
        OR latest_temp_c >= critical_temp_c
        OR spoilage_risk_score >= 20.0
        OR statistical_drift_anomaly_count >= 5
        OR latest_temp_c > safe_temp_max_c
        OR latest_humidity_pct < safe_humidity_min_pct
        OR latest_humidity_pct > safe_humidity_max_pct
    ) AS is_at_risk,
    COALESCE(
        NULLIF(
            CONCAT_WS(
                '; ',
                CASE
                    WHEN latest_temp_c >= critical_temp_c THEN 'latest_temp >= critical_temp_c'
                    WHEN latest_temp_c > safe_temp_max_c THEN 'latest_temp > safe_temp_max_c'
                END,
                CASE
                    WHEN latest_humidity_pct < safe_humidity_min_pct
                      OR latest_humidity_pct > safe_humidity_max_pct
                    THEN 'latest_humidity outside safe band'
                END,
                CASE WHEN ABS(latest_temp_zscore) >= {{ zscore_cutoff }} THEN 'temp |z| >= cutoff' END,
                CASE WHEN ABS(latest_humidity_zscore) >= {{ zscore_cutoff }} THEN 'humidity |z| >= cutoff' END,
                CASE WHEN temp_slope_c_per_hr >= 0.02 THEN 'upward temp slope >= 0.02 C/hr' END,
                CASE WHEN statistical_drift_anomaly_count >= 5 THEN 'repeated baseline drift anomalies' END
            ),
            ''
        ),
        'Within baseline and operational limits'
    ) AS risk_reason
FROM risk_components
