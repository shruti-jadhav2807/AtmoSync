{{
    config(
        materialized='table',
        indexes=[
            {'columns': ['container_id', 'timestamp_utc DESC'], 'type': 'btree'}
        ],
        post_hook=[
            "DROP INDEX IF EXISTS {{ this.schema }}.idx_fct_sensor_anomaly_true",
            "CREATE INDEX idx_fct_sensor_anomaly_true ON {{ this }} (container_id, timestamp_utc DESC) WHERE is_statistical_drift_anomaly IS TRUE"
        ]
    )
}}

SELECT
    reading_id,
    container_id,
    timestamp_utc,
    reading_date_utc,
    reading_hour_utc,
    reading_seq_num,
    hours_since_prev_reading,
    temperature_c,
    humidity_pct,
    vibration_g,
    temp_delta_1h,
    humidity_delta_1h,
    vibration_delta_1h,
    rolling_6h_avg_temp_c,
    rolling_6h_avg_humidity_pct,
    rolling_6h_avg_vibration_g,
    baseline_sample_count,
    baseline_avg_temp_c,
    baseline_stddev_temp_c,
    baseline_avg_humidity_pct,
    baseline_stddev_humidity_pct,
    baseline_avg_vibration_g,
    temp_drift_from_baseline_c,
    humidity_drift_from_baseline_pct,
    vibration_drift_from_baseline_g,
    temp_baseline_zscore,
    humidity_baseline_zscore,
    is_statistical_temp_drift,
    is_statistical_humidity_drift,
    is_statistical_drift_anomaly
FROM {{ ref('int_container_baseline_drift') }}
