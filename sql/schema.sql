-- Analytics-ready schema: dimensions + fact (not a flat CSV dump).
-- Dataset columns: event_id (UUID), event_timestamp, entity_id, zone_id, destination_id,
-- vendor_id, event_type, rate_type, duration, passenger_count, value, sub_value, total_value, payment_method

-- Note: This file is executed by the Airflow DAG on each run, so it must be non-destructive.
-- (No DROP TABLE / DROP PROCEDURE here.)

-- ---------------------------------------------------------------------------
-- Dimensions
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS dim_zone (
    zone_id INTEGER PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS dim_destination (
    destination_id INTEGER PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS dim_rate_type (
    rate_type_id INTEGER PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS dim_entity (
    entity_id BIGINT PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS dim_vendor (
    vendor_id INTEGER PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS dim_payment_method (
    payment_method_id SERIAL PRIMARY KEY,
    payment_method TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dim_event_type (
    event_type_id SERIAL PRIMARY KEY,
    event_type TEXT NOT NULL UNIQUE
);

-- ---------------------------------------------------------------------------
-- Fact: one row per event (event_id is UUID natural key)
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS fact_event (
    event_id UUID PRIMARY KEY,
    event_timestamp TIMESTAMPTZ NOT NULL,
    entity_id BIGINT NOT NULL REFERENCES dim_entity (entity_id),
    zone_id INTEGER NOT NULL REFERENCES dim_zone (zone_id),
    destination_id INTEGER NOT NULL REFERENCES dim_destination (destination_id),
    vendor_id INTEGER NOT NULL REFERENCES dim_vendor (vendor_id),
    event_type_id INTEGER NOT NULL REFERENCES dim_event_type (event_type_id),
    rate_type_id INTEGER NOT NULL REFERENCES dim_rate_type (rate_type_id),
    duration_seconds NUMERIC(18, 4),
    value NUMERIC(18, 4),
    sub_value NUMERIC(18, 4),
    total_value NUMERIC(18, 4),
    payment_method_id INTEGER NOT NULL REFERENCES dim_payment_method (payment_method_id),
    passenger_count INTEGER NOT NULL DEFAULT 0 CHECK (passenger_count >= 0)
);

CREATE INDEX IF NOT EXISTS idx_fact_event_event_timestamp ON fact_event (event_timestamp);
CREATE INDEX IF NOT EXISTS idx_fact_event_entity_id ON fact_event (entity_id);
CREATE INDEX IF NOT EXISTS idx_fact_event_zone_id ON fact_event (zone_id);
CREATE INDEX IF NOT EXISTS idx_fact_event_destination_id ON fact_event (destination_id);
CREATE INDEX IF NOT EXISTS idx_fact_event_vendor_id ON fact_event (vendor_id);
CREATE INDEX IF NOT EXISTS idx_fact_event_event_type_id ON fact_event (event_type_id);
CREATE INDEX IF NOT EXISTS idx_fact_event_rate_type_id ON fact_event (rate_type_id);

-- Staging column order must match CSV header order for COPY.
CREATE TABLE IF NOT EXISTS staging_raw_events (
    event_id TEXT,
    event_timestamp TEXT,
    entity_id TEXT,
    zone_id TEXT,
    destination_id TEXT,
    vendor_id TEXT,
    event_type TEXT,
    rate_type TEXT,
    duration TEXT,
    passenger_count TEXT,
    value TEXT,
    sub_value TEXT,
    total_value TEXT,
    payment_method TEXT
);

-- ---------------------------------------------------------------------------
-- Transform: staging -> dimensions + fact (single CALL for clients / Airflow)
-- ---------------------------------------------------------------------------

CREATE OR REPLACE PROCEDURE transform_staging_to_analytics()
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO dim_zone (zone_id)
    SELECT DISTINCT NULLIF(TRIM(zone_id), '')::INTEGER
    FROM staging_raw_events
    WHERE NULLIF(TRIM(zone_id), '') IS NOT NULL
    ON CONFLICT (zone_id) DO NOTHING;

    INSERT INTO dim_destination (destination_id)
    SELECT DISTINCT NULLIF(TRIM(destination_id), '')::INTEGER
    FROM staging_raw_events
    WHERE NULLIF(TRIM(destination_id), '') IS NOT NULL
    ON CONFLICT (destination_id) DO NOTHING;

    INSERT INTO dim_rate_type (rate_type_id)
    SELECT DISTINCT NULLIF(TRIM(rate_type), '')::INTEGER
    FROM staging_raw_events
    WHERE NULLIF(TRIM(rate_type), '') IS NOT NULL
    ON CONFLICT (rate_type_id) DO NOTHING;

    INSERT INTO dim_entity (entity_id)
    SELECT DISTINCT NULLIF(TRIM(entity_id), '')::BIGINT
    FROM staging_raw_events
    WHERE NULLIF(TRIM(entity_id), '') IS NOT NULL
    ON CONFLICT (entity_id) DO NOTHING;

    INSERT INTO dim_vendor (vendor_id)
    SELECT DISTINCT NULLIF(TRIM(vendor_id), '')::INTEGER
    FROM staging_raw_events
    WHERE NULLIF(TRIM(vendor_id), '') IS NOT NULL
    ON CONFLICT (vendor_id) DO NOTHING;

    INSERT INTO dim_payment_method (payment_method)
    SELECT DISTINCT COALESCE(NULLIF(TRIM(payment_method), ''), 'UNKNOWN')
    FROM staging_raw_events
    ON CONFLICT (payment_method) DO NOTHING;

    INSERT INTO dim_event_type (event_type)
    SELECT DISTINCT COALESCE(NULLIF(TRIM(event_type), ''), 'UNKNOWN')
    FROM staging_raw_events
    ON CONFLICT (event_type) DO NOTHING;

    -- One row per event_id: if staging has duplicate keys, keep the latest by timestamp.
    INSERT INTO fact_event (
        event_id,
        event_timestamp,
        entity_id,
        zone_id,
        destination_id,
        vendor_id,
        event_type_id,
        rate_type_id,
        duration_seconds,
        value,
        sub_value,
        total_value,
        payment_method_id,
        passenger_count
    )
    SELECT
        NULLIF(TRIM(s.event_id), '')::UUID,
        NULLIF(TRIM(s.event_timestamp), '')::TIMESTAMPTZ,
        NULLIF(TRIM(s.entity_id), '')::BIGINT,
        NULLIF(TRIM(s.zone_id), '')::INTEGER,
        NULLIF(TRIM(s.destination_id), '')::INTEGER,
        NULLIF(TRIM(s.vendor_id), '')::INTEGER,
        et.event_type_id,
        rt.rate_type_id,
        NULLIF(TRIM(s.duration), '')::NUMERIC(18, 4),
        NULLIF(TRIM(s.value), '')::NUMERIC(18, 4),
        NULLIF(TRIM(s.sub_value), '')::NUMERIC(18, 4),
        NULLIF(TRIM(s.total_value), '')::NUMERIC(18, 4),
        pm.payment_method_id,
        COALESCE(NULLIF(TRIM(s.passenger_count), '')::NUMERIC, 0)::INTEGER
    FROM (
        SELECT DISTINCT ON (NULLIF(TRIM(event_id), ''))
            *
        FROM staging_raw_events
        WHERE NULLIF(TRIM(event_id), '') IS NOT NULL
        ORDER BY
            NULLIF(TRIM(event_id), ''),
            NULLIF(TRIM(event_timestamp), '')::TIMESTAMPTZ DESC NULLS LAST
    ) s
    INNER JOIN dim_event_type et
        ON et.event_type = COALESCE(NULLIF(TRIM(s.event_type), ''), 'UNKNOWN')
    INNER JOIN dim_payment_method pm
        ON pm.payment_method = COALESCE(NULLIF(TRIM(s.payment_method), ''), 'UNKNOWN')
    INNER JOIN dim_rate_type rt
        ON rt.rate_type_id = NULLIF(TRIM(s.rate_type), '')::INTEGER
    WHERE NULLIF(TRIM(s.event_timestamp), '') IS NOT NULL
      AND NULLIF(TRIM(s.entity_id), '') IS NOT NULL
      AND NULLIF(TRIM(s.zone_id), '') IS NOT NULL
      AND NULLIF(TRIM(s.destination_id), '') IS NOT NULL
      AND NULLIF(TRIM(s.vendor_id), '') IS NOT NULL
      AND NULLIF(TRIM(s.rate_type), '') IS NOT NULL
    ON CONFLICT (event_id) DO UPDATE SET
        event_timestamp = EXCLUDED.event_timestamp,
        entity_id = EXCLUDED.entity_id,
        zone_id = EXCLUDED.zone_id,
        destination_id = EXCLUDED.destination_id,
        vendor_id = EXCLUDED.vendor_id,
        event_type_id = EXCLUDED.event_type_id,
        rate_type_id = EXCLUDED.rate_type_id,
        duration_seconds = EXCLUDED.duration_seconds,
        value = EXCLUDED.value,
        sub_value = EXCLUDED.sub_value,
        total_value = EXCLUDED.total_value,
        payment_method_id = EXCLUDED.payment_method_id,
        passenger_count = EXCLUDED.passenger_count;
END;
$$;
