-- =============================================================================
-- CSV → analytics schema (staging load + transformations)
-- =============================================================================
-- CSV columns (header order must match staging_raw_events):
--   event_id, event_timestamp, entity_id, zone_id, destination_id, vendor_id,
--   event_type, rate_type, duration, passenger_count, value, sub_value, total_value, payment_method
--
-- Step 1 — Load CSV into staging (client-side path):
--
--   psql "postgresql://de:de@localhost:5432/assessment" -c "\copy staging_raw_events FROM 'de_assessment_data.csv' WITH (FORMAT csv, HEADER true)"
--
-- Step 2 — Run transforms:
--
--   psql "postgresql://de:de@localhost:5432/assessment" -c "CALL transform_staging_to_analytics();"
--
-- Transform logic: sql/schema.sql procedure transform_staging_to_analytics().
-- Idempotent: re-running CALL upserts facts by event_id (UUID) without duplicating rows.
-- =============================================================================

CALL transform_staging_to_analytics();
