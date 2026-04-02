-- Query 1: Monthly revenue and event volume by zone (for capacity planning and regional trends).
-- Aggregates total_value and counts events per calendar month and zone using the fact grain.
SELECT
    date_trunc('month', fe.event_timestamp) AS month,
    z.zone_id,
    COUNT(*) AS event_count,
    ROUND(COALESCE(SUM(fe.total_value), 0)::NUMERIC, 2) AS total_revenue
FROM fact_event fe
JOIN dim_zone z ON z.zone_id = fe.zone_id
GROUP BY date_trunc('month', fe.event_timestamp), z.zone_id
ORDER BY month, z.zone_id;

-- Query 2: Vendor ranking by total revenue in the last 30 days (for vendor scorecards and renegotiation).
-- Filters a rolling window on event_timestamp and ranks vendors by realized total_value.
SELECT
    v.vendor_id,
    COUNT(*) AS events_last_30d,
    ROUND(COALESCE(SUM(fe.total_value), 0)::NUMERIC, 2) AS revenue_last_30d,
    ROUND(AVG(fe.duration_seconds)::NUMERIC, 4) AS avg_duration_seconds
FROM fact_event fe
JOIN dim_vendor v ON v.vendor_id = fe.vendor_id
WHERE fe.event_timestamp >= NOW() - INTERVAL '30 days'
GROUP BY v.vendor_id
ORDER BY revenue_last_30d DESC NULLS LAST;
