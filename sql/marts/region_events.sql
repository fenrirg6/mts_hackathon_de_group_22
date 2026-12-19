
DELETE FROM marts.region_events;

INSERT INTO marts.region_events (
    region,
    technology,
    hour,
    event_type,
    severity,
    resolution_status,
    events_count,
    affected_cells_count,
    late_events_count
)
SELECT
    i.region,
    i.technology,
    date_trunc('hour', e.event_at) AS hour,
    e.event_type,
    e.severity,
    e.resolution_status,
    COUNT(*)::integer,
    COUNT(DISTINCT e.cell_id)::integer,
    -- порог 6 часов тот же что в представлении marts.late_events
    COUNT(*) FILTER (WHERE e.received_at - e.event_at >= interval '6 hours')::integer
FROM cleaned.network_events AS e
JOIN cleaned.network_infrastructure AS i
    ON i.cell_id = e.cell_id
GROUP BY
    i.region,
    i.technology,
    date_trunc('hour', e.event_at),
    e.event_type,
    e.severity,
    e.resolution_status;
