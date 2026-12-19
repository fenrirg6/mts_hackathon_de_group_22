-- отчеты по качеству данных свежести и запоздавшим событиям
-- файл выполняется мигратором в одной транзакции поэтому begin и commit не нужны

-- число событий которые пришли с задержкой от 6 часов
ALTER TABLE marts.region_events
    ADD COLUMN late_events_count integer NOT NULL DEFAULT 0;

-- запоздавшие события которые пришли через 6 часов и позже после того как произошли
CREATE VIEW marts.late_events AS
SELECT
    e.event_id,
    e.cell_id,
    i.region,
    i.technology,
    e.event_type,
    e.severity,
    e.event_at,
    e.received_at,
    e.received_at - e.event_at AS arrival_delay
FROM cleaned.network_events AS e
JOIN cleaned.network_infrastructure AS i
    ON i.cell_id = e.cell_id
WHERE e.received_at - e.event_at >= interval '6 hours';

-- сводка карантина сколько строк отклонено по каждому правилу
CREATE VIEW marts.data_quality_summary AS
SELECT
    r.source_name,
    e.item ->> 'error_code' AS error_code,
    e.item ->> 'error_reason' AS error_reason,
    count(*) AS rejected_rows
FROM quarantine.rejected_rows AS r
CROSS JOIN LATERAL jsonb_array_elements(r.quality_errors) AS e (item)
GROUP BY
    r.source_name,
    e.item ->> 'error_code',
    e.item ->> 'error_reason';

-- свежесть источника это отставание последней записи от текущего времени
-- порог для почасовых kpi 2 часа а для событий 24 часа
CREATE VIEW marts.data_freshness AS
WITH latest AS (
    SELECT
        'network_kpi'::text AS source_name,
        max(measured_at) AS latest_record_at,
        interval '2 hours' AS max_lag
    FROM cleaned.network_kpi
    UNION ALL
    SELECT
        'network_events'::text,
        max(received_at),
        interval '24 hours'
    FROM cleaned.network_events
)
SELECT
    source_name,
    latest_record_at,
    now() - latest_record_at AS lag,
    max_lag,
    CASE
        WHEN latest_record_at IS NULL THEN 'no_data'
        WHEN now() - latest_record_at <= max_lag THEN 'fresh'
        ELSE 'stale'
    END AS status
FROM latest;
