DELETE FROM marts.region_kpi;

INSERT INTO marts.region_kpi (
    region,
    technology,
    hour,
    total_traffic_volume_gb,
    avg_throughput_mbps,
    avg_latency_ms,
    avg_packet_loss_pct,
    avg_prb_utilization_pct,
    cells_count,
    measurements_count
)
SELECT
    i.region,
    i.technology,
    date_trunc('hour', k.measured_at) AS hour,
    SUM(k.traffic_volume_gb),
    AVG(k.throughput_mbps),
    AVG(k.latency_ms),
    AVG(k.packet_loss_pct),
    AVG(k.prb_utilization_pct),
    COUNT(DISTINCT k.cell_id)::integer,
    COUNT(*)::integer
FROM cleaned.network_kpi AS k
JOIN cleaned.network_infrastructure AS i
    ON i.cell_id = k.cell_id
GROUP BY
    i.region,
    i.technology,
    date_trunc('hour', k.measured_at);