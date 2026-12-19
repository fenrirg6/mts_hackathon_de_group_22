
CREATE TABLE marts.cell_kpi (
    cell_id text NOT NULL,
    region text NOT NULL,
    technology text NOT NULL,
    hour timestamptz NOT NULL,
    total_traffic_volume_gb numeric,
    avg_throughput_mbps numeric,
    avg_latency_ms numeric,
    avg_packet_loss_pct numeric,
    avg_prb_utilization_pct numeric,
    measurements_count integer NOT NULL,
    PRIMARY KEY (cell_id, hour)
);

CREATE TABLE marts.region_kpi (
    region text NOT NULL,
    technology text NOT NULL,
    hour timestamptz NOT NULL,
    total_traffic_volume_gb numeric,
    avg_throughput_mbps numeric,
    avg_latency_ms numeric,
    avg_packet_loss_pct numeric,
    avg_prb_utilization_pct numeric,
    cells_count integer NOT NULL,
    measurements_count integer NOT NULL,
    PRIMARY KEY (region, technology, hour)
);

CREATE TABLE marts.region_events (
    region text NOT NULL,
    technology text NOT NULL,
    hour timestamptz NOT NULL,
    event_type text NOT NULL,
    severity text NOT NULL,
    resolution_status text NOT NULL,
    events_count integer NOT NULL,
    affected_cells_count integer NOT NULL,
    PRIMARY KEY (
        region,
        technology,
        hour,
        event_type,
        severity,
        resolution_status
    )
);