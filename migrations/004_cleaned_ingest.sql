CREATE TABLE cleaned.network_infrastructure (
    cell_id text PRIMARY KEY,
    region text NOT NULL,
    city text NOT NULL,
    technology text NOT NULL CHECK (technology IN ('4G', '5G')),
    installation_date date,
    equipment_type text,
    vendor text,
    raw_load_id bigint NOT NULL,
    raw_row_num integer NOT NULL,
    FOREIGN KEY (raw_load_id, raw_row_num)
        REFERENCES raw.network_infrastructure (load_id, row_num)
);

CREATE TABLE cleaned.network_kpi (
    cell_id text NOT NULL REFERENCES cleaned.network_infrastructure (cell_id),
    measured_at timestamptz NOT NULL,
    traffic_volume_gb numeric NOT NULL CHECK (traffic_volume_gb >= 0),
    throughput_mbps numeric NOT NULL CHECK (throughput_mbps >= 0),
    latency_ms numeric CHECK (latency_ms >= 0),
    packet_loss_pct numeric CHECK (packet_loss_pct BETWEEN 0 AND 100),
    prb_utilization_pct numeric NOT NULL CHECK (prb_utilization_pct BETWEEN 0 AND 100),
    raw_load_id bigint NOT NULL,
    raw_row_num integer NOT NULL,
    PRIMARY KEY (cell_id, measured_at),
    FOREIGN KEY (raw_load_id, raw_row_num)
        REFERENCES raw.network_kpi (load_id, row_num),
    CHECK (traffic_volume_gb = 0 OR (latency_ms IS NOT NULL AND packet_loss_pct IS NOT NULL))
);

CREATE TABLE cleaned.network_events (
    event_id text PRIMARY KEY,
    cell_id text NOT NULL REFERENCES cleaned.network_infrastructure (cell_id),
    event_at timestamptz NOT NULL,
    received_at timestamptz NOT NULL,
    event_type text NOT NULL,
    severity text NOT NULL,
    resolution_status text NOT NULL,
    description text,
    raw_load_id bigint NOT NULL,
    raw_row_num integer NOT NULL,
    FOREIGN KEY (raw_load_id, raw_row_num)
        REFERENCES raw.network_events (load_id, row_num),
    CHECK (received_at >= event_at)
);

CREATE INDEX cleaned_network_events_cell_time_idx
    ON cleaned.network_events (cell_id, event_at);

CREATE TABLE quarantine.rejected_rows (
    source_name text NOT NULL CHECK (source_name IN (
        'network_infrastructure', 'network_kpi', 'network_events'
    )),
    raw_load_id bigint NOT NULL REFERENCES ops.raw_loads (load_id),
    raw_row_num integer NOT NULL,
    raw_data jsonb NOT NULL,
    quality_errors jsonb NOT NULL,
    PRIMARY KEY (source_name, raw_load_id, raw_row_num),
    CHECK (jsonb_typeof(quality_errors) = 'array' AND quality_errors <> '[]'::jsonb)
);

