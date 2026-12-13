"""Rebuild cleaned and quarantine from a consistent, versioned raw snapshot."""

import logging
from dataclasses import dataclass
from decimal import Decimal

import pandas as pd
from psycopg2 import sql
from psycopg2.extras import Json, execute_values

from common.cleaned_quality import validate

log = logging.getLogger(__name__)

SOURCE_NAMES = {
    "Infrastructure": "network_infrastructure",
    "KPI": "network_kpi",
    "Events": "network_events",
}

# Destination column, validated dataframe column, and PostgreSQL parameter type.
CLEANED_COLUMNS = {
    "Infrastructure": (
        ("cell_id", "cell_id", "text"),
        ("region", "region", "text"),
        ("city", "city", "text"),
        ("technology", "technology", "text"),
        ("installation_date", "installation_date_parsed", "date"),
        ("equipment_type", "equipment_type", "text"),
        ("vendor", "vendor", "text"),
    ),
    "KPI": (
        ("cell_id", "cell_id", "text"),
        ("measured_at", "timestamp_parsed", "timestamp"),
        ("traffic_volume_gb", "traffic_volume_parsed", "numeric"),
        ("throughput_mbps", "throughput_parsed", "numeric"),
        ("latency_ms", "latency_parsed", "numeric"),
        ("packet_loss_pct", "packet_loss_parsed", "numeric"),
        ("prb_utilization_pct", "prb_utilization_parsed", "numeric"),
    ),
    "Events": (
        ("event_id", "event_id", "text"),
        ("cell_id", "cell_id", "text"),
        ("event_at", "event_timestamp_parsed", "timestamp"),
        ("received_at", "received_at_parsed", "timestamp"),
        ("event_type", "event_type", "text"),
        ("severity", "severity", "text"),
        ("resolution_status", "resolution_status", "text"),
        ("description", "description", "text"),
    ),
}

# A replay of an old event version can add a new batch. Use the first load to
# determine which file version was introduced last, then read all its batches.
RAW_SNAPSHOT = """
    WITH versions AS (
        SELECT source_name, file_sha256, min(load_id) AS first_load_id
        FROM ops.raw_loads
        WHERE source_name IN ('network_infrastructure', 'network_kpi', 'network_events')
        GROUP BY source_name, file_sha256
    ),
    latest AS (
        SELECT DISTINCT ON (source_name) source_name, file_sha256
        FROM versions
        ORDER BY source_name, first_load_id DESC
    ),
    selected_loads AS (
        SELECT source_name, file_sha256, load_id
        FROM ops.raw_loads JOIN latest USING (source_name, file_sha256)
    )
    SELECT l.source_name, l.file_sha256, r.load_id, r.row_num, r.raw_data
    FROM selected_loads l JOIN raw.network_infrastructure r USING (load_id)
    WHERE l.source_name = 'network_infrastructure'
    UNION ALL
    SELECT l.source_name, l.file_sha256, r.load_id, r.row_num, r.raw_data
    FROM selected_loads l JOIN raw.network_kpi r USING (load_id)
    WHERE l.source_name = 'network_kpi'
    UNION ALL
    SELECT l.source_name, l.file_sha256, r.load_id, r.row_num, r.raw_data
    FROM selected_loads l JOIN raw.network_events r USING (load_id)
    WHERE l.source_name = 'network_events'
    ORDER BY source_name, row_num, load_id
"""


@dataclass(frozen=True)
class RawRow:
    load_id: int
    row_num: int
    payload: object

    def rejection(self, table, errors):
        return table, self.load_id, self.row_num, Json(self.payload), Json(errors)


def read_raw(cur):
    cur.execute(RAW_SNAPSHOT)
    by_table = {name: [] for name in SOURCE_NAMES.values()}
    versions = {}
    for table, file_sha, load_id, row_num, payload in cur:
        versions[table] = file_sha
        by_table[table].append(RawRow(load_id, row_num, payload))

    missing = [table for table, rows in by_table.items() if not rows]
    if missing:
        raise ValueError(f"No raw records for: {', '.join(missing)}. Run the raw DAGs first.")

    return {source: by_table[table] for source, table in SOURCE_NAMES.items()}, versions


def prepare_frames(raw_rows):
    records = {source: [] for source in SOURCE_NAMES}
    rejects = []
    for source, rows in raw_rows.items():
        table = SOURCE_NAMES[source]
        for row in rows:
            if not isinstance(row.payload, dict) or "_parse_error" in row.payload:
                reason = "Raw record is not a JSON object"
                if isinstance(row.payload, dict):
                    reason = str(row.payload["_parse_error"])
                rejects.append(row.rejection(table, [
                    {"error_code": "RAW01", "error_reason": reason},
                ]))
            else:
                records[source].append(row)

    frames = {
        source: pd.DataFrame.from_records([row.payload for row in rows])
        for source, rows in records.items()
    }
    return frames, records, rejects


def sql_value(value, kind):
    if pd.api.types.is_scalar(value) and pd.isna(value):
        return None
    if kind == "text":
        return str(value)
    if kind == "date":
        return value.date()
    if kind == "timestamp":
        return value.to_pydatetime()
    return Decimal(str(value))


def insert_rows(cur, schema, table, columns, rows):
    if not rows:
        return
    query = sql.SQL("INSERT INTO {}.{} ({}) VALUES %s").format(
        sql.Identifier(schema), sql.Identifier(table),
        sql.SQL(", ").join(map(sql.Identifier, columns)),
    )
    execute_values(cur, query.as_string(cur), rows, page_size=5000)


def write_snapshot(cur, checked, input_rows, rejects):
    # DELETE respects foreign keys and keeps the previous committed snapshot
    # visible to concurrent readers until this transaction commits.
    cur.execute("DELETE FROM cleaned.network_events")
    cur.execute("DELETE FROM cleaned.network_kpi")
    cur.execute("DELETE FROM cleaned.network_infrastructure")
    cur.execute(
        "DELETE FROM quarantine.rejected_rows WHERE source_name IN %s",
        (tuple(SOURCE_NAMES.values()),),
    )

    for source, (valid, invalid) in checked.items():
        table = SOURCE_NAMES[source]
        fields = CLEANED_COLUMNS[source]
        source_rows = input_rows[source]
        rows = []
        for record in valid.to_dict("records"):
            raw = source_rows[record["raw_position"]]
            values = tuple(sql_value(record[field], kind) for _, field, kind in fields)
            rows.append((*values, raw.load_id, raw.row_num))
        insert_rows(
            cur, "cleaned", table,
            [name for name, _, _ in fields] + ["raw_load_id", "raw_row_num"], rows,
        )
        for record in invalid[["raw_position", "quality_errors"]].itertuples(index=False):
            raw = source_rows[record.raw_position]
            rejects.append(raw.rejection(table, record.quality_errors))

    insert_rows(cur, "quarantine", "rejected_rows",
                ("source_name", "raw_load_id", "raw_row_num", "raw_data", "quality_errors"),
                rejects)


def rebuild_cleaned(conn, *, reference_time, max_kpi_age_hours=None, max_event_age_hours=None):
    """Validate all selected records, then publish both layers atomically."""
    with conn, conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(hashtext('telecom.cleaned_load_network'))")
        raw_rows, versions = read_raw(cur)
        frames, input_rows, rejects = prepare_frames(raw_rows)
        checked = validate(frames, reference_time, max_kpi_age_hours, max_event_age_hours)

        summary = {}
        for source, (valid, invalid) in checked.items():
            total = len(raw_rows[source])
            malformed = total - len(input_rows[source])
            if len(valid) + len(invalid) + malformed != total:
                raise RuntimeError(f"{source}: cleaned and quarantine counts do not match raw")
            table = SOURCE_NAMES[source]
            summary[table] = {
                "file_sha256": versions[table],
                "raw": total,
                "cleaned": len(valid),
                "quarantine": len(invalid) + malformed,
            }

        write_snapshot(cur, checked, input_rows, rejects)

    log.info("Published cleaned snapshot: %s", summary)
    return summary
