"""проверки качества данных для дага raw в cleaned"""

import logging

import numpy as np
import pandas as pd

log = logging.getLogger(__name__)


EXPECTED_COLUMNS = {
    "KPI": {
        "cell_id", "timestamp", "traffic_volume", "throughput",
        "latency", "packet_loss", "prb_utilization", "region", "technology"
    },
    "Infrastructure": {
        "cell_id", "technology", "region", "city", "equipment_type",
        "installation_date", "vendor"
    },
    "Events": {
        "event_id", "cell_id", "event_timestamp", "received_at",
        "event_type", "severity", "resolution_status", "description"
    }
}

ALLOWED_TECHNOLOGIES = {"4G", "5G"}

# колонки по которым копии одного ключа сравниваются между собой
INFRASTRUCTURE_VALUE_COLUMNS = sorted(EXPECTED_COLUMNS["Infrastructure"] - {"cell_id"})
KPI_VALUE_COLUMNS = sorted(EXPECTED_COLUMNS["KPI"] - {"cell_id", "timestamp"})
EVENT_VALUE_COLUMNS = sorted(EXPECTED_COLUMNS["Events"] - {"event_id"})


def check_schema(df, source_name, expected_columns):
    actual = set(df.columns)
    missing = sorted(expected_columns - actual)
    extra = sorted(actual - expected_columns)

    return {
        "source_table": source_name,
        "missing_columns": missing,
        "extra_columns": extra,
        "schema_valid": len(missing) == 0
    }


def add_error(errors, mask, code, reason):
    # маска переводится в позиционный массив чтобы корректно работать
    # даже если у датафрейма нестандартный индекс
    positions = np.flatnonzero(pd.Series(mask).fillna(False).to_numpy())
    for pos in positions:
        errors[pos].append({
            "error_code": code,
            "error_reason": reason
        })


def split_valid_quarantine(checked_df):
    checked_df = checked_df.copy()
    checked_df["is_valid"] = checked_df["quality_errors"].apply(len).eq(0)
    valid = checked_df[checked_df["is_valid"]].copy()
    quarantine = checked_df[~checked_df["is_valid"]].copy()
    return valid, quarantine


def parse_numeric(df, columns):
    parsed = df.copy()
    for col in columns:
        parsed[col + "_parsed"] = pd.to_numeric(df[col], errors="coerce").replace([np.inf, -np.inf], np.nan)
    return parsed


def split_duplicates(df, key_columns, value_columns):
    """делит повторы ключа на лишние точные копии и конфликтующие записи"""
    extra = pd.Series(False, index=df.index)
    conflicting = pd.Series(False, index=df.index)
    has_key = df[key_columns].notna().all(axis=1)
    repeated = df[has_key & df.duplicated(subset=key_columns, keep=False)]
    if repeated.empty:
        return extra, conflicting

    # подпись строки это все ее значения кроме ключа
    signature = repeated[value_columns].astype("string").fillna("").agg("\x1f".join, axis=1)
    variants = signature.groupby([repeated[column] for column in key_columns]).transform("nunique")

    # разные подписи у одного ключа значит неизвестно какая запись верная
    conflicting.loc[repeated.index] = variants > 1
    # одинаковые подписи значит первая копия остается а остальные лишние
    extra.loc[repeated.index] = (variants == 1) & repeated.duplicated(subset=key_columns, keep="first")
    return extra, conflicting


def validate(frames, reference_time, max_kpi_age_hours=None, max_event_age_hours=None):
    """применяет правила качества к выбранному снимку raw"""
    reports = [
        check_schema(frames[source], source, expected)
        for source, expected in EXPECTED_COLUMNS.items()
    ]
    failures = []
    for report in reports:
        source = report["source_table"]
        if report["extra_columns"]:
            log.warning("%s лишние колонки %s", source, report["extra_columns"])
        if not report["schema_valid"]:
            failures.append(f"{source}: {', '.join(report['missing_columns'])}")
    if failures:
        raise ValueError("отсутствуют обязательные колонки " + " | ".join(failures))

    normalized = {}
    for source, expected in EXPECTED_COLUMNS.items():
        frame = frames[source][sorted(expected)].replace(r"^\s*$", None, regex=True)
        normalized[source] = frame.assign(raw_position=range(len(frame)))

    infrastructure = normalized["Infrastructure"]
    kpi = normalized["KPI"]
    events = normalized["Events"]
    ref_now_utc = pd.to_datetime(reference_time, utc=True)

    infrastructure_check = infrastructure.copy()
    infrastructure_check["installation_date_parsed"] = pd.to_datetime(
        infrastructure_check["installation_date"], format="mixed", utc=True, errors="coerce"
    )

    infra_errors = [[] for _ in range(len(infrastructure_check))]

    add_error(infra_errors, infrastructure_check["cell_id"].isna(), "INF01", "Missing cell_id")

    # точная копия строки справочника лишняя а первая остается
    # копии с разными атрибутами конфликтуют и отклоняются все
    extra_cells, conflicting_cells = split_duplicates(
        infrastructure_check, ["cell_id"], INFRASTRUCTURE_VALUE_COLUMNS
    )
    add_error(infra_errors, extra_cells, "INF02", "Duplicate cell_id")
    add_error(infra_errors, conflicting_cells, "INF09", "Conflicting duplicate cell_id")

    add_error(infra_errors, infrastructure_check["technology"].isna(), "INF03", "Missing technology")
    invalid_technology_infra = (
        infrastructure_check["technology"].notna()
        & ~infrastructure_check["technology"].isin(ALLOWED_TECHNOLOGIES)
    )
    add_error(infra_errors, invalid_technology_infra, "INF04", "Unknown technology")

    add_error(infra_errors, infrastructure_check["region"].isna(), "INF05", "Missing region")
    add_error(infra_errors, infrastructure_check["city"].isna(), "INF06", "Missing city")

    invalid_install_date = (
        infrastructure_check["installation_date"].notna()
        & infrastructure_check["installation_date_parsed"].isna()
    )
    add_error(infra_errors, invalid_install_date, "INF07", "Invalid installation_date")

    future_install_date = (
        infrastructure_check["installation_date_parsed"].notna()
        & (infrastructure_check["installation_date_parsed"] > ref_now_utc)
    )
    add_error(infra_errors, future_install_date, "INF08", "installation_date is in the future")

    infrastructure_check["quality_errors"] = infra_errors
    infrastructure_valid, infrastructure_quarantine = split_valid_quarantine(infrastructure_check)

    # справочники для ссылочной целостности и сверки метаданных
    existing_cells = set(infrastructure_check["cell_id"].dropna())
    ambiguous_cells = set(infrastructure_check.loc[conflicting_cells, "cell_id"].dropna())

    # по одной записи справочника на cell_id без конфликтующих для сверки region и technology
    infra_unique = (
        infrastructure_check[
            infrastructure_check["cell_id"].notna()
            & ~infrastructure_check["cell_id"].isin(ambiguous_cells)
        ][["cell_id", "region", "technology"]]
        .drop_duplicates(subset=["cell_id"])
        .rename(columns={"region": "infra_region", "technology": "infra_technology"})
    )
    # ячейка без конфликтов все равно могла быть отклонена правилом inf
    invalid_parent_cells = existing_cells - ambiguous_cells - set(infrastructure_valid["cell_id"])

    kpi_check = parse_numeric(
        kpi,
        ["traffic_volume", "throughput", "latency", "packet_loss", "prb_utilization"]
    )
    kpi_check["timestamp_parsed"] = pd.to_datetime(
        kpi_check["timestamp"], format="mixed", utc=True, errors="coerce"
    )

    # подтягиваем эталонные region и technology по уникальным cell_id
    kpi_check = kpi_check.merge(infra_unique, on="cell_id", how="left")

    kpi_errors = [[] for _ in range(len(kpi_check))]

    # 1 полнота
    add_error(kpi_errors, kpi_check["cell_id"].isna(), "DQ01", "Missing cell_id")
    add_error(kpi_errors, kpi_check["throughput"].isna(), "DQ02", "Missing throughput")
    add_error(kpi_errors, kpi_check["traffic_volume"].isna(), "DQ12", "Missing traffic_volume")
    add_error(kpi_errors, kpi_check["prb_utilization"].isna(), "DQ18", "Missing prb_utilization")
    add_error(kpi_errors, kpi_check["region"].isna(), "DQ19", "Missing region")
    add_error(kpi_errors, kpi_check["technology"].isna(), "DQ20", "Missing technology")

    add_error(
        kpi_errors,
        kpi_check["latency"].isna() & (kpi_check["traffic_volume_parsed"] > 0),
        "DQ03",
        "Missing latency when traffic_volume > 0"
    )
    add_error(
        kpi_errors,
        kpi_check["packet_loss"].isna() & (kpi_check["traffic_volume_parsed"] > 0),
        "DQ04",
        "Missing packet_loss when traffic_volume > 0"
    )

    # 2 нечисловые значения
    for col, error_code in [
        ("traffic_volume", "DQ13"),
        ("throughput", "DQ11"),
        ("latency", "DQ14"),
        ("packet_loss", "DQ15"),
        ("prb_utilization", "DQ16")
    ]:
        invalid_type = kpi_check[col].notna() & kpi_check[col + "_parsed"].isna()
        add_error(kpi_errors, invalid_type, error_code, f"Non-numeric value in {col}")

    # 3 допустимые диапазоны и справочники
    add_error(kpi_errors, kpi_check["traffic_volume_parsed"] < 0, "DQ05", "Negative traffic_volume")
    add_error(kpi_errors, kpi_check["throughput_parsed"] < 0, "DQ21", "Negative throughput")
    add_error(kpi_errors, kpi_check["latency_parsed"] < 0, "DQ22", "Negative latency")
    add_error(
        kpi_errors,
        (kpi_check["packet_loss_parsed"] < 0) | (kpi_check["packet_loss_parsed"] > 100),
        "DQ06",
        "packet_loss outside 0-100"
    )
    add_error(
        kpi_errors,
        (kpi_check["prb_utilization_parsed"] < 0) | (kpi_check["prb_utilization_parsed"] > 100),
        "DQ07",
        "prb_utilization outside 0-100"
    )

    invalid_tech_kpi = (
        kpi_check["technology"].notna()
        & ~kpi_check["technology"].isin(ALLOWED_TECHNOLOGIES)
    )
    add_error(kpi_errors, invalid_tech_kpi, "DQ23", "Unknown technology in KPI")

    # 4 время и построчный фильтр по возрасту записи
    # свежесть источника в целом считает представление marts.data_freshness
    add_error(kpi_errors, kpi_check["timestamp_parsed"].isna(), "DQ08", "Missing or invalid timestamp")

    if max_kpi_age_hours is not None:
        stale_kpi = (
            kpi_check["timestamp_parsed"].notna()
            & (kpi_check["timestamp_parsed"] < ref_now_utc - pd.Timedelta(hours=max_kpi_age_hours))
        )
        add_error(kpi_errors, stale_kpi, "DQ17", "KPI record is older than configured freshness threshold")

    # 5 ссылочная целостность и согласованность метаданных
    unknown_kpi_cells = (
        kpi_check["cell_id"].notna()
        & ~kpi_check["cell_id"].isin(existing_cells)
    )
    add_error(kpi_errors, unknown_kpi_cells, "DQ09", "cell_id not found in Infrastructure")

    ambiguous_kpi_cells = (
        kpi_check["cell_id"].notna()
        & kpi_check["cell_id"].isin(ambiguous_cells)
    )
    add_error(kpi_errors, ambiguous_kpi_cells, "DQ24", "cell_id is ambiguous (duplicate in Infrastructure)")

    region_mismatch = (
        kpi_check["region"].notna()
        & kpi_check["infra_region"].notna()
        & (kpi_check["region"] != kpi_check["infra_region"])
    )
    add_error(kpi_errors, region_mismatch, "DQ25", "region in KPI does not match Infrastructure")

    tech_mismatch = (
        kpi_check["technology"].notna()
        & kpi_check["infra_technology"].notna()
        & (kpi_check["technology"] != kpi_check["infra_technology"])
    )
    add_error(kpi_errors, tech_mismatch, "DQ26", "technology in KPI does not match Infrastructure")

    # 6 дубликаты
    # точная копия измерения лишняя а первая остается
    # копии с разными значениями конфликтуют и отклоняются все
    extra_kpi, conflicting_kpi = split_duplicates(
        kpi_check, ["cell_id", "timestamp_parsed"], KPI_VALUE_COLUMNS
    )
    add_error(kpi_errors, extra_kpi, "DQ10", "Duplicate KPI record")
    add_error(kpi_errors, conflicting_kpi, "DQ28", "Conflicting duplicate KPI record")

    # убираем служебные колонки справочника перед сохранением
    kpi_check = kpi_check.drop(columns=["infra_region", "infra_technology"])
    add_error(
        kpi_errors, kpi_check["cell_id"].isin(invalid_parent_cells), "DQ27",
        "cell_id refers to a rejected Infrastructure record"
    )
    kpi_check["quality_errors"] = kpi_errors
    kpi_valid, kpi_quarantine = split_valid_quarantine(kpi_check)

    events_check = events.copy()
    events_check["event_timestamp_parsed"] = pd.to_datetime(
        events_check["event_timestamp"], format="mixed", utc=True, errors="coerce"
    )
    events_check["received_at_parsed"] = pd.to_datetime(
        events_check["received_at"], format="mixed", utc=True, errors="coerce"
    )

    event_errors = [[] for _ in range(len(events_check))]

    add_error(event_errors, events_check["event_id"].isna(), "EVT01", "Missing event_id")

    # точная копия события лишняя а копии с разным содержимым конфликтуют
    extra_events, conflicting_events = split_duplicates(
        events_check, ["event_id"], EVENT_VALUE_COLUMNS
    )
    add_error(event_errors, extra_events, "EVT02", "Duplicate event_id")
    add_error(event_errors, conflicting_events, "EVT16", "Conflicting duplicate event_id")

    add_error(event_errors, events_check["cell_id"].isna(), "EVT03", "Missing cell_id")

    unknown_event_cells = (
        events_check["cell_id"].notna()
        & ~events_check["cell_id"].isin(existing_cells)
    )
    add_error(event_errors, unknown_event_cells, "EVT04", "cell_id not found in Infrastructure")

    ambiguous_event_cells = (
        events_check["cell_id"].notna()
        & events_check["cell_id"].isin(ambiguous_cells)
    )
    add_error(event_errors, ambiguous_event_cells, "EVT13", "cell_id is ambiguous (duplicate in Infrastructure)")

    add_error(event_errors, events_check["event_timestamp"].isna(), "EVT05", "Missing event_timestamp")
    add_error(
        event_errors,
        events_check["event_timestamp"].notna() & events_check["event_timestamp_parsed"].isna(),
        "EVT06",
        "Invalid event_timestamp"
    )
    add_error(event_errors, events_check["received_at"].isna(), "EVT07", "Missing received_at")
    add_error(
        event_errors,
        events_check["received_at"].notna() & events_check["received_at_parsed"].isna(),
        "EVT08",
        "Invalid received_at"
    )

    received_before_event = (
        events_check["event_timestamp_parsed"].notna()
        & events_check["received_at_parsed"].notna()
        & (events_check["received_at_parsed"] < events_check["event_timestamp_parsed"])
    )
    add_error(event_errors, received_before_event, "EVT14", "received_at is earlier than event_timestamp")

    add_error(event_errors, events_check["event_type"].isna(), "EVT09", "Missing event_type")
    add_error(event_errors, events_check["severity"].isna(), "EVT10", "Missing severity")
    add_error(event_errors, events_check["resolution_status"].isna(), "EVT11", "Missing resolution_status")

    if max_event_age_hours is not None:
        stale_events = (
            events_check["event_timestamp_parsed"].notna()
            & (events_check["event_timestamp_parsed"] < ref_now_utc - pd.Timedelta(hours=max_event_age_hours))
        )
        add_error(
            event_errors,
            stale_events,
            "EVT12",
            "Event is older than configured freshness threshold"
        )

    add_error(
        event_errors, events_check["cell_id"].isin(invalid_parent_cells), "EVT15",
        "cell_id refers to a rejected Infrastructure record"
    )
    events_check["quality_errors"] = event_errors
    events_valid, events_quarantine = split_valid_quarantine(events_check)
    return {
        "Infrastructure": (infrastructure_valid, infrastructure_quarantine),
        "KPI": (kpi_valid, kpi_quarantine),
        "Events": (events_valid, events_quarantine),
    }
