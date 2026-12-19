"""тесты правил качества из dags/common/cleaned_quality.py

запуск внутри контейнера
docker compose exec airflow-scheduler python -m unittest discover -s /opt/airflow/tests -v
"""
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

# папка dags лежит рядом с tests и в репозитории и в контейнере
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dags"))

from common.cleaned_quality import validate  # noqa: E402

REFERENCE_TIME = datetime(2026, 12, 7, tzinfo=timezone.utc)


def infra_row(**changes):
    row = {
        "cell_id": "CELL_00001", "region": "Московская область", "city": "Химки",
        "technology": "5G", "installation_date": "2024-07-26",
        "equipment_type": "NR Macro", "vendor": "Samsung",
    }
    return {**row, **changes}


def kpi_row(**changes):
    row = {
        "cell_id": "CELL_00001", "timestamp": "2026-12-03T19:00:00Z",
        "technology": "5G", "region": "Московская область",
        "traffic_volume": "75.525", "throughput": "166.127", "latency": "23.142",
        "packet_loss": "0.673", "prb_utilization": "58.243",
    }
    return {**row, **changes}


def event_row(**changes):
    row = {
        "event_id": "EVT_000001", "cell_id": "CELL_00001",
        "event_timestamp": "2026-12-03T19:09:00Z", "received_at": "2026-12-03T19:17:00Z",
        "event_type": "POWER_WARNING", "severity": "warning",
        "description": "тест", "resolution_status": "open",
    }
    return {**row, **changes}


def run(infrastructure=None, kpi=None, events=None, **options):
    frames = {
        "Infrastructure": pd.DataFrame(infrastructure or [infra_row()]),
        "KPI": pd.DataFrame(kpi or [kpi_row()]),
        "Events": pd.DataFrame(events or [event_row()]),
    }
    return validate(frames, REFERENCE_TIME, **options)


def codes(frame):
    # список кодов ошибок для каждой строки в исходном порядке
    ordered = frame.sort_values("raw_position")
    return [[error["error_code"] for error in errors] for errors in ordered["quality_errors"]]


class ValidRecordsTest(unittest.TestCase):
    def test_correct_rows_pass_all_checks(self):
        result = run()
        for source, (valid, quarantine) in result.items():
            self.assertEqual(len(valid), 1, source)
            self.assertEqual(len(quarantine), 0, source)

    def test_values_are_converted_to_types(self):
        valid, _ = run()["KPI"]
        self.assertEqual(valid["packet_loss_parsed"].iloc[0], 0.673)
        self.assertEqual(valid["timestamp_parsed"].iloc[0], pd.Timestamp("2026-12-03T19:00:00Z"))


class SchemaTest(unittest.TestCase):
    def test_missing_column_stops_the_run(self):
        row = kpi_row()
        del row["latency"]
        with self.assertRaises(ValueError):
            run(kpi=[row])


class KpiRulesTest(unittest.TestCase):
    def test_packet_loss_above_100_goes_to_quarantine(self):
        valid, quarantine = run(kpi=[kpi_row(packet_loss="140")])["KPI"]
        self.assertEqual(len(valid), 0)
        self.assertEqual(codes(quarantine), [["DQ06"]])

    def test_missing_cell_id(self):
        _, quarantine = run(kpi=[kpi_row(cell_id="")])["KPI"]
        self.assertIn("DQ01", codes(quarantine)[0])

    def test_non_numeric_value(self):
        _, quarantine = run(kpi=[kpi_row(throughput="abc")])["KPI"]
        self.assertEqual(codes(quarantine), [["DQ11"]])

    def test_unknown_cell(self):
        _, quarantine = run(kpi=[kpi_row(cell_id="CELL_99999")])["KPI"]
        self.assertEqual(codes(quarantine), [["DQ09"]])

    def test_region_differs_from_infrastructure(self):
        _, quarantine = run(kpi=[kpi_row(region="Тверская область")])["KPI"]
        self.assertEqual(codes(quarantine), [["DQ25"]])

    def test_row_age_filter_is_off_by_default(self):
        valid, _ = run()["KPI"]
        self.assertEqual(len(valid), 1)

    def test_row_age_filter_when_enabled(self):
        _, quarantine = run(max_kpi_age_hours=24)["KPI"]
        self.assertEqual(codes(quarantine), [["DQ17"]])


class DuplicateTest(unittest.TestCase):
    def test_exact_kpi_copy_keeps_first_row(self):
        valid, quarantine = run(kpi=[kpi_row(), kpi_row()])["KPI"]
        self.assertEqual(list(valid["raw_position"]), [0])
        self.assertEqual(list(quarantine["raw_position"]), [1])
        self.assertEqual(codes(quarantine), [["DQ10"]])

    def test_same_time_in_another_format_is_a_copy(self):
        rows = [kpi_row(), kpi_row(timestamp="2026-12-03 19:00:00+00:00")]
        valid, quarantine = run(kpi=rows)["KPI"]
        self.assertEqual(len(valid), 1)
        self.assertEqual(codes(quarantine), [["DQ10"]])

    def test_conflicting_kpi_copies_are_all_rejected(self):
        rows = [kpi_row(), kpi_row(latency="99.9")]
        valid, quarantine = run(kpi=rows)["KPI"]
        self.assertEqual(len(valid), 0)
        self.assertEqual(codes(quarantine), [["DQ28"], ["DQ28"]])

    def test_exact_event_copy_keeps_first_row(self):
        valid, quarantine = run(events=[event_row(), event_row()])["Events"]
        self.assertEqual(list(valid["raw_position"]), [0])
        self.assertEqual(codes(quarantine), [["EVT02"]])

    def test_conflicting_events_are_all_rejected(self):
        rows = [event_row(), event_row(severity="critical")]
        valid, quarantine = run(events=rows)["Events"]
        self.assertEqual(len(valid), 0)
        self.assertEqual(codes(quarantine), [["EVT16"], ["EVT16"]])

    def test_exact_infrastructure_copy_does_not_break_kpi(self):
        result = run(infrastructure=[infra_row(), infra_row()])
        valid_infra, quarantine_infra = result["Infrastructure"]
        self.assertEqual(len(valid_infra), 1)
        self.assertEqual(codes(quarantine_infra), [["INF02"]])
        valid_kpi, quarantine_kpi = result["KPI"]
        self.assertEqual(len(valid_kpi), 1)
        self.assertEqual(len(quarantine_kpi), 0)

    def test_conflicting_infrastructure_rejects_dependent_rows(self):
        result = run(infrastructure=[infra_row(), infra_row(city="Балашиха")])
        self.assertEqual(codes(result["Infrastructure"][1]), [["INF09"], ["INF09"]])
        self.assertEqual(codes(result["KPI"][1]), [["DQ24"]])
        self.assertEqual(codes(result["Events"][1]), [["EVT13"]])


class EventRulesTest(unittest.TestCase):
    def test_event_received_before_it_happened(self):
        row = event_row(event_timestamp="2026-12-04T10:00:00Z", received_at="2026-12-03T18:59:00Z")
        valid, quarantine = run(events=[row])["Events"]
        self.assertEqual(len(valid), 0)
        self.assertEqual(codes(quarantine), [["EVT14"]])

    def test_late_event_stays_valid(self):
        row = event_row(event_timestamp="2026-12-03T10:00:00Z", received_at="2026-12-03T19:00:00Z")
        valid, quarantine = run(events=[row])["Events"]
        self.assertEqual(len(valid), 1)
        self.assertEqual(len(quarantine), 0)


class InfrastructureRulesTest(unittest.TestCase):
    def test_rejected_cell_rejects_dependent_rows(self):
        result = run(infrastructure=[infra_row(technology="3G")])
        self.assertEqual(codes(result["Infrastructure"][1]), [["INF04"]])
        self.assertIn("DQ27", codes(result["KPI"][1])[0])
        self.assertIn("EVT15", codes(result["Events"][1])[0])


if __name__ == "__main__":
    unittest.main()
