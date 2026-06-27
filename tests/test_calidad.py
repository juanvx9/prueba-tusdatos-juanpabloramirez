from __future__ import annotations

import csv
import datetime as dt
import tempfile
import unittest
from pathlib import Path

from pipeline.calidad.change_detector import detect_record_changes, incremental_matching_plan, summarize_changes
from pipeline.calidad.config import MonitoringConfig
from pipeline.calidad.lineage import build_lineage_rows
from pipeline.calidad.monitoring import build_monitoring_metrics, evaluate_operational_alerts
from pipeline.calidad.notifications import generate_new_match_events
from pipeline.calidad.rules import evaluate_quality_rules


VALID_HASH = "a" * 64


class CalidadRulesTests(unittest.TestCase):
    def test_quality_rules_detect_invalid_values(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            terceros_path = tmp_path / "terceros.csv"
            with terceros_path.open("w", encoding="utf-8", newline="") as handle:
                writer = csv.DictWriter(handle, fieldnames=["id_tercero"])
                writer.writeheader()
                writer.writerow({"id_tercero": "T1"})
            alerts_path = tmp_path / "alerts.csv"
            with alerts_path.open("w", encoding="utf-8", newline="") as handle:
                writer = csv.DictWriter(
                    handle,
                    fieldnames=["id_tercero", "id_registro", "fuente", "tipo_match", "score_similitud"],
                )
                writer.writeheader()
                writer.writerow(
                    {
                        "id_tercero": "MISSING",
                        "id_registro": "S1",
                        "fuente": "TEST",
                        "tipo_match": "BAD",
                        "score_similitud": "1.5",
                    }
                )
            records = [
                {
                    "id_registro": "S1",
                    "fuente": "",
                    "source_record_id": "",
                    "aliases": "ALIAS UNO",
                    "fecha_sancion": "2999-01-01",
                    "hash_contenido": "",
                },
                {
                    "id_registro": "S2",
                    "fuente": "TEST",
                    "source_record_id": "SRC1",
                    "aliases": [],
                    "fecha_sancion": "2020-01-01",
                    "hash_contenido": VALID_HASH,
                },
                {
                    "id_registro": "S3",
                    "fuente": "TEST",
                    "source_record_id": "SRC1",
                    "aliases": [],
                    "fecha_sancion": "2020-01-01",
                    "hash_contenido": "b" * 64,
                },
            ]
            results = evaluate_quality_rules(
                records=records,
                records_by_source={"TEST": 2},
                selected_sources=["TEST", "OFAC"],
                errors=[],
                alerts_path=alerts_path,
                terceros_path=terceros_path,
                execution_id="RUN",
                timestamp="2026-06-26T00:00:00+00:00",
                sample_limit=5,
            )
        by_rule = {result.rule_id: result for result in results if result.source in {"ALL", "MATCHING"}}
        self.assertEqual(by_rule["DQ_SOURCE_REQUIRED"].status, "FAILED")
        self.assertEqual(by_rule["DQ_ALIASES_VALID_LIST"].status, "FAILED")
        self.assertEqual(by_rule["DQ_SANCTION_DATE_NOT_FUTURE"].status, "FAILED")
        self.assertEqual(by_rule["DQ_CONTENT_HASH_CONSISTENCY"].status, "FAILED")
        self.assertEqual(by_rule["DQ_SOURCE_RECORD_ID_REQUIRED"].status, "FAILED")
        self.assertEqual(by_rule["DQ_MATCH_REFERENTIAL_INTEGRITY"].status, "FAILED")
        empty_source = [result for result in results if result.rule_id == "DQ_ACTIVE_SOURCE_EMPTY" and result.source == "OFAC"][0]
        self.assertEqual(empty_source.status, "FAILED")


class ChangeDetectorTests(unittest.TestCase):
    def test_change_types(self) -> None:
        previous = {
            "A": {"fuente": "OFAC", "source_record_id": "1", "hash_contenido": "h1"},
            "B": {"fuente": "OFAC", "source_record_id": "2", "hash_contenido": "h2"},
        }
        current = [
            {"id_registro": "A", "fuente": "OFAC", "source_record_id": "1", "hash_contenido": "h1"},
            {"id_registro": "C", "fuente": "UN", "source_record_id": "3", "hash_contenido": "h3"},
            {"id_registro": "B", "fuente": "OFAC", "source_record_id": "2", "hash_contenido": "h4"},
        ]
        changes = detect_record_changes(previous_records=previous, current_records=current, execution_id="RUN", detected_at="now")
        counts = summarize_changes(changes)["counts"]
        self.assertEqual(counts["UNCHANGED"], 1)
        self.assertEqual(counts["UPDATED"], 1)
        self.assertEqual(counts["NEW"], 1)
        self.assertEqual(counts["REMOVED"], 0)
        plan = incremental_matching_plan(changes)
        self.assertEqual(plan["records_to_match_count"], 2)


class MonitoringNotificationLineageTests(unittest.TestCase):
    def test_notifications_do_not_repeat_previously_alerted_third_party(self) -> None:
        alerts = [
            {"id_tercero": "T1", "id_registro": "S1", "fuente": "OFAC", "tipo_match": "EXACTO_NOMBRE", "score_similitud": "1.0"},
            {"id_tercero": "T2", "id_registro": "S2", "fuente": "UN", "tipo_match": "FUZZY_NOMBRE", "score_similitud": "0.9"},
        ]
        events = generate_new_match_events(
            current_alerts=alerts,
            previous_state={"alerted_third_parties": ["T1"]},
            execution_id="RUN",
            detected_at="now",
        )
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["id_tercero"], "T2")

    def test_monitoring_alerts_first_run(self) -> None:
        metrics = build_monitoring_metrics(
            report={
                "run_id": "RUN",
                "records_total": 10,
                "records_by_source": {"OFAC": 10},
                "timings": {"OFAC": {"download_seconds": 1.0}, "load_seconds": 1.0},
            },
            change_summary={"counts": {"NEW": 10, "UPDATED": 0, "UNCHANGED": 0, "REMOVED": 0}, "by_source": {"OFAC": {"NEW": 10}}},
            quality_results=[],
            alerts=[{"tipo_match": "FUZZY_NOMBRE", "fuente": "OFAC", "score_similitud": "0.9"}],
            matching_metrics={"total_alertas": 1, "alertas_revision_manual": 1},
            matching_evaluation={"precision": 1.0, "recall": 1.0, "f1_score": 1.0},
            timestamp="2026-06-26T00:00:00+00:00",
        )
        alerts = evaluate_operational_alerts(
            metrics=metrics,
            report={"run_id": "RUN", "records_by_source": {"OFAC": 10}},
            previous_state={},
            quality_results=[],
            timestamp="2026-06-26T00:00:00+00:00",
            config=MonitoringConfig(review_queue_threshold=0),
        )
        self.assertGreaterEqual(len({alert.alert_id for alert in alerts}), 5)
        self.assertTrue(any(alert.alert_id == "OPS_REVIEW_QUEUE_HIGH" and alert.status == "TRIGGERED" for alert in alerts))

    def test_lineage_links_alert_to_canonical_record(self) -> None:
        rows = build_lineage_rows(
            alerts=[
                {
                    "id_tercero": "T1",
                    "id_registro": "S1",
                    "fuente": "OFAC",
                    "tipo_match": "EXACTO_NOMBRE",
                    "score_similitud": "1.0",
                    "version_motor": "matching-v1.0",
                }
            ],
            records=[
                {
                    "id_registro": "S1",
                    "fuente": "OFAC",
                    "source_record_id": "123",
                    "hash_contenido": VALID_HASH,
                    "raw_payload": {"uid": "123"},
                    "fecha_ingesta": "2026-06-26T00:00:00+00:00",
                }
            ],
            report={"run_id": "RUN", "raw_files": {"OFAC": ["data/raw/ofac/sdn.xml"]}, "metadata": {}},
            execution_id="RUN",
            normalization_version="canonical-v1.0",
        )
        self.assertEqual(rows[0]["id_registro_original"], "123")
        self.assertEqual(rows[0]["canonical_record_hash"], VALID_HASH)
        self.assertEqual(rows[0]["matching_engine_version"], "matching-v1.0")


if __name__ == "__main__":
    unittest.main()
