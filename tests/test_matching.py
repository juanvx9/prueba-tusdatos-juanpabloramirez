from __future__ import annotations

import csv
import json
import tempfile
import unittest
from pathlib import Path

import duckdb

from pipeline.matching.config import MatchingConfig
from pipeline.matching.engine import (
    build_indexes,
    combined_fuzzy_score,
    consolidate_alerts,
    match_fuzzy_names,
    load_third_parties,
    match_aliases,
    match_documents,
    match_exact_names,
    run_matching,
)
from pipeline.matching.evaluator import evaluate_alerts
from pipeline.matching.models import MatchAlert, SanctionRecord
from pipeline.matching.normalization import is_valid_document, normalize_doc, normalize_name


class MatchingNormalizationTests(unittest.TestCase):
    def test_normalize_name(self) -> None:
        self.assertEqual(normalize_name("  José-Luis  D'Ávila  "), "JOSE LUIS DAVILA")
        self.assertEqual(normalize_name("Comercial Andina S.A.S.", remove_legal_suffixes=True), "COMERCIAL ANDINA")
        self.assertEqual(normalize_name(None), "")

    def test_normalize_doc(self) -> None:
        self.assertEqual(normalize_doc(" 12.345-AB "), "12345AB")
        self.assertEqual(normalize_doc(None), "")
        self.assertTrue(is_valid_document("ROWR780916HSRMRM03"))
        self.assertTrue(is_valid_document("AB-123456"))
        self.assertFalse(is_valid_document("SEE SECTION 11 OF EXECUTIVE ORDER 14024"))


def sanction(
    id_registro: str = "S1",
    nombre: str = "JUAN CARLOS",
    apellido: str = "PEREZ",
    documento: str = "12345",
    aliases: tuple[str, ...] = (),
    nacionalidad: tuple[str, ...] = ("CO",),
) -> SanctionRecord:
    full = normalize_name(f"{nombre} {apellido}")
    return SanctionRecord(
        id_registro=id_registro,
        fuente="TEST",
        tipo_sujeto="PERSONA_NATURAL",
        nombres=nombre,
        apellidos=apellido,
        aliases=aliases,
        fecha_nacimiento="",
        nacionalidad=nacionalidad,
        numero_documento=documento,
        nombre_original=f"{nombre} {apellido}".strip(),
        nombre_normalizado=full,
        documento_normalizado=normalize_doc(documento),
    )


class MatchingRuleTests(unittest.TestCase):
    def setUp(self) -> None:
        self.config = MatchingConfig()
        self.records = [
            sanction(aliases=("CARLOS PEREZ",)),
            sanction("S2", "MARIA", "LOPEZ", "999"),
        ]
        self.indexes = build_indexes(self.records, self.config)

    def third_party_csv(self, rows: list[dict[str, str]], path: Path) -> list:
        fields = [
            "id_tercero",
            "tipo_sujeto",
            "nombres",
            "apellidos",
            "fecha_nacimiento",
            "nacionalidad",
            "numero_documento",
            "tipo_documento",
            "pais_residencia",
        ]
        with path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)
        return load_third_parties(path, self.config)

    def test_document_exact_empty_does_not_match(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            terceros = self.third_party_csv(
                [
                    {
                        "id_tercero": "T1",
                        "tipo_sujeto": "PERSONA_NATURAL",
                        "nombres": "OTRO",
                        "apellidos": "NOMBRE",
                        "fecha_nacimiento": "",
                        "nacionalidad": "CO",
                        "numero_documento": "12345",
                        "tipo_documento": "CC",
                        "pais_residencia": "CO",
                    },
                    {
                        "id_tercero": "T2",
                        "tipo_sujeto": "PERSONA_NATURAL",
                        "nombres": "SIN",
                        "apellidos": "DOC",
                        "fecha_nacimiento": "",
                        "nacionalidad": "CO",
                        "numero_documento": "",
                        "tipo_documento": "CC",
                        "pais_residencia": "CO",
                    },
                ],
                Path(tmp) / "terceros.csv",
            )
        alerts = match_documents(terceros, self.indexes, self.config, "now")
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0].tipo_match, "EXACTO_DOCUMENTO")
        self.assertEqual(alerts[0].score_similitud, 1.0)

    def test_exact_name_and_alias(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            terceros = self.third_party_csv(
                [
                    {
                        "id_tercero": "T1",
                        "tipo_sujeto": "PERSONA_NATURAL",
                        "nombres": "juan carlos",
                        "apellidos": "pérez",
                        "fecha_nacimiento": "",
                        "nacionalidad": "CO",
                        "numero_documento": "",
                        "tipo_documento": "CC",
                        "pais_residencia": "CO",
                    },
                    {
                        "id_tercero": "T2",
                        "tipo_sujeto": "PERSONA_NATURAL",
                        "nombres": "Carlos",
                        "apellidos": "Perez",
                        "fecha_nacimiento": "",
                        "nacionalidad": "CO",
                        "numero_documento": "",
                        "tipo_documento": "CC",
                        "pais_residencia": "CO",
                    },
                ],
                Path(tmp) / "terceros.csv",
            )
        self.assertEqual(match_exact_names(terceros, self.indexes, self.config, "now")[0].tipo_match, "EXACTO_NOMBRE")
        self.assertEqual(match_aliases(terceros, self.indexes, self.config, "now")[0].tipo_match, "ALIAS")

    def test_fuzzy_scores(self) -> None:
        score, jaro, token = combined_fuzzy_score("JUAN CARLOS PEREZ", "JUAN CARLOS PERES", self.config)
        self.assertGreaterEqual(score, self.config.auto_match_threshold)
        self.assertGreater(jaro, 0.9)
        self.assertGreater(token, 0.9)
        low_score, _, _ = combined_fuzzy_score("JUAN CARLOS PEREZ", "EMPRESA NACIONAL ANDINA", self.config)
        self.assertLess(low_score, self.config.fuzzy_threshold)

    def test_partial_country_boost(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            record = sanction("S3", "JUAN CARLOS", "PEREZ GOMEZ", "", nacionalidad=("CO",))
            terceros = self.third_party_csv(
                [
                    {
                        "id_tercero": "T3",
                        "tipo_sujeto": "PERSONA_NATURAL",
                        "nombres": "JUAN",
                        "apellidos": "PEREZ",
                        "fecha_nacimiento": "",
                        "nacionalidad": "CO",
                        "numero_documento": "",
                        "tipo_documento": "CC",
                        "pais_residencia": "CO",
                    }
                ],
                Path(tmp) / "terceros.csv",
            )
        alerts, _ = match_fuzzy_names(terceros, build_indexes([record], self.config), self.config, "now")
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0].tipo_match, "FUZZY_NOMBRE")
        self.assertGreaterEqual(alerts[0].score_similitud, self.config.partial_country_boost_score)
        self.assertIn("partial_country", alerts[0].regla_blocking)

    def test_consolidation_priority(self) -> None:
        fuzzy = MatchAlert("T1", "S1", "TEST", "FUZZY_NOMBRE", 0.99, "A", "A", False)
        doc = MatchAlert("T1", "S1", "TEST", "EXACTO_DOCUMENTO", 1.0, "A", "A", False)
        consolidated = consolidate_alerts([fuzzy, doc])
        self.assertEqual(len(consolidated), 1)
        self.assertEqual(consolidated[0].tipo_match, "EXACTO_DOCUMENTO")


class EvaluationTests(unittest.TestCase):
    def test_evaluation_metrics(self) -> None:
        alerts = [
            MatchAlert("T1", "S1", "TEST", "EXACTO_NOMBRE", 1.0, "A", "A", False),
            MatchAlert("T2", "S2", "TEST", "FUZZY_NOMBRE", 0.9, "B", "B", True),
        ]
        truth = [
            {"id_tercero": "T1", "id_registro": "S1", "match_type": "EXACT_NAME"},
            {"id_tercero": "T3", "id_registro": "S3", "match_type": "ALIAS"},
        ]
        result = evaluate_alerts(alerts, truth)
        self.assertEqual(result["true_positives"], 1)
        self.assertEqual(result["false_positives"], 1)
        self.assertEqual(result["false_negatives"], 1)
        self.assertEqual(result["precision"], 0.5)
        self.assertEqual(result["recall"], 0.5)
        self.assertEqual(result["f1_score"], 0.5)


class MatchingIntegrationTests(unittest.TestCase):
    def test_run_matching_small_dataset(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            db_path = tmp_path / "sanciones.duckdb"
            conn = duckdb.connect(str(db_path))
            conn.execute(
                """
                CREATE TABLE sanctions_current (
                    id_registro TEXT, fuente TEXT, tipo_sujeto TEXT, nombres TEXT, apellidos TEXT,
                    aliases TEXT, fecha_nacimiento TEXT, nacionalidad TEXT, numero_documento TEXT, activo INTEGER
                )
                """
            )
            conn.execute(
                """
                INSERT INTO sanctions_current VALUES
                ('S1', 'TEST', 'PERSONA_NATURAL', 'JUAN CARLOS', 'PEREZ', '["CARLOS PEREZ"]', '', '["CO"]', '12345', 1)
                """
            )
            conn.close()
            terceros_path = tmp_path / "terceros.csv"
            with terceros_path.open("w", encoding="utf-8", newline="") as handle:
                writer = csv.DictWriter(
                    handle,
                    fieldnames=[
                        "id_tercero",
                        "tipo_sujeto",
                        "nombres",
                        "apellidos",
                        "fecha_nacimiento",
                        "nacionalidad",
                        "numero_documento",
                        "tipo_documento",
                        "pais_residencia",
                    ],
                )
                writer.writeheader()
                writer.writerow(
                    {
                        "id_tercero": "T1",
                        "tipo_sujeto": "PERSONA_NATURAL",
                        "nombres": "JUAN CARLOS",
                        "apellidos": "PEREZ",
                        "fecha_nacimiento": "",
                        "nacionalidad": "CO",
                        "numero_documento": "12345",
                        "tipo_documento": "CC",
                        "pais_residencia": "CO",
                    }
                )
            truth_path = tmp_path / "truth.csv"
            with truth_path.open("w", encoding="utf-8", newline="") as handle:
                writer = csv.DictWriter(handle, fieldnames=["id_tercero", "id_registro", "fuente", "match_type"])
                writer.writeheader()
                writer.writerow({"id_tercero": "T1", "id_registro": "S1", "fuente": "TEST", "match_type": "DOCUMENT"})
            result = run_matching(
                terceros_path=terceros_path,
                db_path=db_path,
                reports_dir=tmp_path / "reports",
                ground_truth_path=truth_path,
                config=MatchingConfig(),
                run_id="TEST",
            )
            self.assertEqual(result["metrics"]["total_alertas"], 1)
            self.assertEqual(result["alerts"][0].tipo_match, "EXACTO_DOCUMENTO")
            self.assertEqual(result["evaluation"]["f1_score"], 1.0)
            self.assertTrue((tmp_path / "reports" / "alertas_matching.csv").exists())


if __name__ == "__main__":
    unittest.main()
