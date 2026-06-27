from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any


def _stable_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _alert_id(execution_id: str, alert: dict[str, str]) -> str:
    key = "|".join(
        [
            execution_id,
            alert.get("id_tercero", ""),
            alert.get("id_registro", ""),
            alert.get("fuente", ""),
            alert.get("tipo_match", ""),
        ]
    )
    return "ALT-" + hashlib.sha1(key.encode("utf-8")).hexdigest()[:16].upper()


def build_lineage_rows(
    *,
    alerts: list[dict[str, str]],
    records: list[dict[str, Any]],
    report: dict[str, Any],
    execution_id: str,
    normalization_version: str,
) -> list[dict[str, Any]]:
    records_by_id = {str(record.get("id_registro")): record for record in records}
    rows: list[dict[str, Any]] = []
    for alert in alerts:
        record = records_by_id.get(alert.get("id_registro"), {})
        raw_payload = record.get("raw_payload") or {}
        source = alert.get("fuente") or record.get("fuente")
        raw_files = report.get("raw_files", {}).get(source, []) if source else []
        source_metadata = report.get("metadata", {}).get(source, {}) if source else {}
        rows.append(
            {
                "alert_id": _alert_id(execution_id, alert),
                "execution_id": execution_id,
                "id_tercero": alert.get("id_tercero"),
                "id_registro": alert.get("id_registro"),
                "fuente": source,
                "id_registro_original": record.get("source_record_id"),
                "source_record_hash": hashlib.sha256(_stable_json(raw_payload).encode("utf-8")).hexdigest() if raw_payload else None,
                "canonical_record_hash": record.get("hash_contenido"),
                "source_location": raw_files[0] if raw_files else None,
                "source_version": source_metadata.get("downloaded_at") or source_metadata.get("world_bank_rows_extracted") or report.get("run_id"),
                "ingestion_timestamp": record.get("fecha_ingesta"),
                "normalization_version": normalization_version,
                "matching_engine_version": alert.get("version_motor"),
                "matching_rule": alert.get("tipo_match"),
                "score_similitud": float(alert.get("score_similitud") or 0.0),
            }
        )
    return rows


def write_lineage(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False) + "\n")
