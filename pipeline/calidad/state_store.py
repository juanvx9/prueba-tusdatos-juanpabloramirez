from __future__ import annotations

import json
import os
import hashlib
from pathlib import Path
from typing import Any

from .config import MonitoringConfig


def load_state(path: Path | None = None) -> dict[str, Any]:
    state_path = path or MonitoringConfig().state_path
    if not state_path.exists():
        return {}
    try:
        return json.loads(state_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return {"state_load_error": f"Archivo de estado invalido: {state_path}"}


def write_state_atomic(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp_path, path)


def compact_record_state(records: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    return {
        str(record["id_registro"]): {
            "fuente": record.get("fuente"),
            "source_record_id": record.get("source_record_id"),
            "hash_contenido": record.get("hash_contenido"),
        }
        for record in records
        if record.get("id_registro")
    }


def source_state(records: list[dict[str, Any]], report: dict[str, Any], timestamp: str) -> dict[str, dict[str, Any]]:
    state: dict[str, dict[str, Any]] = {}
    by_source: dict[str, list[dict[str, Any]]] = {}
    for record in records:
        by_source.setdefault(str(record.get("fuente") or ""), []).append(record)
    for source, source_records in by_source.items():
        hashes = "".join(sorted(str(record.get("hash_contenido") or "") for record in source_records))
        state[source] = {
            "last_successful_update": timestamp,
            "record_count": len(source_records),
            "canonical_hash": hashlib.sha256(hashes.encode("utf-8")).hexdigest(),
            "raw_files": report.get("raw_files", {}).get(source, []),
            "source_version": report.get("source_versions", {}).get(source, {}),
            "metadata": report.get("metadata", {}).get(source, {}),
        }
    return state


def build_state_payload(
    *,
    previous_state: dict[str, Any],
    report: dict[str, Any],
    records: list[dict[str, Any]],
    alerts: list[dict[str, Any]],
    quality_status: str,
    monitoring_metrics: dict[str, Any],
    timestamp: str,
) -> dict[str, Any]:
    payload = dict(previous_state)
    payload["latest_attempt"] = {
        "run_id": report.get("run_id"),
        "timestamp": timestamp,
        "status": report.get("status"),
        "quality_status": quality_status,
    }
    if quality_status == "FAILED":
        return payload
    payload["last_successful_run"] = {
        "run_id": report.get("run_id"),
        "timestamp": timestamp,
        "status": report.get("status"),
        "quality_status": quality_status,
        "database": report.get("database"),
        "artifacts": {
            "ingestion_json": report.get("report_json"),
            "ingestion_md": report.get("report_md"),
        },
    }
    payload["sources"] = source_state(records, report, timestamp)
    payload["records"] = compact_record_state(records)
    payload["active_alerts"] = {
        "|".join([row.get("id_tercero", ""), row.get("id_registro", ""), row.get("fuente", "")]): {
            "id_tercero": row.get("id_tercero"),
            "id_registro": row.get("id_registro"),
            "fuente": row.get("fuente"),
            "tipo_match": row.get("tipo_match"),
            "score_similitud": row.get("score_similitud"),
        }
        for row in alerts
    }
    payload["alerted_third_parties"] = sorted({row.get("id_tercero") for row in alerts if row.get("id_tercero")})
    payload["monitoring_metrics"] = monitoring_metrics
    return payload
