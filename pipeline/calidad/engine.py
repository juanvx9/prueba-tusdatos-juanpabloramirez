from __future__ import annotations

import csv
import datetime as dt
import hashlib
import json
from pathlib import Path
from typing import Any

from .change_detector import detect_record_changes, incremental_matching_plan, summarize_changes, write_change_report
from .config import MonitoringConfig, REPORTS_DIR, SOURCE_LABELS
from .lineage import build_lineage_rows, write_lineage
from .models import max_severity, quality_global_status
from .monitoring import (
    build_monitoring_metrics,
    evaluate_operational_alerts,
    load_json_if_exists,
    write_monitoring_report,
    write_operational_alerts,
)
from .notifications import generate_new_match_events, write_jsonl
from .rules import evaluate_quality_rules, read_csv_dicts
from .state_store import build_state_payload, load_state, write_state_atomic


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()


def _path_from_output(outputs: dict[str, Any] | None, key: str) -> Path | None:
    if not outputs:
        return None
    value = outputs.get(key)
    return Path(value) if value else None


def _read_alerts(path: Path | None) -> list[dict[str, str]]:
    if path is None or not path.exists():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def _file_hash(path: Path) -> str | None:
    if not path.exists() or not path.is_file():
        return None
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def source_versions(report: dict[str, Any], timestamp: str) -> dict[str, dict[str, Any]]:
    versions: dict[str, dict[str, Any]] = {}
    for source, raw_files in report.get("raw_files", {}).items():
        file_entries: list[dict[str, Any]] = []
        for raw_file in raw_files:
            path = Path(raw_file)
            file_entries.append(
                {
                    "path": str(path),
                    "exists": path.exists(),
                    "size_bytes": path.stat().st_size if path.exists() else None,
                    "modified_at": dt.datetime.fromtimestamp(path.stat().st_mtime, tz=dt.timezone.utc).isoformat() if path.exists() else None,
                    "file_hash": _file_hash(path),
                }
            )
        versions[source] = {
            "fuente": source,
            "execution_id": report.get("run_id"),
            "retrieved_at": timestamp,
            "etag": None,
            "last_modified": None,
            "files": file_entries,
            "file_hash": hashlib.sha256("".join(entry.get("file_hash") or "" for entry in file_entries).encode("utf-8")).hexdigest()
            if file_entries
            else None,
            "record_count": report.get("records_by_source", {}).get(source, 0),
            "status": "SUCCESS" if report.get("records_by_source", {}).get(source, 0) else "EMPTY",
        }
    return versions


def diagnostic_snapshot() -> dict[str, str]:
    return {
        "calidad_fuente_obligatoria": "NO_IMPLEMENTADO_ANTES",
        "calidad_fuentes_activas_con_registros": "PARCIALMENTE_IMPLEMENTADO_ANTES",
        "calidad_aliases_lista": "PARCIALMENTE_IMPLEMENTADO_ANTES",
        "calidad_fecha_sancion_valida": "PARCIALMENTE_IMPLEMENTADO_ANTES",
        "calidad_hash_consistente": "PARCIALMENTE_IMPLEMENTADO_ANTES",
        "calidad_integridad_alertas": "NO_IMPLEMENTADO_ANTES",
        "actualizacion_deteccion_cambios": "IMPLEMENTADO_PARCIALMENTE_ANTES",
        "actualizacion_estado_ejecucion_anterior": "NO_IMPLEMENTADO_ANTES",
        "actualizacion_matching_incremental": "NO_IMPLEMENTADO_ANTES",
        "actualizacion_notificacion_nuevos_matches": "NO_IMPLEMENTADO_ANTES",
        "monitoreo_registros_por_fuente": "IMPLEMENTADO_ANTES",
        "monitoreo_tasa_cambio": "PARCIALMENTE_IMPLEMENTADO_ANTES",
        "monitoreo_tiempos": "IMPLEMENTADO_ANTES",
        "monitoreo_alertas_matching": "IMPLEMENTADO_ANTES",
        "monitoreo_score_promedio": "NO_IMPLEMENTADO_ANTES",
        "monitoreo_alertas_operacionales": "NO_IMPLEMENTADO_ANTES",
        "monitoreo_linaje": "NO_IMPLEMENTADO_ANTES",
    }


def write_quality_report(path: Path, md_path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    lines = [
        "# Reporte de calidad de datos",
        "",
        f"- Execution ID: {payload['execution_id']}",
        f"- Estado global: {payload['global_status']}",
        f"- Severidad maxima: {payload['max_severity']}",
        f"- Reglas totales: {payload['summary']['total_rules']}",
        f"- Aprobadas: {payload['summary']['passed_rules']}",
        f"- Fallidas: {payload['summary']['failed_rules']}",
        f"- Advertencias: {payload['summary']['warning_rules']}",
        f"- Omitidas: {payload['summary']['skipped_rules']}",
        f"- Registros invalidos: {payload['summary']['invalid_records']}",
        "",
        "## Reglas",
    ]
    for result in payload["results"]:
        lines.append(
            f"- {result['rule_id']} [{result['severity']}] {result['status']}: "
            f"{result['failed_records']}/{result['records_evaluated']} fallidos"
        )
    md_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def quality_summary(results: list[Any]) -> dict[str, Any]:
    return {
        "total_rules": len(results),
        "passed_rules": sum(1 for result in results if result.status == "PASSED"),
        "failed_rules": sum(1 for result in results if result.status == "FAILED"),
        "warning_rules": sum(1 for result in results if result.status == "WARNING"),
        "skipped_rules": sum(1 for result in results if result.status == "SKIPPED"),
        "invalid_records": sum(result.failed_records for result in results),
        "results_by_source": {
            source: {
                "failed_rules": sum(1 for result in results if result.source == source and result.status == "FAILED"),
                "invalid_records": sum(result.failed_records for result in results if result.source == source),
            }
            for source in sorted({result.source for result in results})
        },
    }


def run_quality_observability(
    *,
    report: dict[str, Any],
    records: list[dict[str, Any]],
    selected_sources: list[str] | None = None,
    terceros_path: Path | None = None,
    matching_outputs: dict[str, Any] | None = None,
    reports_dir: Path = REPORTS_DIR,
    config: MonitoringConfig | None = None,
) -> dict[str, Any]:
    config = config or MonitoringConfig()
    timestamp = report.get("finished_at") or utc_now()
    execution_id = str(report.get("run_id"))
    selected_sources = selected_sources or SOURCE_LABELS
    terceros_path = terceros_path or Path("data") / "terceros.csv"
    previous_state = load_state(config.state_path)
    report["source_versions"] = source_versions(report, timestamp)

    alerts_path = _path_from_output(matching_outputs, "alertas")
    metrics_path = _path_from_output(matching_outputs, "metricas")
    evaluation_path = _path_from_output(matching_outputs, "evaluacion")
    alerts = _read_alerts(alerts_path)
    matching_metrics = load_json_if_exists(metrics_path)
    matching_evaluation = load_json_if_exists(evaluation_path)

    quality_results = evaluate_quality_rules(
        records=records,
        records_by_source=report.get("records_by_source", {}),
        selected_sources=selected_sources,
        errors=report.get("errors", []),
        alerts_path=alerts_path,
        terceros_path=terceros_path,
        execution_id=execution_id,
        timestamp=timestamp,
        sample_limit=config.sample_failure_limit,
    )
    global_status = quality_global_status(quality_results)
    quality_payload = {
        "execution_id": execution_id,
        "execution_timestamp": timestamp,
        "diagnostic": diagnostic_snapshot(),
        "global_status": global_status,
        "max_severity": max_severity(quality_results),
        "severity_policy": {
            "CRITICAL": "FAILED",
            "ERROR": "SUCCESS_WITH_WARNINGS",
            "WARNING": "SUCCESS_WITH_WARNINGS",
            "INFO": "SUCCESS",
        },
        "summary": quality_summary(quality_results),
        "results": [result.to_dict() for result in quality_results],
    }
    quality_json = reports_dir / "calidad_datos.json"
    quality_md = reports_dir / "reporte_calidad.md"
    write_quality_report(quality_json, quality_md, quality_payload)

    previous_records = previous_state.get("records", {}) if isinstance(previous_state, dict) else {}
    previous_engine_version = previous_state.get("monitoring_metrics", {}).get("matching_engine_version") if isinstance(previous_state, dict) else None
    current_engine_version = matching_metrics.get("version_motor")
    engine_changed = bool(previous_engine_version and current_engine_version and previous_engine_version != current_engine_version)
    changes = detect_record_changes(
        previous_records=previous_records,
        current_records=records,
        execution_id=execution_id,
        detected_at=timestamp,
    )
    plan = incremental_matching_plan(changes, matching_engine_version_changed=engine_changed)
    change_json = reports_dir / f"cambios_{execution_id}.json"
    change_payload = write_change_report(change_json, changes, plan)

    monitoring_metrics = build_monitoring_metrics(
        report=report,
        change_summary=change_payload["summary"],
        quality_results=quality_results,
        alerts=alerts,
        matching_metrics=matching_metrics,
        matching_evaluation=matching_evaluation,
        timestamp=timestamp,
    )
    monitoring_metrics["match_rate"] = (
        round(float(monitoring_metrics["generated_matches"]) / float(monitoring_metrics["records_total"]), 6)
        if monitoring_metrics["records_total"]
        else 0.0
    )
    monitoring_metrics["matching_engine_version"] = current_engine_version
    op_alerts = evaluate_operational_alerts(
        metrics=monitoring_metrics,
        report=report,
        previous_state=previous_state,
        quality_results=quality_results,
        timestamp=timestamp,
        config=config,
    )
    monitoring_payload = {
        "execution_id": execution_id,
        "timestamp": timestamp,
        "pipeline_status": global_status,
        "metrics": monitoring_metrics,
        "source_versions": report["source_versions"],
        "report_references": {
            "quality": str(quality_json),
            "changes": str(change_json),
            "matching_metrics": str(metrics_path) if metrics_path else None,
            "matching_evaluation": str(evaluation_path) if evaluation_path else None,
        },
    }
    monitoring_json = reports_dir / "metricas_monitoreo.json"
    write_monitoring_report(monitoring_json, monitoring_payload)
    op_alerts_path = reports_dir / "alertas_operacionales.jsonl"
    write_operational_alerts(op_alerts_path, op_alerts)

    events = generate_new_match_events(
        current_alerts=alerts,
        previous_state=previous_state,
        execution_id=execution_id,
        detected_at=timestamp,
    )
    events_path = reports_dir / "eventos_notificacion.jsonl"
    write_jsonl(events_path, events)

    lineage_rows = build_lineage_rows(
        alerts=alerts,
        records=records,
        report=report,
        execution_id=execution_id,
        normalization_version=config.normalization_version,
    )
    lineage_path = reports_dir / "linaje_alertas.jsonl"
    write_lineage(lineage_path, lineage_rows)

    state_payload = build_state_payload(
        previous_state=previous_state,
        report=report,
        records=records,
        alerts=alerts,
        quality_status=global_status,
        monitoring_metrics=monitoring_metrics,
        timestamp=timestamp,
    )
    write_state_atomic(config.state_path, state_payload)

    return {
        "quality_status": global_status,
        "outputs": {
            "quality_json": str(quality_json),
            "quality_md": str(quality_md),
            "changes_json": str(change_json),
            "monitoring_json": str(monitoring_json),
            "operational_alerts_jsonl": str(op_alerts_path),
            "notification_events_jsonl": str(events_path),
            "lineage_jsonl": str(lineage_path),
            "state_manifest": str(config.state_path),
        },
        "quality_summary": quality_payload["summary"],
        "operational_alerts_triggered": sum(1 for alert in op_alerts if alert.status == "TRIGGERED"),
        "notification_events": len(events),
        "lineage_rows": len(lineage_rows),
    }
