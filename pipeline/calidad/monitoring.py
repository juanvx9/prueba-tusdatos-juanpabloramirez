from __future__ import annotations

import datetime as dt
import json
from collections import Counter
from pathlib import Path
from typing import Any

from .config import MonitoringConfig, SOURCE_POLICIES
from .models import OperationalAlert, QualityResult


def _safe_div(num: float, den: float) -> float:
    return round(num / den, 6) if den else 0.0


def _parse_dt(value: Any) -> dt.datetime | None:
    if not value:
        return None
    text = str(value).replace("Z", "+00:00")
    try:
        parsed = dt.datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed


def _alert(
    alert_id: str,
    name: str,
    description: str,
    metric: str,
    threshold: Any,
    observed_value: Any,
    severity: str,
    status: str,
    execution_id: str,
    timestamp: str,
    config: MonitoringConfig,
) -> OperationalAlert:
    return OperationalAlert(
        alert_id=alert_id,
        name=name,
        description=description,
        metric=metric,
        threshold=threshold,
        observed_value=observed_value,
        severity=severity,
        channel=config.alert_channel,
        status=status,
        execution_id=execution_id,
        timestamp=timestamp,
    )


def load_json_if_exists(path: Path | None) -> dict[str, Any]:
    if path is None or not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def average_score(alerts: list[dict[str, str]]) -> float:
    scores: list[float] = []
    for row in alerts:
        try:
            scores.append(float(row.get("score_similitud") or ""))
        except ValueError:
            continue
    return round(sum(scores) / len(scores), 6) if scores else 0.0


def build_monitoring_metrics(
    *,
    report: dict[str, Any],
    change_summary: dict[str, Any],
    quality_results: list[QualityResult],
    alerts: list[dict[str, str]],
    matching_metrics: dict[str, Any],
    matching_evaluation: dict[str, Any],
    timestamp: str,
) -> dict[str, Any]:
    records_total = int(report.get("records_total") or 0)
    change_counts = change_summary.get("counts", {})
    generated_matches = int(matching_metrics.get("total_alertas") or len(alerts))
    review_count = int(matching_metrics.get("alertas_revision_manual") or 0)
    failed_quality = sum(result.failed_records for result in quality_results if result.status == "FAILED")
    evaluated_quality = sum(result.records_evaluated for result in quality_results)
    return {
        "execution_id": report.get("run_id"),
        "timestamp": timestamp,
        "records_by_source": report.get("records_by_source", {}),
        "source_change_rate": {
            source: _safe_div(
                counts.get("NEW", 0) + counts.get("UPDATED", 0) + counts.get("REMOVED", 0),
                max(1, sum(counts.values())),
            )
            for source, counts in change_summary.get("by_source", {}).items()
        },
        "processing_time_seconds": round(
            sum(sum(stage.values()) if isinstance(stage, dict) else float(stage) for stage in report.get("timings", {}).values()),
            3,
        ),
        "generated_matches": generated_matches,
        "average_match_score": average_score(alerts),
        "records_total": records_total,
        "records_new": change_counts.get("NEW", 0),
        "records_updated": change_counts.get("UPDATED", 0),
        "records_removed": change_counts.get("REMOVED", 0),
        "records_unchanged": change_counts.get("UNCHANGED", 0),
        "alerts_by_type": dict(Counter(row.get("tipo_match") for row in alerts)),
        "alerts_by_source": dict(Counter(row.get("fuente") for row in alerts)),
        "matches_in_review": review_count,
        "quality_failed_rules": sum(1 for result in quality_results if result.status == "FAILED"),
        "quality_failed_records": failed_quality,
        "quality_evaluated_records": evaluated_quality,
        "quality_failure_rate": _safe_div(failed_quality, evaluated_quality),
        "precision": matching_evaluation.get("precision"),
        "recall": matching_evaluation.get("recall"),
        "f1_score": matching_evaluation.get("f1_score"),
        "score_distribution": matching_metrics.get("score_distribution_alerts", {}),
        "registros_por_segundo": matching_metrics.get("registros_procesados_por_segundo"),
        "comparaciones_fuzzy": matching_metrics.get("total_comparaciones_fuzzy"),
        "duracion_por_etapa": report.get("timings", {}),
    }


def evaluate_operational_alerts(
    *,
    metrics: dict[str, Any],
    report: dict[str, Any],
    previous_state: dict[str, Any],
    quality_results: list[QualityResult],
    timestamp: str,
    config: MonitoringConfig,
) -> list[OperationalAlert]:
    execution_id = str(report.get("run_id"))
    alerts: list[OperationalAlert] = []
    now = _parse_dt(timestamp) or dt.datetime.now(dt.timezone.utc)
    previous_sources = previous_state.get("sources", {}) if isinstance(previous_state, dict) else {}
    previous_metrics = previous_state.get("monitoring_metrics", {}) if isinstance(previous_state, dict) else {}

    for source, policy in SOURCE_POLICIES.items():
        last_update = _parse_dt(previous_sources.get(source, {}).get("last_successful_update"))
        if not policy.enabled:
            status = "SKIPPED"
            observed = "source_disabled"
        elif last_update is None:
            status = "SKIPPED"
            observed = "sin historico previo"
        else:
            hours = round((now - last_update).total_seconds() / 3600, 3)
            status = "TRIGGERED" if hours > policy.max_staleness_hours else "OK"
            observed = hours
        alerts.append(
            _alert(
                "OPS_SOURCE_STALE",
                "Fuente desactualizada",
                "Horas desde la ultima actualizacion exitosa superan el maximo configurado.",
                f"{source}.hours_since_last_success",
                policy.max_staleness_hours,
                observed,
                "WARNING",
                status,
                execution_id,
                timestamp,
                config,
            )
        )

        current_count = int(report.get("records_by_source", {}).get(source, 0))
        zero_status = "TRIGGERED" if policy.enabled and current_count == 0 else "OK"
        alerts.append(
            _alert(
                "OPS_SOURCE_ZERO_RECORDS",
                "Fuente activa con cero registros",
                "Una fuente activa produjo cero registros.",
                f"{source}.record_count",
                "> 0",
                current_count,
                "CRITICAL",
                zero_status,
                execution_id,
                timestamp,
                config,
            )
        )

        previous_count = previous_sources.get(source, {}).get("record_count")
        if previous_count in (None, 0):
            drop_status = "SKIPPED"
            observed_drop: Any = "sin historico previo"
        else:
            current_drop = (current_count - int(previous_count)) / int(previous_count)
            drop_status = "TRIGGERED" if current_drop <= -policy.max_volume_drop else "OK"
            observed_drop = round(current_drop, 6)
        alerts.append(
            _alert(
                "OPS_SOURCE_VOLUME_DROP",
                "Caida abrupta de registros",
                "La variacion porcentual de registros por fuente cayo por debajo del umbral.",
                f"{source}.record_count_delta",
                -policy.max_volume_drop,
                observed_drop,
                "ERROR",
                drop_status,
                execution_id,
                timestamp,
                config,
            )
        )

    current_match_rate = _safe_div(float(metrics.get("generated_matches") or 0), float(metrics.get("records_total") or 0))
    previous_match_rate = previous_metrics.get("match_rate")
    if previous_match_rate in (None, 0):
        spike_status = "SKIPPED"
        spike_observed: Any = "sin historico suficiente"
    else:
        spike_status = "TRIGGERED" if current_match_rate > float(previous_match_rate) * config.match_rate_spike_factor else "OK"
        spike_observed = current_match_rate
    alerts.append(
        _alert(
            "OPS_MATCH_RATE_SPIKE",
            "Incremento abrupto de matches",
            "La tasa de matches supera el factor configurado contra la ejecucion anterior.",
            "match_rate",
            f"previous * {config.match_rate_spike_factor}",
            spike_observed,
            "WARNING",
            spike_status,
            execution_id,
            timestamp,
            config,
        )
    )

    processing_time = float(metrics.get("processing_time_seconds") or 0.0)
    alerts.append(
        _alert(
            "OPS_PIPELINE_SLOW",
            "Tiempo de ejecucion excesivo",
            "La duracion total observada supera el umbral configurado.",
            "processing_time_seconds",
            config.max_processing_time_seconds,
            processing_time,
            "WARNING",
            "TRIGGERED" if processing_time > config.max_processing_time_seconds else "OK",
            execution_id,
            timestamp,
            config,
        )
    )

    quality_rate = float(metrics.get("quality_failure_rate") or 0.0)
    alerts.append(
        _alert(
            "OPS_DATA_QUALITY_FAILURE_RATE",
            "Alta tasa de errores de calidad",
            "La tasa de registros fallidos en reglas de calidad supera el umbral.",
            "quality_failure_rate",
            config.quality_failure_rate_threshold,
            quality_rate,
            "ERROR",
            "TRIGGERED" if quality_rate > config.quality_failure_rate_threshold else "OK",
            execution_id,
            timestamp,
            config,
        )
    )

    review_count = int(metrics.get("matches_in_review") or 0)
    alerts.append(
        _alert(
            "OPS_REVIEW_QUEUE_HIGH",
            "Cola alta de revision manual",
            "La cantidad de alertas en zona gris supera el umbral.",
            "matches_in_review",
            config.review_queue_threshold,
            review_count,
            "WARNING",
            "TRIGGERED" if review_count > config.review_queue_threshold else "OK",
            execution_id,
            timestamp,
            config,
        )
    )

    previous_avg = previous_metrics.get("average_match_score")
    current_avg = float(metrics.get("average_match_score") or 0.0)
    if previous_avg is None:
        score_status = "SKIPPED"
        observed_delta: Any = "sin historico previo"
    else:
        observed_delta = round(abs(current_avg - float(previous_avg)), 6)
        score_status = "TRIGGERED" if observed_delta > config.average_score_delta_threshold else "OK"
    alerts.append(
        _alert(
            "OPS_AVERAGE_SCORE_ANOMALY",
            "Cambio abrupto del score promedio",
            "El score promedio de alertas cambio mas que el delta configurado.",
            "average_match_score_delta",
            config.average_score_delta_threshold,
            observed_delta,
            "WARNING",
            score_status,
            execution_id,
            timestamp,
            config,
        )
    )
    return alerts


def write_monitoring_report(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def write_operational_alerts(path: Path, alerts: list[OperationalAlert]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for alert in alerts:
            handle.write(json.dumps(alert.to_dict(), ensure_ascii=False) + "\n")
    for alert in alerts:
        if alert.status == "TRIGGERED":
            print(f"[{alert.severity}] {alert.alert_id}: {alert.name} observed={alert.observed_value}", flush=True)
