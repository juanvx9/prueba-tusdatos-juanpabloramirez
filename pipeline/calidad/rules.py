from __future__ import annotations

import csv
import datetime as dt
import json
import re
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

from .config import SOURCE_LABELS, SOURCE_POLICIES
from .models import QualityResult

ALLOWED_MATCH_TYPES = {"EXACTO_DOCUMENTO", "EXACTO_NOMBRE", "FUZZY_NOMBRE", "ALIAS"}
HASH_RE = re.compile(r"^[a-fA-F0-9]{64}$")


def _failure_rate(failed: int, evaluated: int) -> float:
    if evaluated <= 0:
        return 1.0 if failed else 0.0
    return round(failed / evaluated, 6)


def _status(failed: int, *, skipped: bool = False) -> str:
    if skipped:
        return "SKIPPED"
    return "FAILED" if failed else "PASSED"


def _result(
    *,
    rule_id: str,
    rule_name: str,
    description: str,
    severity: str,
    status: str,
    source: str,
    records_evaluated: int,
    failed_records: int,
    execution_id: str,
    execution_timestamp: str,
    sample_failures: list[dict[str, Any]],
) -> QualityResult:
    return QualityResult(
        rule_id=rule_id,
        rule_name=rule_name,
        description=description,
        severity=severity,
        status=status,
        source=source,
        records_evaluated=records_evaluated,
        failed_records=failed_records,
        failure_rate=_failure_rate(failed_records, records_evaluated),
        execution_id=execution_id,
        execution_timestamp=execution_timestamp,
        sample_failures=sample_failures,
    )


def _sample(samples: list[dict[str, Any]], item: dict[str, Any], limit: int) -> None:
    if len(samples) < limit:
        samples.append(item)


def _parse_aliases(value: Any) -> tuple[bool, list[str], str]:
    if isinstance(value, list):
        aliases = value
    elif isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return False, [], "aliases es string plano, no lista JSON"
        if not isinstance(parsed, list):
            return False, [], "aliases JSON no es lista"
        aliases = parsed
    else:
        return False, [], f"aliases tiene tipo invalido: {type(value).__name__}"
    if any(not isinstance(alias, str) for alias in aliases):
        return False, [], "aliases contiene elementos no string"
    normalized = [alias.strip().upper() for alias in aliases]
    if any(not alias for alias in normalized):
        return False, [], "aliases contiene strings vacios"
    if len(normalized) != len(set(normalized)):
        return False, [], "aliases contiene duplicados normalizados"
    return True, aliases, ""


def _parse_date(value: Any) -> dt.date | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    if re.fullmatch(r"\d{4}", text):
        return dt.date(int(text), 1, 1)
    try:
        return dt.date.fromisoformat(text[:10])
    except ValueError:
        raise ValueError(f"Fecha invalida: {text}") from None


def read_csv_dicts(path: Path) -> list[dict[str, str]]:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def rule_source_required(
    records: list[dict[str, Any]],
    *,
    execution_id: str,
    timestamp: str,
    sample_limit: int,
) -> QualityResult:
    samples: list[dict[str, Any]] = []
    failed = 0
    for record in records:
        fuente = str(record.get("fuente") or "").strip()
        if not fuente:
            failed += 1
            _sample(samples, {"id_registro": record.get("id_registro"), "message": "fuente vacia"}, sample_limit)
    return _result(
        rule_id="DQ_SOURCE_REQUIRED",
        rule_name="Fuente obligatoria",
        description="Todo registro canonico debe tener una fuente no vacia.",
        severity="CRITICAL",
        status=_status(failed),
        source="ALL",
        records_evaluated=len(records),
        failed_records=failed,
        execution_id=execution_id,
        execution_timestamp=timestamp,
        sample_failures=samples,
    )


def rule_active_source_empty(
    records_by_source: dict[str, int],
    selected_sources: list[str],
    errors: list[str],
    *,
    execution_id: str,
    timestamp: str,
    sample_limit: int,
) -> list[QualityResult]:
    results: list[QualityResult] = []
    error_text = "\n".join(errors)
    for source in selected_sources:
        policy = SOURCE_POLICIES.get(source)
        if policy and not policy.enabled:
            results.append(
                _result(
                    rule_id="DQ_ACTIVE_SOURCE_EMPTY",
                    rule_name="Fuente activa con cero registros",
                    description="Una fuente activa no debe producir cero registros.",
                    severity="CRITICAL",
                    status="SKIPPED",
                    source=source,
                    records_evaluated=0,
                    failed_records=0,
                    execution_id=execution_id,
                    execution_timestamp=timestamp,
                    sample_failures=[{"message": f"{source} esta deshabilitada por configuracion"}],
                )
            )
            continue
        count = records_by_source.get(source, 0)
        samples: list[dict[str, Any]] = []
        failed = 1 if count == 0 else 0
        if failed:
            reason = "resultado de cero registros inesperado"
            source_errors = [line for line in error_text.splitlines() if source in line]
            if source_errors:
                reason = "error de descarga, parser o esquema detectado"
            _sample(samples, {"source": source, "message": f"{source} produjo cero registros", "reason": reason}, sample_limit)
        results.append(
            _result(
                rule_id="DQ_ACTIVE_SOURCE_EMPTY",
                rule_name="Fuente activa con cero registros",
                description="Una fuente activa no debe producir cero registros.",
                severity="CRITICAL",
                status=_status(failed),
                source=source,
                records_evaluated=count,
                failed_records=failed,
                execution_id=execution_id,
                execution_timestamp=timestamp,
                sample_failures=samples,
            )
        )
    return results


def rule_aliases_valid_list(
    records: list[dict[str, Any]],
    *,
    execution_id: str,
    timestamp: str,
    sample_limit: int,
) -> QualityResult:
    failed = 0
    samples: list[dict[str, Any]] = []
    for record in records:
        valid, _, message = _parse_aliases(record.get("aliases"))
        if not valid:
            failed += 1
            _sample(samples, {"id_registro": record.get("id_registro"), "message": message}, sample_limit)
    return _result(
        rule_id="DQ_ALIASES_VALID_LIST",
        rule_name="Aliases como lista valida",
        description="aliases debe ser una lista de strings no vacios y sin duplicados normalizados.",
        severity="ERROR",
        status=_status(failed),
        source="ALL",
        records_evaluated=len(records),
        failed_records=failed,
        execution_id=execution_id,
        execution_timestamp=timestamp,
        sample_failures=samples,
    )


def rule_sanction_date_not_future(
    records: list[dict[str, Any]],
    *,
    execution_date: dt.date,
    execution_id: str,
    timestamp: str,
    sample_limit: int,
) -> QualityResult:
    failed = 0
    evaluated = 0
    samples: list[dict[str, Any]] = []
    for record in records:
        value = record.get("fecha_sancion")
        if value in (None, ""):
            continue
        evaluated += 1
        try:
            parsed = _parse_date(value)
        except ValueError as exc:
            failed += 1
            _sample(samples, {"id_registro": record.get("id_registro"), "message": str(exc)}, sample_limit)
            continue
        if parsed and parsed > execution_date:
            failed += 1
            _sample(
                samples,
                {"id_registro": record.get("id_registro"), "fecha_sancion": str(value), "execution_date": str(execution_date)},
                sample_limit,
            )
    return _result(
        rule_id="DQ_SANCTION_DATE_NOT_FUTURE",
        rule_name="Fecha de sancion no futura",
        description="fecha_sancion no debe ser posterior a la fecha de ejecucion.",
        severity="ERROR",
        status=_status(failed),
        source="ALL",
        records_evaluated=evaluated,
        failed_records=failed,
        execution_id=execution_id,
        execution_timestamp=timestamp,
        sample_failures=samples,
    )


def rule_content_hash_consistency(
    records: list[dict[str, Any]],
    *,
    execution_id: str,
    timestamp: str,
    sample_limit: int,
) -> QualityResult:
    failed = 0
    samples: list[dict[str, Any]] = []
    by_key: dict[tuple[str, str], set[str]] = defaultdict(set)
    for record in records:
        source = str(record.get("fuente") or "").strip()
        source_record_id = str(record.get("source_record_id") or "").strip()
        content_hash = str(record.get("hash_contenido") or "").strip()
        if not content_hash or not HASH_RE.fullmatch(content_hash):
            failed += 1
            _sample(samples, {"id_registro": record.get("id_registro"), "message": "hash_contenido ausente o invalido"}, sample_limit)
            continue
        if source and source_record_id:
            by_key[(source, source_record_id)].add(content_hash)
    for (source, source_record_id), hashes in by_key.items():
        if len(hashes) > 1:
            failed += len(hashes)
            _sample(
                samples,
                {"fuente": source, "source_record_id": source_record_id, "hashes": sorted(hashes)[:5], "message": "hash conflictivo"},
                sample_limit,
            )
    return _result(
        rule_id="DQ_CONTENT_HASH_CONSISTENCY",
        rule_name="Consistencia del hash de contenido",
        description="fuente + source_record_id no debe asociarse a hashes diferentes dentro de una carga.",
        severity="ERROR",
        status=_status(failed),
        source="ALL",
        records_evaluated=len(records),
        failed_records=failed,
        execution_id=execution_id,
        execution_timestamp=timestamp,
        sample_failures=samples,
    )


def rule_source_record_id_required(
    records: list[dict[str, Any]],
    *,
    execution_id: str,
    timestamp: str,
    sample_limit: int,
) -> QualityResult:
    failed = 0
    samples: list[dict[str, Any]] = []
    for record in records:
        if not str(record.get("source_record_id") or "").strip():
            failed += 1
            _sample(samples, {"id_registro": record.get("id_registro"), "message": "source_record_id vacio"}, sample_limit)
    return _result(
        rule_id="DQ_SOURCE_RECORD_ID_REQUIRED",
        rule_name="Identificador original obligatorio",
        description="Todo registro canonico debe conservar el identificador original de la fuente.",
        severity="ERROR",
        status=_status(failed),
        source="ALL",
        records_evaluated=len(records),
        failed_records=failed,
        execution_id=execution_id,
        execution_timestamp=timestamp,
        sample_failures=samples,
    )


def rule_match_referential_integrity(
    *,
    alerts_path: Path | None,
    terceros_path: Path,
    sanction_records: list[dict[str, Any]],
    execution_id: str,
    timestamp: str,
    sample_limit: int,
) -> QualityResult:
    if alerts_path is None or not alerts_path.exists():
        return _result(
            rule_id="DQ_MATCH_REFERENTIAL_INTEGRITY",
            rule_name="Integridad referencial de alertas",
            description="Toda alerta debe referenciar tercero, registro y tipo de match validos.",
            severity="CRITICAL",
            status="SKIPPED",
            source="MATCHING",
            records_evaluated=0,
            failed_records=0,
            execution_id=execution_id,
            execution_timestamp=timestamp,
            sample_failures=[{"message": "No existe reporte de alertas para validar"}],
        )
    terceros = read_csv_dicts(terceros_path)
    alerts = read_csv_dicts(alerts_path)
    tercero_ids = {row.get("id_tercero") for row in terceros}
    sanction_ids = {row.get("id_registro") for row in sanction_records}
    sources = {row.get("fuente") for row in sanction_records} | set(SOURCE_LABELS)
    duplicate_counts = Counter((row.get("id_tercero"), row.get("id_registro"), row.get("fuente"), row.get("tipo_match")) for row in alerts)

    failed = 0
    samples: list[dict[str, Any]] = []
    for row in alerts:
        messages: list[str] = []
        if row.get("id_tercero") not in tercero_ids:
            messages.append("id_tercero inexistente")
        if row.get("id_registro") not in sanction_ids:
            messages.append("id_registro inexistente")
        if row.get("fuente") not in sources:
            messages.append("fuente inexistente")
        if row.get("tipo_match") not in ALLOWED_MATCH_TYPES:
            messages.append("tipo_match invalido")
        try:
            score = float(row.get("score_similitud") or "")
        except ValueError:
            score = -1.0
        if not 0.0 <= score <= 1.0:
            messages.append("score_similitud fuera de rango")
        key = (row.get("id_tercero"), row.get("id_registro"), row.get("fuente"), row.get("tipo_match"))
        if duplicate_counts[key] > 1:
            messages.append("alerta duplicada")
        if messages:
            failed += 1
            _sample(samples, {"alert": key, "messages": messages}, sample_limit)
    return _result(
        rule_id="DQ_MATCH_REFERENTIAL_INTEGRITY",
        rule_name="Integridad referencial de alertas",
        description="Toda alerta debe referenciar tercero, registro y tipo de match validos, con score 0-1.",
        severity="CRITICAL",
        status=_status(failed),
        source="MATCHING",
        records_evaluated=len(alerts),
        failed_records=failed,
        execution_id=execution_id,
        execution_timestamp=timestamp,
        sample_failures=samples,
    )


def evaluate_quality_rules(
    *,
    records: list[dict[str, Any]],
    records_by_source: dict[str, int],
    selected_sources: list[str],
    errors: list[str],
    alerts_path: Path | None,
    terceros_path: Path,
    execution_id: str,
    timestamp: str,
    sample_limit: int,
) -> list[QualityResult]:
    execution_date = dt.datetime.fromisoformat(timestamp.replace("Z", "+00:00")).date()
    results: list[QualityResult] = [
        rule_source_required(records, execution_id=execution_id, timestamp=timestamp, sample_limit=sample_limit),
        rule_aliases_valid_list(records, execution_id=execution_id, timestamp=timestamp, sample_limit=sample_limit),
        rule_sanction_date_not_future(
            records,
            execution_date=execution_date,
            execution_id=execution_id,
            timestamp=timestamp,
            sample_limit=sample_limit,
        ),
        rule_content_hash_consistency(records, execution_id=execution_id, timestamp=timestamp, sample_limit=sample_limit),
        rule_source_record_id_required(records, execution_id=execution_id, timestamp=timestamp, sample_limit=sample_limit),
    ]
    results.extend(
        rule_active_source_empty(
            records_by_source,
            selected_sources,
            errors,
            execution_id=execution_id,
            timestamp=timestamp,
            sample_limit=sample_limit,
        )
    )
    results.append(
        rule_match_referential_integrity(
            alerts_path=alerts_path,
            terceros_path=terceros_path,
            sanction_records=records,
            execution_id=execution_id,
            timestamp=timestamp,
            sample_limit=sample_limit,
        )
    )
    return results
