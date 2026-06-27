from __future__ import annotations

import csv
import datetime as dt
import json
import math
import sys
import time
from collections import Counter, defaultdict
from dataclasses import asdict
from pathlib import Path
from typing import Any, Iterable

import duckdb
from rapidfuzz import fuzz
from rapidfuzz.distance import JaroWinkler

from .config import MatchingConfig
from .evaluator import evaluate_alerts, read_ground_truth
from .models import MatchAlert, SanctionRecord, ThirdParty
from .normalization import clean_scalar, is_valid_document, normalize_doc, normalize_name, split_json_list_text


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DB_PATH = PROJECT_ROOT / "data" / "processed" / "sanciones.duckdb"
DEFAULT_TERCEROS_PATH = PROJECT_ROOT / "data" / "terceros.csv"
DEFAULT_GROUND_TRUTH_PATH = PROJECT_ROOT / "synthetic_data" / "matches_documentados.csv"
DEFAULT_REPORTS_DIR = PROJECT_ROOT / "data" / "reports"

ALERT_FIELDS = [
    "id_tercero",
    "id_registro",
    "fuente",
    "tipo_match",
    "score_similitud",
    "nombre_tercero",
    "nombre_lista",
    "requiere_revision",
    "documento_tercero",
    "documento_lista",
    "alias_coincidente",
    "score_jaro_winkler",
    "score_token_sort",
    "regla_blocking",
    "fecha_ejecucion",
    "version_motor",
]

MATCH_PRIORITY = {
    "EXACTO_DOCUMENTO": 1,
    "EXACTO_NOMBRE": 2,
    "ALIAS": 3,
    "FUZZY_NOMBRE": 4,
}

SCORE_BUCKETS = [
    ("0.00-0.79", 0.0, 0.80),
    ("0.80-0.84", 0.80, 0.85),
    ("0.85-0.89", 0.85, 0.90),
    ("0.90-0.94", 0.90, 0.95),
    ("0.95-0.99", 0.95, 1.0),
    ("1.00", 1.0, 1.000001),
]


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()


def elapsed(start: float) -> float:
    return round(time.perf_counter() - start, 3)


def full_name_parts(nombres: Any, apellidos: Any) -> str:
    return " ".join(part for part in [clean_scalar(nombres), clean_scalar(apellidos)] if part)


def parse_json_array_or_delimited(value: Any) -> list[str]:
    text = clean_scalar(value)
    if not text:
        return []
    try:
        data = json.loads(text)
        if isinstance(data, list):
            return [str(item) for item in data if clean_scalar(item)]
    except json.JSONDecodeError:
        pass
    return split_json_list_text(text)


def load_third_parties(path: Path, config: MatchingConfig) -> list[ThirdParty]:
    required = {
        "id_tercero",
        "tipo_sujeto",
        "nombres",
        "apellidos",
        "fecha_nacimiento",
        "nacionalidad",
        "numero_documento",
        "tipo_documento",
        "pais_residencia",
    }
    if not path.exists():
        raise FileNotFoundError(f"No existe CSV de terceros: {path}")
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        missing = required - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"Faltan columnas obligatorias en terceros: {sorted(missing)}")
        rows = list(reader)

    terceros: list[ThirdParty] = []
    for row in rows:
        nombre_original = full_name_parts(row.get("nombres"), row.get("apellidos"))
        terceros.append(
            ThirdParty(
                id_tercero=clean_scalar(row.get("id_tercero")) or "",
                tipo_sujeto=clean_scalar(row.get("tipo_sujeto")) or "",
                nombres=clean_scalar(row.get("nombres")) or "",
                apellidos=clean_scalar(row.get("apellidos")) or "",
                fecha_nacimiento=clean_scalar(row.get("fecha_nacimiento")) or "",
                nacionalidad=clean_scalar(row.get("nacionalidad")) or "",
                numero_documento=clean_scalar(row.get("numero_documento")) or "",
                tipo_documento=clean_scalar(row.get("tipo_documento")) or "",
                pais_residencia=clean_scalar(row.get("pais_residencia")) or "",
                nombre_original=nombre_original,
                nombre_normalizado=normalize_name(nombre_original, remove_legal_suffixes=config.remove_legal_suffixes),
                documento_normalizado=normalize_doc(row.get("numero_documento")),
            )
        )
    return terceros


def _row_to_sanction(row: tuple[Any, ...], config: MatchingConfig) -> SanctionRecord:
    aliases = tuple(
        dict.fromkeys(
            normalize_name(alias, remove_legal_suffixes=config.remove_legal_suffixes)
            for alias in parse_json_array_or_delimited(row[5])
            if normalize_name(alias, remove_legal_suffixes=config.remove_legal_suffixes)
        )
    )
    nombre_original = full_name_parts(row[3], row[4])
    nacionalidad = tuple(country for country in parse_json_array_or_delimited(row[7]) if country)
    return SanctionRecord(
        id_registro=row[0],
        fuente=row[1],
        tipo_sujeto=row[2] or "",
        nombres=row[3] or "",
        apellidos=row[4] or "",
        aliases=aliases,
        fecha_nacimiento=row[6] or "",
        nacionalidad=nacionalidad,
        numero_documento=row[8] or "",
        nombre_original=nombre_original,
        nombre_normalizado=normalize_name(nombre_original, remove_legal_suffixes=config.remove_legal_suffixes),
        documento_normalizado=normalize_doc(row[8]),
    )


def _load_sanctions_from_raw(config: MatchingConfig) -> list[SanctionRecord]:
    sys.path.insert(0, str(PROJECT_ROOT))
    from run_pipeline import (  # noqa: PLC0415 - fallback local cuando DuckDB esta bloqueado.
        deduplicate_records,
        parse_eu_xml,
        parse_fcpa_json,
        parse_ofac_xml,
        parse_paco_disc_zip,
        parse_paco_penal_csv,
        parse_un_xml,
        parse_world_bank_json,
    )

    raw_sources = [
        (PROJECT_ROOT / "data" / "raw" / "ofac" / "sdn.xml", parse_ofac_xml),
        (PROJECT_ROOT / "data" / "raw" / "un" / "consolidated.xml", parse_un_xml),
        (PROJECT_ROOT / "data" / "raw" / "eu" / "eu_full_sanctions.xml", parse_eu_xml),
        (PROJECT_ROOT / "data" / "raw" / "fcpa" / "sec_fcpa_search.json", parse_fcpa_json),
        (PROJECT_ROOT / "data" / "raw" / "paco_disc" / "antecedentes_siri_sanciones.zip", parse_paco_disc_zip),
        (PROJECT_ROOT / "data" / "raw" / "paco_penal" / "sanciones_penales_fgn.csv", parse_paco_penal_csv),
        (PROJECT_ROOT / "data" / "raw" / "world_bank" / "world_bank_debarred.json", parse_world_bank_json),
    ]
    missing = [str(path) for path, _ in raw_sources if not path.exists()]
    if missing:
        raise FileNotFoundError(f"No existen archivos raw para fallback de matching: {missing}")
    fecha_ingesta = utc_now()
    canonical: list[dict[str, Any]] = []
    for path, parser in raw_sources:
        canonical.extend(parser(path, fecha_ingesta))
    canonical, _ = deduplicate_records(canonical)
    rows = [
        (
            record["id_registro"],
            record["fuente"],
            record["tipo_sujeto"],
            record.get("nombres"),
            record.get("apellidos"),
            json.dumps(record.get("aliases") or [], ensure_ascii=False),
            record.get("fecha_nacimiento"),
            json.dumps(record.get("nacionalidad") or [], ensure_ascii=False),
            record.get("numero_documento"),
        )
        for record in canonical
        if record.get("activo")
    ]
    return [_row_to_sanction(row, config) for row in rows]


def load_sanctions(db_path: Path, config: MatchingConfig) -> tuple[list[SanctionRecord], str]:
    if not db_path.exists():
        raise FileNotFoundError(f"No existe base DuckDB: {db_path}")
    try:
        conn = duckdb.connect(str(db_path), read_only=True)
    except duckdb.IOException:
        if not config.allow_raw_fallback:
            raise
        print("Aviso: DuckDB esta bloqueado. Matching usara archivos raw locales.", file=sys.stderr)
        return _load_sanctions_from_raw(config), "raw_fallback"
    try:
        rows = conn.execute(
            """
            SELECT id_registro, fuente, tipo_sujeto, nombres, apellidos, aliases,
                   fecha_nacimiento, nacionalidad, numero_documento
            FROM sanctions_current
            WHERE activo = 1
            """
        ).fetchall()
    finally:
        conn.close()
    return [_row_to_sanction(row, config) for row in rows], "duckdb"


def block_tokens(name: str, config: MatchingConfig) -> list[str]:
    tokens = [
        token
        for token in normalize_name(name, remove_legal_suffixes=config.remove_legal_suffixes).split()
        if len(token) >= config.min_block_token_length
    ]
    return tokens


def blocking_keys_for_record(record: SanctionRecord, config: MatchingConfig, token_df: Counter[str] | None = None) -> set[str]:
    return blocking_keys(record.nombre_normalizado, record.tipo_sujeto, config, token_df)


def blocking_keys(name: str, tipo_sujeto: str, config: MatchingConfig, token_df: Counter[str] | None = None) -> set[str]:
    tokens = block_tokens(name, config)
    if not tokens:
        return set()
    useful_tokens = [
        token
        for token in tokens
        if token_df is None or token_df.get(f"{tipo_sujeto}|{token}", 0) <= config.max_block_token_frequency
    ]
    keys = {f"type:{tipo_sujeto}|tok:{token}" for token in useful_tokens}
    if useful_tokens:
        keys.add(f"type:{tipo_sujeto}|first:{useful_tokens[0]}")
    if len(tokens) >= 2:
        keys.add(f"type:{tipo_sujeto}|edge:{tokens[0]}:{tokens[-1]}")
    return keys


def normalized_country_values(*values: Any) -> set[str]:
    countries: set[str] = set()
    for value in values:
        if isinstance(value, (list, tuple, set)):
            raw_values = value
        else:
            raw_values = parse_json_array_or_delimited(value)
        for raw_value in raw_values:
            normalized = normalize_name(raw_value)
            if normalized:
                countries.add(normalized)
    return countries


def countries_are_compatible(tercero: ThirdParty, record: SanctionRecord) -> bool:
    tercero_countries = normalized_country_values(tercero.nacionalidad, tercero.pais_residencia)
    record_countries = normalized_country_values(record.nacionalidad)
    return bool(tercero_countries and record_countries and tercero_countries.intersection(record_countries))


def build_indexes(sanctions: list[SanctionRecord], config: MatchingConfig) -> dict[str, Any]:
    by_document: dict[str, list[SanctionRecord]] = defaultdict(list)
    by_name: dict[str, list[SanctionRecord]] = defaultdict(list)
    by_alias: dict[str, list[tuple[SanctionRecord, str]]] = defaultdict(list)
    blocking_index: dict[str, set[str]] = defaultdict(set)
    by_id = {record.id_registro: record for record in sanctions}
    token_df: Counter[str] = Counter()
    for record in sanctions:
        for token in set(block_tokens(record.nombre_normalizado, config)):
            token_df[f"{record.tipo_sujeto}|{token}"] += 1
    record_keys: dict[str, set[str]] = {}

    for record in sanctions:
        if is_valid_document(record.documento_normalizado):
            by_document[record.documento_normalizado].append(record)
        if record.nombre_normalizado:
            by_name[record.nombre_normalizado].append(record)
            keys = blocking_keys_for_record(record, config, token_df)
            record_keys[record.id_registro] = keys
            for key in keys:
                blocking_index[key].add(record.id_registro)
        for alias in record.aliases:
            by_alias[alias].append((record, alias))
    excluded_documents = {
        document: len(records)
        for document, records in by_document.items()
        if len(records) > config.max_document_frequency
    }
    by_document = defaultdict(
        list,
        {
            document: records
            for document, records in by_document.items()
            if len(records) <= config.max_document_frequency
        },
    )
    return {
        "by_document": by_document,
        "by_name": by_name,
        "by_alias": by_alias,
        "blocking_index": blocking_index,
        "by_id": by_id,
        "token_df": token_df,
        "record_keys": record_keys,
        "excluded_document_values": excluded_documents,
    }


def make_alert(
    tercero: ThirdParty,
    record: SanctionRecord,
    tipo_match: str,
    score: float,
    config: MatchingConfig,
    fecha_ejecucion: str,
    *,
    alias: str = "",
    score_jaro: float | None = None,
    score_token: float | None = None,
    regla_blocking: str = "",
) -> MatchAlert:
    requiere_revision = tipo_match == "FUZZY_NOMBRE" and config.review_threshold <= score < config.auto_match_threshold
    return MatchAlert(
        id_tercero=tercero.id_tercero,
        id_registro=record.id_registro,
        fuente=record.fuente,
        tipo_match=tipo_match,
        score_similitud=round(score, 6),
        nombre_tercero=tercero.nombre_original,
        nombre_lista=record.nombre_original,
        requiere_revision=requiere_revision,
        documento_tercero=tercero.documento_normalizado,
        documento_lista=record.documento_normalizado,
        alias_coincidente=alias,
        score_jaro_winkler=round(score_jaro, 6) if score_jaro is not None else None,
        score_token_sort=round(score_token, 6) if score_token is not None else None,
        regla_blocking=regla_blocking,
        fecha_ejecucion=fecha_ejecucion,
        version_motor=config.engine_version,
    )


def match_documents(terceros: list[ThirdParty], indexes: dict[str, Any], config: MatchingConfig, fecha: str) -> list[MatchAlert]:
    alerts: list[MatchAlert] = []
    by_document = indexes["by_document"]
    for tercero in terceros:
        if not is_valid_document(tercero.documento_normalizado):
            continue
        for record in by_document.get(tercero.documento_normalizado, []):
            alerts.append(make_alert(tercero, record, "EXACTO_DOCUMENTO", 1.0, config, fecha))
    return alerts


def match_exact_names(terceros: list[ThirdParty], indexes: dict[str, Any], config: MatchingConfig, fecha: str) -> list[MatchAlert]:
    alerts: list[MatchAlert] = []
    by_name = indexes["by_name"]
    for tercero in terceros:
        if not tercero.nombre_normalizado:
            continue
        for record in by_name.get(tercero.nombre_normalizado, []):
            alerts.append(make_alert(tercero, record, "EXACTO_NOMBRE", 1.0, config, fecha))
    return alerts


def match_aliases(terceros: list[ThirdParty], indexes: dict[str, Any], config: MatchingConfig, fecha: str) -> list[MatchAlert]:
    alerts: list[MatchAlert] = []
    by_alias = indexes["by_alias"]
    for tercero in terceros:
        if not tercero.nombre_normalizado:
            continue
        for record, alias in by_alias.get(tercero.nombre_normalizado, []):
            alerts.append(make_alert(tercero, record, "ALIAS", 1.0, config, fecha, alias=alias))
    return alerts


def rank_candidates(
    tercero: ThirdParty,
    tercero_keys: set[str],
    candidate_ids: set[str],
    by_id: dict[str, SanctionRecord],
    record_keys: dict[str, set[str]],
    config: MatchingConfig,
) -> list[tuple[SanctionRecord, str]]:
    ranked: list[tuple[int, int, str, SanctionRecord, str]] = []
    for record_id in candidate_ids:
        record = by_id[record_id]
        keys = record_keys.get(record_id, set())
        shared = len(tercero_keys.intersection(keys))
        length_diff = abs(len(tercero.nombre_normalizado) - len(record.nombre_normalizado))
        rule = ",".join(sorted(tercero_keys.intersection(keys))[:3])
        ranked.append((-shared, length_diff, record.id_registro, record, rule))
    ranked.sort(key=lambda item: (item[0], item[1], item[2]))
    return [(record, rule) for _, _, _, record, rule in ranked[: config.max_candidates]]


def combined_fuzzy_score(a: str, b: str, config: MatchingConfig) -> tuple[float, float, float]:
    if not a or not b:
        return 0.0, 0.0, 0.0
    token_score = fuzz.token_sort_ratio(a, b) / 100.0
    jaro_score = JaroWinkler.similarity(a, b)
    score = config.token_sort_weight * token_score + config.jaro_weight * jaro_score
    a_tokens = set(a.split())
    b_tokens = set(b.split())
    if len(a_tokens) >= 2 and a_tokens.issubset(b_tokens):
        score = max(score, config.partial_token_subset_score)
    if len(b_tokens) >= 2 and b_tokens.issubset(a_tokens):
        score = max(score, config.partial_token_subset_score)
    return min(1.0, max(0.0, score)), jaro_score, token_score


def has_partial_country_evidence(tercero: ThirdParty, record: SanctionRecord) -> bool:
    if not has_compatible_person_subjects(tercero, record):
        return False
    tercero_tokens = tercero.nombre_normalizado.split()
    record_tokens = record.nombre_normalizado.split()
    if len(tercero_tokens) != 2 or len(record_tokens) < 3:
        return False
    same_first_token = tercero_tokens[0] == record_tokens[0]
    partial_last_name_present = tercero_tokens[1] in record_tokens[1:]
    return same_first_token and partial_last_name_present and countries_are_compatible(tercero, record)


def has_compatible_person_subjects(tercero: ThirdParty, record: SanctionRecord) -> bool:
    return tercero.tipo_sujeto == "PERSONA_NATURAL" and record.tipo_sujeto == "PERSONA_NATURAL"


def fuzzy_threshold_for(tercero: ThirdParty, record: SanctionRecord, config: MatchingConfig) -> float:
    threshold = config.fuzzy_threshold
    source_threshold = config.source_fuzzy_thresholds.get(record.fuente)
    if source_threshold is not None:
        threshold = max(threshold, source_threshold)
    token_count = len(tercero.nombre_normalizado.split())
    if token_count <= 2:
        threshold = max(threshold, config.short_name_fuzzy_threshold)
    return threshold


def bucket_score(score: float) -> str:
    for label, lower, upper in SCORE_BUCKETS:
        if lower <= score < upper:
            return label
    return "out_of_range"


def match_fuzzy_names(
    terceros: list[ThirdParty],
    indexes: dict[str, Any],
    config: MatchingConfig,
    fecha: str,
) -> tuple[list[MatchAlert], dict[str, Any]]:
    alerts: list[MatchAlert] = []
    alerts_by_tercero: dict[str, list[MatchAlert]] = defaultdict(list)
    blocking_index = indexes["blocking_index"]
    by_id = indexes["by_id"]
    token_df = indexes["token_df"]
    record_keys = indexes["record_keys"]
    total_candidates = 0
    total_comparisons = 0
    score_distribution: Counter[str] = Counter()

    for tercero in terceros:
        if not tercero.nombre_normalizado:
            continue
        candidate_ids: set[str] = set()
        tercero_keys = blocking_keys(tercero.nombre_normalizado, tercero.tipo_sujeto, config, token_df)
        for key in tercero_keys:
            candidate_ids.update(blocking_index.get(key, set()))
        ranked = rank_candidates(tercero, tercero_keys, candidate_ids, by_id, record_keys, config)
        total_candidates += len(ranked)
        for record, rule in ranked:
            if not record.nombre_normalizado:
                continue
            total_comparisons += 1
            score, jaro_score, token_score = combined_fuzzy_score(tercero.nombre_normalizado, record.nombre_normalizado, config)
            if config.enable_partial_country_boost and has_partial_country_evidence(tercero, record):
                score = max(score, config.partial_country_boost_score)
                rule = f"{rule},partial_country" if rule else "partial_country"
            score_distribution[bucket_score(score)] += 1
            if score < fuzzy_threshold_for(tercero, record, config):
                continue
            alerts_by_tercero[tercero.id_tercero].append(
                make_alert(
                    tercero,
                    record,
                    "FUZZY_NOMBRE",
                    score,
                    config,
                    fecha,
                    score_jaro=jaro_score,
                    score_token=token_score,
                    regla_blocking=rule,
                )
            )
    for tercero_id, tercero_alerts in alerts_by_tercero.items():
        tercero_alerts.sort(key=lambda item: (-item.score_similitud, item.id_registro))
        alerts.extend(tercero_alerts[: config.max_fuzzy_alerts_per_tercero])
    return alerts, {
        "total_candidates": total_candidates,
        "total_comparisons": total_comparisons,
        "score_distribution_evaluated_candidates": dict(score_distribution),
    }


def consolidate_alerts(alerts: Iterable[MatchAlert]) -> list[MatchAlert]:
    best: dict[tuple[str, str, str], MatchAlert] = {}
    for alert in alerts:
        key = (alert.id_tercero, alert.id_registro, alert.fuente)
        current = best.get(key)
        if current is None:
            best[key] = alert
            continue
        current_rank = MATCH_PRIORITY[current.tipo_match]
        new_rank = MATCH_PRIORITY[alert.tipo_match]
        if (new_rank, -alert.score_similitud, alert.tipo_match) < (current_rank, -current.score_similitud, current.tipo_match):
            best[key] = alert
    return sorted(best.values(), key=lambda item: (item.id_tercero, item.id_registro, MATCH_PRIORITY[item.tipo_match]))


def write_alerts_csv(path: Path, alerts: list[MatchAlert]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=ALERT_FIELDS)
        writer.writeheader()
        for alert in alerts:
            row = asdict(alert)
            writer.writerow(row)


def summarize_alerts(alerts: list[MatchAlert]) -> dict[str, Any]:
    counts = Counter(alert.tipo_match for alert in alerts)
    score_distribution = Counter(bucket_score(alert.score_similitud) for alert in alerts)
    return {
        "total_alertas": len(alerts),
        "alertas_exacto_documento": counts.get("EXACTO_DOCUMENTO", 0),
        "alertas_exacto_nombre": counts.get("EXACTO_NOMBRE", 0),
        "alertas_alias": counts.get("ALIAS", 0),
        "alertas_fuzzy_nombre": counts.get("FUZZY_NOMBRE", 0),
        "alertas_revision_manual": sum(1 for alert in alerts if alert.requiere_revision),
        "score_distribution_alerts": dict(score_distribution),
    }


def write_markdown_report(path: Path, metrics: dict[str, Any], evaluation: dict[str, Any] | None, output_paths: dict[str, str]) -> None:
    lines = [
        "# Reporte de matching",
        "",
        f"- Terceros procesados: {metrics['total_terceros_procesados']}",
        f"- Registros de listas: {metrics['total_registros_lista']}",
        f"- Tiempo total segundos: {metrics['tiempo_total_segundos']}",
        f"- Registros procesados por segundo: {metrics['registros_procesados_por_segundo']}",
        f"- Comparaciones fuzzy: {metrics['total_comparaciones_fuzzy']}",
        f"- Alertas totales: {metrics['total_alertas']}",
        "",
        "## Alertas por tipo",
        f"- EXACTO_DOCUMENTO: {metrics['alertas_exacto_documento']}",
        f"- EXACTO_NOMBRE: {metrics['alertas_exacto_nombre']}",
        f"- ALIAS: {metrics['alertas_alias']}",
        f"- FUZZY_NOMBRE: {metrics['alertas_fuzzy_nombre']}",
        f"- Requieren revision: {metrics['alertas_revision_manual']}",
    ]
    if evaluation:
        lines.extend(
            [
                "",
                "## Evaluacion contra plantados",
                f"- True positives: {evaluation['true_positives']}",
                f"- False positives: {evaluation['false_positives']}",
                f"- False negatives: {evaluation['false_negatives']}",
                f"- Precision: {evaluation['precision']}",
                f"- Recall: {evaluation['recall']}",
                f"- F1: {evaluation['f1_score']}",
            ]
        )
    lines.extend(["", "## Archivos", *[f"- {name}: {value}" for name, value in output_paths.items()]])
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def run_matching(
    *,
    terceros_path: Path = DEFAULT_TERCEROS_PATH,
    db_path: Path = DEFAULT_DB_PATH,
    reports_dir: Path = DEFAULT_REPORTS_DIR,
    ground_truth_path: Path | None = DEFAULT_GROUND_TRUTH_PATH,
    config: MatchingConfig | None = None,
    run_id: str | None = None,
) -> dict[str, Any]:
    config = config or MatchingConfig()
    config.validate()
    run_id = run_id or dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    fecha = utc_now()
    reports_dir.mkdir(parents=True, exist_ok=True)

    total_start = time.perf_counter()
    timings: dict[str, float] = {}

    stage = time.perf_counter()
    terceros = load_third_parties(terceros_path, config)
    sanctions, sanctions_source = load_sanctions(db_path, config)
    timings["tiempo_normalizacion"] = elapsed(stage)

    stage = time.perf_counter()
    indexes = build_indexes(sanctions, config)
    timings["tiempo_indexacion"] = elapsed(stage)

    stage = time.perf_counter()
    document_alerts = match_documents(terceros, indexes, config, fecha)
    timings["tiempo_matching_documentos"] = elapsed(stage)

    stage = time.perf_counter()
    exact_name_alerts = match_exact_names(terceros, indexes, config, fecha)
    timings["tiempo_matching_nombres"] = elapsed(stage)

    stage = time.perf_counter()
    alias_alerts = match_aliases(terceros, indexes, config, fecha)
    timings["tiempo_matching_alias"] = elapsed(stage)

    stage = time.perf_counter()
    fuzzy_alerts, fuzzy_metrics = match_fuzzy_names(terceros, indexes, config, fecha)
    timings["tiempo_matching_fuzzy"] = elapsed(stage)

    stage = time.perf_counter()
    alerts = consolidate_alerts([*document_alerts, *exact_name_alerts, *alias_alerts, *fuzzy_alerts])
    timings["tiempo_consolidacion"] = elapsed(stage)

    alert_summary = summarize_alerts(alerts)
    total_seconds = elapsed(total_start)
    metrics = {
        "run_id": run_id,
        "version_motor": config.engine_version,
        "terceros_path": str(terceros_path),
        "db_path": str(db_path),
        "sanctions_source": sanctions_source,
        "tiempo_total_segundos": total_seconds,
        "total_terceros_procesados": len(terceros),
        "total_registros_lista": len(sanctions),
        "registros_procesados_por_segundo": round(len(terceros) / total_seconds, 3) if total_seconds else math.inf,
        "total_comparaciones_fuzzy": fuzzy_metrics["total_comparisons"],
        "total_candidatos_fuzzy": fuzzy_metrics["total_candidates"],
        "document_values_excluded_by_frequency": len(indexes["excluded_document_values"]),
        "config": asdict(config),
        **alert_summary,
        **timings,
        "score_distribution_evaluated_candidates": fuzzy_metrics["score_distribution_evaluated_candidates"],
    }

    evaluation = None
    if ground_truth_path and ground_truth_path.exists():
        evaluation = evaluate_alerts(alerts, read_ground_truth(ground_truth_path))

    alerts_path = reports_dir / "alertas_matching.csv"
    metrics_path = reports_dir / "metricas_matching.json"
    evaluation_path = reports_dir / "evaluacion_matching.json"
    markdown_path = reports_dir / "reporte_matching.md"
    write_alerts_csv(alerts_path, alerts)
    metrics_path.write_text(json.dumps(metrics, ensure_ascii=False, indent=2), encoding="utf-8")
    if evaluation is not None:
        evaluation_path.write_text(json.dumps(evaluation, ensure_ascii=False, indent=2), encoding="utf-8")
    else:
        evaluation_path.write_text(json.dumps({"ground_truth_records": 0}, ensure_ascii=False, indent=2), encoding="utf-8")
    output_paths = {
        "alertas": str(alerts_path),
        "metricas": str(metrics_path),
        "evaluacion": str(evaluation_path),
        "markdown": str(markdown_path),
    }
    write_markdown_report(markdown_path, metrics, evaluation, output_paths)
    return {
        "alerts": alerts,
        "metrics": metrics,
        "evaluation": evaluation,
        "outputs": output_paths,
    }
