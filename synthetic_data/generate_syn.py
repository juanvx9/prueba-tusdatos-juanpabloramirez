#!/usr/bin/env python
"""
Generador deterministico de terceros sinteticos para pruebas de matching.

Salidas:
- synthetic_data/synthetic.csv
- synthetic_data/matches_documentados.csv
- synthetic_data/variation_base_200.csv
- synthetic_data/generation_summary.json
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import random
import re
import string
import sys
import unicodedata
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

import duckdb
from faker import Faker


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DB_PATH = ROOT / "data" / "processed" / "sanciones.duckdb"
DEFAULT_OUTPUT_DIR = ROOT / "synthetic_data"
DEFAULT_DATA_TERCEROS_PATH = ROOT / "data" / "terceros.csv"

SEED = 20260626
TOTAL_RECORDS = 10_000
CLEAN_RECORDS = 9_200
MATCH_COUNTS = {
    "EXACT_NAME": 200,
    "TYPO_VARIATION": 200,
    "PARTIAL_NAME": 200,
    "ALIAS": 100,
    "DOCUMENT": 100,
}

THIRD_PARTY_FIELDS = [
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

MATCH_DOC_FIELDS = [
    "id_tercero",
    "match_type",
    "id_registro",
    "fuente",
    "tipo_sujeto_lista",
    "nombres_lista",
    "apellidos_lista",
    "alias_usado",
    "numero_documento_lista",
    "valor_generado",
    "nota",
]

COUNTRIES = ["CO", "US", "MX", "PE", "CL", "AR", "BR", "EC", "PA", "ES"]
DOC_TYPES_PERSON = ["CC", "CE", "PASAPORTE"]
LEGAL_SUFFIXES = ["SAS", "SA", "LTDA", "INC", "LLC", "LTD"]
COMPANY_PREFIXES = [
    "COMERCIAL",
    "SERVICIOS",
    "DISTRIBUCIONES",
    "CONSULTORES",
    "INDUSTRIAS",
    "INVERSIONES",
    "TECNOLOGIA",
]
COMPANY_ROOTS = [
    "ANDINA",
    "NOVA",
    "ORION",
    "PACIFICO",
    "MONTANA",
    "ALTAMIRA",
    "BOLIVAR",
    "CENTRAL",
    "HORIZONTE",
    "PRISMA",
]


@dataclass(frozen=True)
class SanctionRecord:
    id_registro: str
    fuente: str
    tipo_sujeto: str
    nombres: str | None
    apellidos: str | None
    aliases: list[str]
    fecha_nacimiento: str | None
    nacionalidad: list[str]
    numero_documento: str | None


def strip_accents(value: str) -> str:
    decomposed = unicodedata.normalize("NFKD", value)
    return "".join(ch for ch in decomposed if not unicodedata.combining(ch))


def clean_scalar(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text or text.lower() in {"none", "null", "nan", "n/a"}:
        return None
    return text


def normalize_name(value: Any) -> str:
    text = clean_scalar(value)
    if text is None:
        return ""
    text = strip_accents(text).upper().replace("&", " AND ")
    text = re.sub(r"[^A-Z0-9]+", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def normalize_doc(value: Any) -> str:
    text = clean_scalar(value)
    if text is None:
        return ""
    return re.sub(r"[^A-Z0-9]", "", strip_accents(text).upper())


def parse_json_list(value: Any) -> list[str]:
    text = clean_scalar(value)
    if not text:
        return []
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        return []
    if not isinstance(data, list):
        return []
    return [normalize_name(item) for item in data if normalize_name(item)]


def full_name(record: SanctionRecord) -> str:
    return normalize_name(" ".join(part for part in [record.nombres, record.apellidos] if part))


def stable_hash(*parts: Any) -> str:
    payload = "|".join("" if part is None else str(part) for part in parts)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def deterministic_sample(records: Iterable[SanctionRecord], n: int, label: str) -> list[SanctionRecord]:
    ordered = sorted(records, key=lambda record: stable_hash(SEED, label, record.id_registro))
    if len(ordered) < n:
        raise ValueError(f"No hay suficientes registros elegibles para {label}: {len(ordered)} < {n}")
    return ordered[:n]


def remove_selected(pool: list[SanctionRecord], selected: Iterable[SanctionRecord]) -> list[SanctionRecord]:
    selected_ids = {record.id_registro for record in selected}
    return [record for record in pool if record.id_registro not in selected_ids]


def canonical_dict_to_sanction(record: dict[str, Any]) -> SanctionRecord:
    return SanctionRecord(
        id_registro=record["id_registro"],
        fuente=record["fuente"],
        tipo_sujeto=record["tipo_sujeto"],
        nombres=normalize_name(record.get("nombres")),
        apellidos=normalize_name(record.get("apellidos")),
        aliases=[normalize_name(alias) for alias in record.get("aliases", []) if normalize_name(alias)],
        fecha_nacimiento=clean_scalar(record.get("fecha_nacimiento")),
        nacionalidad=[normalize_name(country) for country in record.get("nacionalidad", []) if normalize_name(country)],
        numero_documento=normalize_doc(record.get("numero_documento")),
    )


def load_sanctions_from_raw() -> list[SanctionRecord]:
    sys.path.insert(0, str(ROOT))
    from run_pipeline import (  # noqa: PLC0415 - fallback local para evitar bloqueo de DuckDB.
        deduplicate_records,
        parse_eu_xml,
        parse_fcpa_json,
        parse_ofac_xml,
        parse_paco_disc_zip,
        parse_paco_penal_csv,
        parse_un_xml,
        parse_world_bank_json,
        utc_now,
    )

    raw_sources = [
        ("OFAC", ROOT / "data" / "raw" / "ofac" / "sdn.xml", parse_ofac_xml),
        ("UN", ROOT / "data" / "raw" / "un" / "consolidated.xml", parse_un_xml),
        ("EU", ROOT / "data" / "raw" / "eu" / "eu_full_sanctions.xml", parse_eu_xml),
        ("FCPA", ROOT / "data" / "raw" / "fcpa" / "sec_fcpa_search.json", parse_fcpa_json),
        ("PACO_DISC", ROOT / "data" / "raw" / "paco_disc" / "antecedentes_siri_sanciones.zip", parse_paco_disc_zip),
        ("PACO_PENAL", ROOT / "data" / "raw" / "paco_penal" / "sanciones_penales_fgn.csv", parse_paco_penal_csv),
        ("WORLD_BANK", ROOT / "data" / "raw" / "world_bank" / "world_bank_debarred.json", parse_world_bank_json),
    ]
    fecha_ingesta = utc_now()
    canonical_records: list[dict[str, Any]] = []
    missing = [str(path) for _, path, _ in raw_sources if not path.exists()]
    if missing:
        raise FileNotFoundError(f"No existen archivos raw requeridos: {missing}")
    for _, path, parser in raw_sources:
        canonical_records.extend(parser(path, fecha_ingesta))
    deduped, _ = deduplicate_records(canonical_records)
    return [canonical_dict_to_sanction(record) for record in deduped if record.get("activo")]


def load_sanctions(db_path: Path) -> tuple[list[SanctionRecord], str]:
    if not db_path.exists():
        raise FileNotFoundError(f"No existe la base DuckDB: {db_path}")
    try:
        conn = duckdb.connect(str(db_path), read_only=True)
    except duckdb.IOException as exc:
        print(
            "Aviso: DuckDB esta bloqueado. Se usaran los archivos raw locales para generar la base sintetica.",
            file=sys.stderr,
        )
        return load_sanctions_from_raw(), "raw_fallback"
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

    records: list[SanctionRecord] = []
    for row in rows:
        nacionalidad = parse_json_list(row[7])
        records.append(
            SanctionRecord(
                id_registro=row[0],
                fuente=row[1],
                tipo_sujeto=row[2],
                nombres=normalize_name(row[3]),
                apellidos=normalize_name(row[4]),
                aliases=parse_json_list(row[5]),
                fecha_nacimiento=clean_scalar(row[6]),
                nacionalidad=nacionalidad,
                numero_documento=normalize_doc(row[8]),
            )
        )
    return records, "duckdb"


def first_country(record: SanctionRecord, rng: random.Random) -> str:
    return record.nacionalidad[0] if record.nacionalidad else rng.choice(COUNTRIES)


def infer_doc_type(record: SanctionRecord, rng: random.Random) -> str:
    if record.tipo_sujeto == "PERSONA_JURIDICA":
        return "NIT"
    if record.fuente == "PACO_DISC":
        return "CC"
    return rng.choice(DOC_TYPES_PERSON)


def split_natural_name(name: str) -> tuple[str, str]:
    tokens = name.split()
    if len(tokens) <= 1:
        return name, ""
    return " ".join(tokens[:-1]), tokens[-1]


def make_id(prefix: str, index: int) -> str:
    return f"{prefix}_{index:05d}"


def make_match_row(
    *,
    id_tercero: str,
    record: SanctionRecord,
    match_type: str,
    nombres: str,
    apellidos: str | None,
    numero_documento: str | None,
    tipo_documento: str,
    pais: str,
    alias_usado: str | None = None,
    nota: str = "",
) -> tuple[dict[str, Any], dict[str, Any]]:
    tercero = {
        "id_tercero": id_tercero,
        "tipo_sujeto": record.tipo_sujeto,
        "nombres": normalize_name(nombres),
        "apellidos": normalize_name(apellidos),
        "fecha_nacimiento": record.fecha_nacimiento or "",
        "nacionalidad": pais,
        "numero_documento": normalize_doc(numero_documento),
        "tipo_documento": tipo_documento,
        "pais_residencia": pais,
    }
    trace = {
        "id_tercero": id_tercero,
        "match_type": match_type,
        "id_registro": record.id_registro,
        "fuente": record.fuente,
        "tipo_sujeto_lista": record.tipo_sujeto,
        "nombres_lista": record.nombres or "",
        "apellidos_lista": record.apellidos or "",
        "alias_usado": alias_usado or "",
        "numero_documento_lista": record.numero_documento or "",
        "valor_generado": normalize_name(" ".join(part for part in [nombres, apellidos] if part)),
        "nota": nota,
    }
    return tercero, trace


def choose_mutation_target(nombres: str, apellidos: str | None) -> tuple[str, str | None, str]:
    if len(normalize_name(nombres).replace(" ", "")) >= 4:
        return nombres, apellidos, "nombres"
    if apellidos and len(normalize_name(apellidos).replace(" ", "")) >= 4:
        return apellidos, nombres, "apellidos"
    return nombres, apellidos, "nombres"


def replace_one_character(text: str, rng: random.Random) -> str:
    chars = list(text)
    positions = [idx for idx, char in enumerate(chars) if char.isalnum()]
    if not positions:
        return text
    idx = rng.choice(positions)
    alphabet = string.ascii_uppercase if chars[idx].isalpha() else string.digits
    replacement = rng.choice([char for char in alphabet if char != chars[idx].upper()])
    chars[idx] = replacement
    return "".join(chars)


def transpose_adjacent_letters(text: str, rng: random.Random) -> str:
    chars = list(text)
    positions = [
        idx
        for idx in range(len(chars) - 1)
        if chars[idx].isalnum() and chars[idx + 1].isalnum() and chars[idx] != chars[idx + 1]
    ]
    if not positions:
        return replace_one_character(text, rng)
    idx = rng.choice(positions)
    chars[idx], chars[idx + 1] = chars[idx + 1], chars[idx]
    return "".join(chars)


def delete_one_character(text: str, rng: random.Random) -> str:
    chars = list(text)
    positions = [idx for idx, char in enumerate(chars) if char.isalnum()]
    if len(positions) <= 3:
        return replace_one_character(text, rng)
    idx = rng.choice(positions)
    del chars[idx]
    return "".join(chars)


def add_typographic_noise(text: str, rng: random.Random) -> tuple[str, str]:
    normalized = normalize_name(text)
    operators = [
        ("replace_one_character", replace_one_character),
        ("transpose_adjacent_letters", transpose_adjacent_letters),
        ("delete_one_character", delete_one_character),
    ]
    operator_name, operator = rng.choice(operators)
    mutated = normalize_name(operator(normalized, rng))
    if mutated == normalized:
        mutated = normalize_name(replace_one_character(normalized, rng))
        operator_name = "replace_one_character"
    return mutated, operator_name


def make_typo_variant(record: SanctionRecord, rng: random.Random) -> tuple[str, str, str]:
    nombres = record.nombres or full_name(record)
    apellidos = record.apellidos or ""
    target, other, target_field = choose_mutation_target(nombres, apellidos)
    mutated, operator_name = add_typographic_noise(target, rng)
    if target_field == "nombres":
        return mutated, apellidos, operator_name
    return other or nombres, mutated, operator_name


def make_partial_name(record: SanctionRecord) -> tuple[str, str]:
    first_name = (record.nombres or "").split()[0]
    first_last = (record.apellidos or "").split()[0]
    return first_name, first_last


def fake_clean_person(fake: Faker, rng: random.Random, index: int, sanction_names: set[str], sanction_docs: set[str]) -> dict[str, Any]:
    for _ in range(100):
        first_name = normalize_name(fake.first_name())
        last_name = normalize_name(fake.last_name())
        doc = f"SYN{rng.randrange(10_000_000_000, 99_999_999_999)}"
        if normalize_name(f"{first_name} {last_name}") not in sanction_names and doc not in sanction_docs:
            return {
                "id_tercero": make_id("CLEAN", index),
                "tipo_sujeto": "PERSONA_NATURAL",
                "nombres": first_name,
                "apellidos": last_name,
                "fecha_nacimiento": fake.date_of_birth(minimum_age=18, maximum_age=85).isoformat(),
                "nacionalidad": rng.choice(COUNTRIES),
                "numero_documento": doc,
                "tipo_documento": rng.choice(DOC_TYPES_PERSON),
                "pais_residencia": rng.choice(COUNTRIES),
            }
    raise RuntimeError("No se pudo generar persona limpia unica")


def fake_clean_company(rng: random.Random, index: int, sanction_names: set[str], sanction_docs: set[str]) -> dict[str, Any]:
    for _ in range(100):
        name = normalize_name(
            f"{rng.choice(COMPANY_PREFIXES)} {rng.choice(COMPANY_ROOTS)} {index:05d} {rng.choice(LEGAL_SUFFIXES)}"
        )
        doc = f"NIT{800_000_000 + index}"
        if name not in sanction_names and doc not in sanction_docs:
            return {
                "id_tercero": make_id("CLEAN", index),
                "tipo_sujeto": "PERSONA_JURIDICA",
                "nombres": name,
                "apellidos": "",
                "fecha_nacimiento": "",
                "nacionalidad": rng.choice(COUNTRIES),
                "numero_documento": doc,
                "tipo_documento": "NIT",
                "pais_residencia": rng.choice(COUNTRIES),
            }
    raise RuntimeError("No se pudo generar empresa limpia unica")


def generate_clean_records(records: list[SanctionRecord], count: int, rng: random.Random, fake: Faker) -> list[dict[str, Any]]:
    sanction_names = {full_name(record) for record in records if full_name(record)}
    sanction_names.update(alias for record in records for alias in record.aliases)
    sanction_docs = {record.numero_documento for record in records if record.numero_documento}

    clean_rows: list[dict[str, Any]] = []
    for index in range(1, count + 1):
        if rng.random() < 0.65:
            row = fake_clean_person(fake, rng, index, sanction_names, sanction_docs)
        else:
            row = fake_clean_company(rng, index, sanction_names, sanction_docs)
        clean_rows.append(row)
    return clean_rows


def generate_match_records(records: list[SanctionRecord], rng: random.Random) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[SanctionRecord]]:
    named = [record for record in records if full_name(record)]
    natural_partial = [
        record
        for record in named
        if record.tipo_sujeto == "PERSONA_NATURAL" and record.nombres and record.apellidos
    ]
    alias_records = [record for record in records if record.aliases]
    document_records = [record for record in records if record.numero_documento]

    selected_exact = deterministic_sample(named, MATCH_COUNTS["EXACT_NAME"], "EXACT_NAME")
    remaining_named = remove_selected(named, selected_exact)
    selected_typo = deterministic_sample(remaining_named, MATCH_COUNTS["TYPO_VARIATION"], "TYPO_VARIATION")
    remaining_partial = remove_selected(natural_partial, selected_exact + selected_typo)
    selected_partial = deterministic_sample(remaining_partial, MATCH_COUNTS["PARTIAL_NAME"], "PARTIAL_NAME")
    used_before_alias = selected_exact + selected_typo + selected_partial
    remaining_alias = remove_selected(alias_records, used_before_alias)
    selected_alias = deterministic_sample(remaining_alias, MATCH_COUNTS["ALIAS"], "ALIAS")
    remaining_document = remove_selected(document_records, used_before_alias + selected_alias)
    selected_document = deterministic_sample(remaining_document, MATCH_COUNTS["DOCUMENT"], "DOCUMENT")

    terceros: list[dict[str, Any]] = []
    traces: list[dict[str, Any]] = []
    index = 1

    for record in selected_exact:
        pais = first_country(record, rng)
        row, trace = make_match_row(
            id_tercero=make_id("MATCH", index),
            record=record,
            match_type="EXACT_NAME",
            nombres=record.nombres or full_name(record),
            apellidos=record.apellidos or "",
            numero_documento="",
            tipo_documento=infer_doc_type(record, rng),
            pais=pais,
            nota="Nombre igual al registro canonico de sanciones.",
        )
        terceros.append(row)
        traces.append(trace)
        index += 1

    for record in selected_typo:
        pais = first_country(record, rng)
        local_rng = random.Random(int(stable_hash(SEED, "TYPO", record.id_registro)[:16], 16))
        noisy_nombres, noisy_apellidos, operator_name = make_typo_variant(record, local_rng)
        row, trace = make_match_row(
            id_tercero=make_id("MATCH", index),
            record=record,
            match_type="TYPO_VARIATION",
            nombres=noisy_nombres,
            apellidos=noisy_apellidos,
            numero_documento="",
            tipo_documento=infer_doc_type(record, rng),
            pais=pais,
            nota=f"Variacion aplicada: {operator_name}.",
        )
        terceros.append(row)
        traces.append(trace)
        index += 1

    for record in selected_partial:
        pais = first_country(record, rng)
        partial_nombres, partial_apellidos = make_partial_name(record)
        row, trace = make_match_row(
            id_tercero=make_id("MATCH", index),
            record=record,
            match_type="PARTIAL_NAME",
            nombres=partial_nombres,
            apellidos=partial_apellidos,
            numero_documento="",
            tipo_documento=infer_doc_type(record, rng),
            pais=pais,
            nota="Solo primer nombre y primer apellido.",
        )
        terceros.append(row)
        traces.append(trace)
        index += 1

    for record in selected_alias:
        pais = first_country(record, rng)
        alias = sorted(record.aliases, key=lambda value: stable_hash(SEED, "ALIAS_VALUE", record.id_registro, value))[0]
        if record.tipo_sujeto == "PERSONA_NATURAL":
            nombres, apellidos = split_natural_name(alias)
        else:
            nombres, apellidos = alias, ""
        row, trace = make_match_row(
            id_tercero=make_id("MATCH", index),
            record=record,
            match_type="ALIAS",
            nombres=nombres,
            apellidos=apellidos,
            numero_documento="",
            tipo_documento=infer_doc_type(record, rng),
            pais=pais,
            alias_usado=alias,
            nota="Nombre generado desde alias conocido.",
        )
        terceros.append(row)
        traces.append(trace)
        index += 1

    fake = Faker("es_CO")
    fake.seed_instance(SEED + 99)
    for record in selected_document:
        pais = first_country(record, rng)
        if record.tipo_sujeto == "PERSONA_NATURAL":
            nombres = normalize_name(fake.first_name())
            apellidos = normalize_name(fake.last_name())
        else:
            nombres = normalize_name(f"{rng.choice(COMPANY_PREFIXES)} DOCUMENTAL {index:05d} {rng.choice(LEGAL_SUFFIXES)}")
            apellidos = ""
        row, trace = make_match_row(
            id_tercero=make_id("MATCH", index),
            record=record,
            match_type="DOCUMENT",
            nombres=nombres,
            apellidos=apellidos,
            numero_documento=record.numero_documento,
            tipo_documento=infer_doc_type(record, rng),
            pais=pais,
            nota="Documento igual al registro de sanciones; nombre sintetico no necesariamente coincide.",
        )
        terceros.append(row)
        traces.append(trace)
        index += 1

    return terceros, traces, selected_typo


def write_csv(path: Path, rows: list[dict[str, Any]], fields: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def validate_outputs(terceros: list[dict[str, Any]], traces: list[dict[str, Any]]) -> None:
    if len(terceros) != TOTAL_RECORDS:
        raise AssertionError(f"Se esperaban {TOTAL_RECORDS} terceros y se generaron {len(terceros)}")
    ids = [row["id_tercero"] for row in terceros]
    if len(ids) != len(set(ids)):
        raise AssertionError("id_tercero no es unico")
    trace_counts: dict[str, int] = {}
    for trace in traces:
        trace_counts[trace["match_type"]] = trace_counts.get(trace["match_type"], 0) + 1
    if trace_counts != MATCH_COUNTS:
        raise AssertionError(f"Distribucion de matches invalida: {trace_counts}")


def generate_dataset(db_path: Path, output_dir: Path) -> dict[str, Any]:
    rng = random.Random(SEED)
    Faker.seed(SEED)
    fake = Faker("es_CO")
    records, sanctions_source = load_sanctions(db_path)
    clean_rows = generate_clean_records(records, CLEAN_RECORDS, rng, fake)
    match_rows, traces, typo_base = generate_match_records(records, rng)
    terceros = clean_rows + match_rows
    rng.shuffle(terceros)

    validate_outputs(terceros, traces)

    terceros_path = output_dir / "synthetic.csv"
    data_terceros_path = DEFAULT_DATA_TERCEROS_PATH
    traces_path = output_dir / "matches_documentados.csv"
    typo_base_path = output_dir / "variation_base_200.csv"
    summary_path = output_dir / "generation_summary.json"

    write_csv(terceros_path, terceros, THIRD_PARTY_FIELDS)
    write_csv(data_terceros_path, terceros, THIRD_PARTY_FIELDS)
    write_csv(traces_path, traces, MATCH_DOC_FIELDS)
    write_csv(
        typo_base_path,
        [
            {
                "id_registro": record.id_registro,
                "fuente": record.fuente,
                "tipo_sujeto": record.tipo_sujeto,
                "nombres": record.nombres or "",
                "apellidos": record.apellidos or "",
                "numero_documento": record.numero_documento or "",
            }
            for record in typo_base
        ],
        ["id_registro", "fuente", "tipo_sujeto", "nombres", "apellidos", "numero_documento"],
    )

    summary = {
        "seed": SEED,
        "db_path": str(db_path),
        "sanctions_source": sanctions_source,
        "total_records": len(terceros),
        "clean_records": CLEAN_RECORDS,
        "match_counts": MATCH_COUNTS,
        "outputs": {
            "terceros": str(terceros_path),
            "data_terceros": str(data_terceros_path),
            "matches_documentados": str(traces_path),
            "variation_base_200": str(typo_base_path),
        },
    }
    summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    return summary


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Genera terceros sinteticos y casos deliberados de matching")
    parser.add_argument("--db-path", default=str(DEFAULT_DB_PATH), help="Ruta a sanciones.duckdb")
    parser.add_argument("--output-dir", default=str(DEFAULT_OUTPUT_DIR), help="Directorio de salida")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        summary = generate_dataset(Path(args.db_path), Path(args.output_dir))
    except Exception as exc:  # noqa: BLE001
        print(f"Error generando dataset sintetico: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
