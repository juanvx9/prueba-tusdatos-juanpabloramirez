
from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import io
import json
import os
import re
import sys
import time
import unicodedata
import zipfile
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable
import xml.etree.ElementTree as ET

import requests
import duckdb


ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
PROCESSED_DIR = DATA_DIR / "processed"
REPORTS_DIR = DATA_DIR / "reports"
DB_PATH = PROCESSED_DIR / "sanciones.duckdb"
SAMPLE_DB_PATH = PROCESSED_DIR / "sanciones_sample.duckdb"

DEFAULT_TIMEOUT = 90
DEFAULT_HEADERS = {
    "User-Agent": "sanctions-etl-assessment/1.0 (local data engineering exercise)",
    "Accept": "*/*",
}

CANONICAL_FIELDS = [
    "id_registro",
    "fuente",
    "tipo_sujeto",
    "nombres",
    "apellidos",
    "aliases",
    "fecha_nacimiento",
    "nacionalidad",
    "numero_documento",
    "tipo_sancion",
    "fecha_sancion",
    "fecha_vencimiento",
    "activo",
    "fecha_ingesta",
    "hash_contenido",
    "source_record_id",
    "raw_payload",
]

SOURCE_LABELS = [
    "OFAC",
    "UN",
    "EU",
    "FCPA",
    "PACO_DISC",
    "PACO_PENAL",
    "WORLD_BANK",
]

SOURCE_URLS = {
    "OFAC_PAGE": "https://sanctionslist.ofac.treas.gov/Home/SdnList",
    "OFAC_XML": "https://www.treasury.gov/ofac/downloads/sdn.xml",
    "UN": "https://scsanctions.un.org/resources/xml/en/consolidated.xml",
    "EU": "https://webgate.ec.europa.eu/fsd/fsf/public/files/xmlFullSanctionsList_1_1/content",
    "EU_TOKEN": "https://webgate.ec.europa.eu/fsd/fsf/public/files/xmlFullSanctionsList_1_1/content?token=dG9rZW4tMjAxNw",
    "FCPA": "https://efts.sec.gov/LATEST/search-index",
    "PACO_DISC": "https://paco7public7info7prod.blob.core.windows.net/paco-pulic-info/antecedentes_SIRI_sanciones_Cleaned.zip",
    "PACO_PENAL": "https://paco7public7info7prod.blob.core.windows.net/paco-pulic-info/sanciones_penales_FGN.csv",
    "WORLD_BANK": "https://projects.worldbank.org/en/projects-operations/procurement/debarred-firms",
}

PACO_DISC_COLUMNS = [
    "id_siri",
    "clase_proceso",
    "clase_sujeto",
    "tipo_documento_codigo",
    "tipo_documento",
    "numero_documento",
    "apellido_1",
    "apellido_2",
    "nombre_1",
    "nombre_2",
    "cargo",
    "departamento",
    "municipio",
    "sancion",
    "duracion_anios",
    "duracion_meses",
    "duracion_dias",
    "instancia",
    "autoridad",
    "fecha_sancion",
    "providencia",
    "entidad",
    "departamento_entidad",
    "municipio_entidad",
    "anio_sancion",
    "mes_sancion",
    "dia_sancion",
    "duracion_texto",
]

COUNTRY_NAME_TO_ISO2 = {
    "AFGHANISTAN": "AF",
    "ALBANIA": "AL",
    "ALGERIA": "DZ",
    "ARGENTINA": "AR",
    "ARMENIA": "AM",
    "AUSTRALIA": "AU",
    "AUSTRIA": "AT",
    "AZERBAIJAN": "AZ",
    "BAHAMAS": "BS",
    "BELARUS": "BY",
    "BELGIUM": "BE",
    "BELIZE": "BZ",
    "BOLIVIA": "BO",
    "BRAZIL": "BR",
    "BULGARIA": "BG",
    "CAMBODIA": "KH",
    "CANADA": "CA",
    "CHILE": "CL",
    "CHINA": "CN",
    "COLOMBIA": "CO",
    "CONGO": "CG",
    "CUBA": "CU",
    "CYPRUS": "CY",
    "CZECH REPUBLIC": "CZ",
    "DOMINICAN REPUBLIC": "DO",
    "ECUADOR": "EC",
    "EGYPT": "EG",
    "FRANCE": "FR",
    "GERMANY": "DE",
    "GHANA": "GH",
    "GREECE": "GR",
    "GUATEMALA": "GT",
    "GUINEA": "GN",
    "HAITI": "HT",
    "HONDURAS": "HN",
    "HONG KONG": "HK",
    "INDIA": "IN",
    "INDONESIA": "ID",
    "IRAN": "IR",
    "IRAQ": "IQ",
    "IRELAND": "IE",
    "ISRAEL": "IL",
    "ITALY": "IT",
    "JAPAN": "JP",
    "JORDAN": "JO",
    "KAZAKHSTAN": "KZ",
    "KENYA": "KE",
    "KOREA, NORTH": "KP",
    "KOREA, SOUTH": "KR",
    "LEBANON": "LB",
    "LIBERIA": "LR",
    "LIBYA": "LY",
    "LUXEMBOURG": "LU",
    "MALAYSIA": "MY",
    "MALI": "ML",
    "MEXICO": "MX",
    "MOROCCO": "MA",
    "MOZAMBIQUE": "MZ",
    "MYANMAR": "MM",
    "NETHERLANDS": "NL",
    "NICARAGUA": "NI",
    "NIGERIA": "NG",
    "PAKISTAN": "PK",
    "PANAMA": "PA",
    "PARAGUAY": "PY",
    "PERU": "PE",
    "PHILIPPINES": "PH",
    "POLAND": "PL",
    "PORTUGAL": "PT",
    "ROMANIA": "RO",
    "RUSSIA": "RU",
    "RUSSIAN FEDERATION": "RU",
    "SAUDI ARABIA": "SA",
    "SENEGAL": "SN",
    "SERBIA": "RS",
    "SINGAPORE": "SG",
    "SOUTH AFRICA": "ZA",
    "SPAIN": "ES",
    "SUDAN": "SD",
    "SWITZERLAND": "CH",
    "SYRIA": "SY",
    "SYRIAN ARAB REPUBLIC": "SY",
    "TANZANIA": "TZ",
    "THAILAND": "TH",
    "TURKEY": "TR",
    "UGANDA": "UG",
    "UKRAINE": "UA",
    "UNITED ARAB EMIRATES": "AE",
    "UNITED KINGDOM": "GB",
    "UNITED STATES": "US",
    "UNITED STATES OF AMERICA": "US",
    "URUGUAY": "UY",
    "VENEZUELA": "VE",
    "VIETNAM": "VN",
    "YEMEN": "YE",
    "ZIMBABWE": "ZW",
}

LEGAL_SUFFIXES = {
    "SA",
    "SAS",
    "S A",
    "S A S",
    "LTDA",
    "LTD",
    "LLC",
    "INC",
    "CORP",
    "CO",
    "COMPANY",
    "LIMITED",
    "GMBH",
    "BV",
    "AG",
    "PLC",
}


@dataclass
class SourceResult:
    source: str
    raw_files: list[str] = field(default_factory=list)
    records: list[dict[str, Any]] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    timings: dict[str, float] = field(default_factory=dict)
    metadata: dict[str, Any] = field(default_factory=dict)


def ensure_dirs() -> None:
    for path in [RAW_DIR, PROCESSED_DIR, REPORTS_DIR]:
        path.mkdir(parents=True, exist_ok=True)
    for source in SOURCE_LABELS:
        (RAW_DIR / source.lower()).mkdir(parents=True, exist_ok=True)


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()


def today_utc() -> dt.date:
    return dt.datetime.now(dt.timezone.utc).date()


def elapsed(start: float) -> float:
    return round(time.perf_counter() - start, 3)


def clean_scalar(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    if text.lower() in {"nan", "none", "null", "n/a", "na", "unknown"}:
        return None
    return text


def strip_accents(value: str) -> str:
    decomposed = unicodedata.normalize("NFKD", value)
    return "".join(ch for ch in decomposed if not unicodedata.combining(ch))


def normalize_name(value: Any) -> str | None:
    text = clean_scalar(value)
    if text is None:
        return None
    text = strip_accents(text)
    text = text.upper()
    text = text.replace("&", " AND ")
    text = re.sub(r"[^A-Z0-9]+", " ", text)
    return re.sub(r"\s+", " ", text).strip() or None


def normalize_doc(value: Any) -> str | None:
    text = clean_scalar(value)
    if text is None:
        return None
    text = strip_accents(text).upper()
    text = re.sub(r"[^A-Z0-9]", "", text)
    return text or None


def unique_list(values: Iterable[Any]) -> list[str]:
    seen: set[str] = set()
    output: list[str] = []
    for value in values:
        text = clean_scalar(value)
        if text is None:
            continue
        if text not in seen:
            seen.add(text)
            output.append(text)
    return output


def normalize_aliases(values: Iterable[Any]) -> list[str]:
    return unique_list(normalize_name(value) for value in values)


def normalize_country(value: Any) -> str | None:
    text = clean_scalar(value)
    if text is None:
        return None
    upper = normalize_name(text)
    if not upper:
        return None
    if re.fullmatch(r"[A-Z]{2}", upper):
        return upper
    if re.fullmatch(r"[A-Z]{3}", upper):
        return upper
    return COUNTRY_NAME_TO_ISO2.get(upper, upper)


def normalize_countries(values: Iterable[Any]) -> list[str]:
    return unique_list(normalize_country(value) for value in values)


def parse_date(value: Any) -> str | None:
    text = clean_scalar(value)
    if text is None:
        return None
    text = text.strip()
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        return text
    if re.fullmatch(r"\d{4}", text):
        return text
    if re.fullmatch(r"\d{4}-\d{2}", text):
        return text
    if "T" in text and re.match(r"\d{4}-\d{2}-\d{2}T", text):
        return text[:10]
    for fmt in ("%m/%d/%Y", "%d/%m/%Y", "%Y/%m/%d", "%d-%m-%Y"):
        try:
            return dt.datetime.strptime(text, fmt).date().isoformat()
        except ValueError:
            continue
    match = re.search(r"\b(\d{4})\b", text)
    if match:
        return match.group(1)
    return None


def parse_float(value: Any) -> float | None:
    text = clean_scalar(value)
    if text is None:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def add_duration(start_date: str | None, years: Any, months: Any, days: Any) -> str | None:
    if not start_date or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", start_date):
        return None
    y = int(parse_float(years) or 0)
    m = int(parse_float(months) or 0)
    d = int(parse_float(days) or 0)
    if y == 0 and m == 0 and d == 0:
        return None
    base = dt.date.fromisoformat(start_date)
    year = base.year + y
    month = base.month + m
    while month > 12:
        year += 1
        month -= 12
    while month < 1:
        year -= 1
        month += 12
    day = min(base.day, days_in_month(year, month))
    return (dt.date(year, month, day) + dt.timedelta(days=d)).isoformat()


def days_in_month(year: int, month: int) -> int:
    if month == 12:
        return 31
    first_next = dt.date(year, month + 1, 1)
    return (first_next - dt.timedelta(days=1)).day


def is_active(expiration_date: str | None) -> bool:
    if not expiration_date:
        return True
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", expiration_date):
        return True
    return dt.date.fromisoformat(expiration_date) >= today_utc()


def local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def child_text(element: ET.Element, child_name: str) -> str | None:
    for child in element:
        if local_name(child.tag) == child_name:
            return clean_scalar(child.text)
    return None


def children(element: ET.Element, child_name: str) -> list[ET.Element]:
    return [child for child in element if local_name(child.tag) == child_name]


def descendants(element: ET.Element, name: str) -> list[ET.Element]:
    return [child for child in element.iter() if local_name(child.tag) == name]


def join_name(*parts: Any) -> str | None:
    return normalize_name(" ".join(part for part in (clean_scalar(p) for p in parts) if part))


def stable_id(source: str, source_record_id: Any) -> str:
    key = f"{source}|{source_record_id}"
    digest = hashlib.sha1(key.encode("utf-8")).hexdigest()[:18].upper()
    return f"{source}_{digest}"


def stable_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def content_hash(record: dict[str, Any]) -> str:
    payload = {
        key: record.get(key)
        for key in CANONICAL_FIELDS
        if key not in {"fecha_ingesta", "hash_contenido", "raw_payload"}
    }
    return hashlib.sha256(stable_json(payload).encode("utf-8")).hexdigest()


def make_record(
    *,
    fuente: str,
    source_record_id: Any,
    tipo_sujeto: str,
    nombres: Any = None,
    apellidos: Any = None,
    aliases: Iterable[Any] = (),
    fecha_nacimiento: Any = None,
    nacionalidad: Iterable[Any] = (),
    numero_documento: Any = None,
    tipo_sancion: Any = None,
    fecha_sancion: Any = None,
    fecha_vencimiento: Any = None,
    activo: bool | None = None,
    fecha_ingesta: str | None = None,
    raw_payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    record = {
        "id_registro": stable_id(fuente, source_record_id),
        "fuente": fuente,
        "tipo_sujeto": tipo_sujeto,
        "nombres": normalize_name(nombres),
        "apellidos": normalize_name(apellidos),
        "aliases": normalize_aliases(aliases),
        "fecha_nacimiento": parse_date(fecha_nacimiento),
        "nacionalidad": normalize_countries(nacionalidad),
        "numero_documento": normalize_doc(numero_documento),
        "tipo_sancion": clean_scalar(tipo_sancion),
        "fecha_sancion": parse_date(fecha_sancion),
        "fecha_vencimiento": parse_date(fecha_vencimiento),
        "activo": bool(activo) if activo is not None else is_active(parse_date(fecha_vencimiento)),
        "fecha_ingesta": fecha_ingesta or utc_now(),
        "source_record_id": str(source_record_id),
        "raw_payload": raw_payload or {},
    }
    record["hash_contenido"] = content_hash(record)
    return record


def request_with_retries(
    session: requests.Session,
    url: str,
    *,
    retries: int = 3,
    timeout: int = DEFAULT_TIMEOUT,
    headers: dict[str, str] | None = None,
    params: dict[str, Any] | None = None,
) -> requests.Response:
    merged_headers = dict(DEFAULT_HEADERS)
    if headers:
        merged_headers.update(headers)
    last_error: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            response = session.get(url, headers=merged_headers, params=params, timeout=timeout)
            if response.status_code >= 500:
                raise requests.HTTPError(f"HTTP {response.status_code}", response=response)
            response.raise_for_status()
            return response
        except Exception as exc:  # noqa: BLE001 - el pipeline captura errores de red heterogeneos.
            last_error = exc
            if attempt == retries:
                break
            time.sleep(2 ** (attempt - 1))
    raise RuntimeError(f"No se pudo descargar {url}: {last_error}") from last_error


def download_file(
    session: requests.Session,
    url: str,
    path: Path,
    *,
    retries: int = 3,
    timeout: int = DEFAULT_TIMEOUT,
    headers: dict[str, str] | None = None,
) -> Path:
    response = request_with_retries(session, url, retries=retries, timeout=timeout, headers=headers)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_bytes(response.content)
    tmp.replace(path)
    return path


def download_text_file(
    session: requests.Session,
    url: str,
    path: Path,
    *,
    headers: dict[str, str] | None = None,
) -> Path:
    response = request_with_retries(session, url, headers=headers)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(response.text, encoding="utf-8")
    return path


def download_eu_xml(session: requests.Session, path: Path, result: SourceResult) -> Path:
    # El endpoint sin token puede devolver 403 segun red/proteccion; el token publico es el fallback observado en la fuente.
    try:
        return download_file(session, SOURCE_URLS["EU"], path, headers={"Accept": "application/xml,text/xml,*/*"})
    except Exception as exc:  # noqa: BLE001
        result.errors.append(f"EU endpoint primario no accesible, se uso fallback con token publico: {exc}")
        return download_file(session, SOURCE_URLS["EU_TOKEN"], path, headers={"Accept": "application/xml,text/xml,*/*"})


def download_fcpa_json(
    session: requests.Session,
    path: Path,
    *,
    query: str = '"Foreign Corrupt Practices Act"',
    size: int = 100,
    max_pages: int = 5,
) -> tuple[Path, dict[str, Any]]:
    all_hits: list[dict[str, Any]] = []
    total: dict[str, Any] | None = None
    for page in range(max_pages):
        params = {"q": query, "from": page * size, "size": size}
        response = request_with_retries(session, SOURCE_URLS["FCPA"], params=params, timeout=60)
        payload = response.json()
        hits = payload.get("hits", {}).get("hits", [])
        total = payload.get("hits", {}).get("total")
        all_hits.extend(hits)
        if not hits:
            break
        total_value = total.get("value") if isinstance(total, dict) else None
        if isinstance(total_value, int) and len(all_hits) >= total_value:
            break
    wrapped = {
        "query": query,
        "size": size,
        "max_pages": max_pages,
        "total": total,
        "hits": all_hits,
        "downloaded_at": utc_now(),
        "source_url": SOURCE_URLS["FCPA"],
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(wrapped, ensure_ascii=False, indent=2), encoding="utf-8")
    return path, {"query": query, "hits_downloaded": len(all_hits), "total": total}


def discover_world_bank_api(html: str) -> tuple[str, str]:
    api_match = re.search(r'var\s+prodtabApi\s*=\s*"([^"]+)"', html)
    key_match = re.search(r'var\s+propApiKey\s*=\s*"([^"]+)"', html)
    if not api_match or not key_match:
        raise ValueError("No se encontro endpoint/API key de World Bank en el HTML")
    return api_match.group(1), key_match.group(1)


def download_world_bank(session: requests.Session, raw_dir: Path, result: SourceResult) -> dict[str, Path]:
    html_path = download_text_file(session, SOURCE_URLS["WORLD_BANK"], raw_dir / "world_bank_debarred.html")
    html = html_path.read_text(encoding="utf-8")
    api_url, api_key = discover_world_bank_api(html)
    response = request_with_retries(session, api_url, headers={"apikey": api_key}, timeout=90)
    json_path = raw_dir / "world_bank_debarred.json"
    json_path.write_text(json.dumps(response.json(), ensure_ascii=False, indent=2), encoding="utf-8")
    result.metadata["api_url_discovered_from_html"] = api_url
    result.metadata["collection_method"] = "HTML page download + client-side JSON endpoint discovered from page JavaScript"
    result.metadata["html_contains_kendo_grid"] = "kendoGrid" in html
    result.metadata["html_contains_pageable_config"] = "pageable" in html
    result.raw_files.extend([str(html_path), str(json_path)])
    return {"html": html_path, "json": json_path}


def parse_ofac_xml(path: Path, fecha_ingesta: str) -> list[dict[str, Any]]:
    tree = ET.parse(path)
    root = tree.getroot()
    records: list[dict[str, Any]] = []
    publish_date = child_text(next((c for c in root if local_name(c.tag) == "publshInformation"), root), "Publish_Date")
    for entry in descendants(root, "sdnEntry"):
        uid = child_text(entry, "uid")
        sdn_type = child_text(entry, "sdnType") or ""
        first = child_text(entry, "firstName")
        last = child_text(entry, "lastName")
        tipo_sujeto = "PERSONA_NATURAL" if sdn_type.upper() == "INDIVIDUAL" else "PERSONA_JURIDICA"
        aliases: list[str] = []
        for aka in descendants(entry, "aka"):
            aliases.append(join_name(child_text(aka, "firstName"), child_text(aka, "lastName")) or "")
        nationalities = [child_text(n, "country") for n in descendants(entry, "nationality")]
        dob = next((child_text(d, "dateOfBirth") for d in descendants(entry, "dateOfBirthItem") if child_text(d, "dateOfBirth")), None)
        docs = [child_text(doc, "idNumber") for doc in descendants(entry, "id")]
        programs = [child_text(p, "program") for p in descendants(entry, "program")]
        raw = {
            "uid": uid,
            "sdnType": sdn_type,
            "publish_date": publish_date,
            "programs": unique_list(programs),
        }
        records.append(
            make_record(
                fuente="OFAC",
                source_record_id=uid,
                tipo_sujeto=tipo_sujeto,
                nombres=first if tipo_sujeto == "PERSONA_NATURAL" else last,
                apellidos=last if tipo_sujeto == "PERSONA_NATURAL" else None,
                aliases=aliases,
                fecha_nacimiento=dob,
                nacionalidad=nationalities,
                numero_documento=next((doc for doc in docs if doc), None),
                tipo_sancion="SDN|" + "|".join(unique_list(programs)),
                fecha_sancion=None,
                fecha_vencimiento=None,
                activo=True,
                fecha_ingesta=fecha_ingesta,
                raw_payload=raw,
            )
        )
    return records


def parse_un_xml(path: Path, fecha_ingesta: str) -> list[dict[str, Any]]:
    root = ET.parse(path).getroot()
    records: list[dict[str, Any]] = []
    for individual in root.findall("./INDIVIDUALS/INDIVIDUAL"):
        dataid = child_text(individual, "DATAID")
        names = join_name(
            child_text(individual, "FIRST_NAME"),
            child_text(individual, "SECOND_NAME"),
            child_text(individual, "THIRD_NAME"),
            child_text(individual, "FOURTH_NAME"),
        )
        aliases = [child_text(alias, "ALIAS_NAME") for alias in individual.findall("./INDIVIDUAL_ALIAS")]
        nationalities = [child_text(n, "VALUE") for n in individual.findall("./NATIONALITY/VALUE")]
        dob = None
        for dob_node in individual.findall("./INDIVIDUAL_DATE_OF_BIRTH"):
            dob = (
                child_text(dob_node, "DATE")
                or child_text(dob_node, "YEAR")
                or child_text(dob_node, "FROM_YEAR")
                or child_text(dob_node, "TO_YEAR")
            )
            if dob:
                break
        doc_number = None
        for doc in individual.findall("./INDIVIDUAL_DOCUMENT"):
            doc_number = child_text(doc, "NUMBER")
            if doc_number:
                break
        list_type = child_text(individual, "UN_LIST_TYPE")
        records.append(
            make_record(
                fuente="UN",
                source_record_id=dataid,
                tipo_sujeto="PERSONA_NATURAL",
                nombres=names,
                apellidos=None,
                aliases=aliases,
                fecha_nacimiento=dob,
                nacionalidad=nationalities,
                numero_documento=doc_number,
                tipo_sancion=f"UN {list_type or ''}".strip(),
                fecha_sancion=child_text(individual, "LISTED_ON"),
                fecha_vencimiento=None,
                activo=True,
                fecha_ingesta=fecha_ingesta,
                raw_payload={"reference_number": child_text(individual, "REFERENCE_NUMBER")},
            )
        )
    for entity in root.findall("./ENTITIES/ENTITY"):
        dataid = child_text(entity, "DATAID")
        name = join_name(
            child_text(entity, "FIRST_NAME"),
            child_text(entity, "SECOND_NAME"),
            child_text(entity, "THIRD_NAME"),
            child_text(entity, "FOURTH_NAME"),
        )
        aliases = [child_text(alias, "ALIAS_NAME") for alias in entity.findall("./ENTITY_ALIAS")]
        list_type = child_text(entity, "UN_LIST_TYPE")
        records.append(
            make_record(
                fuente="UN",
                source_record_id=dataid,
                tipo_sujeto="PERSONA_JURIDICA",
                nombres=name,
                apellidos=None,
                aliases=aliases,
                fecha_nacimiento=None,
                nacionalidad=[],
                numero_documento=None,
                tipo_sancion=f"UN {list_type or ''}".strip(),
                fecha_sancion=child_text(entity, "LISTED_ON"),
                fecha_vencimiento=None,
                activo=True,
                fecha_ingesta=fecha_ingesta,
                raw_payload={"reference_number": child_text(entity, "REFERENCE_NUMBER")},
            )
        )
    return records


def parse_eu_xml(path: Path, fecha_ingesta: str) -> list[dict[str, Any]]:
    root = ET.parse(path).getroot()
    records: list[dict[str, Any]] = []
    for entity in descendants(root, "sanctionEntity"):
        logical_id = entity.attrib.get("logicalId")
        subject = next((child for child in children(entity, "subjectType")), None)
        subject_code = (subject.attrib.get("code") if subject is not None else "") or ""
        tipo_sujeto = "PERSONA_NATURAL" if subject_code.lower() == "person" else "PERSONA_JURIDICA"
        aliases_nodes = children(entity, "nameAlias")
        preferred = next((a for a in aliases_nodes if a.attrib.get("strong") == "true"), aliases_nodes[0] if aliases_nodes else None)
        aliases = [a.attrib.get("wholeName") for a in aliases_nodes if a is not preferred]
        first = None
        last = None
        whole = None
        if preferred is not None:
            first = join_name(preferred.attrib.get("firstName"), preferred.attrib.get("middleName"))
            last = preferred.attrib.get("lastName")
            whole = preferred.attrib.get("wholeName")
        citizenships = [c.attrib.get("countryIso2Code") or c.attrib.get("countryDescription") for c in children(entity, "citizenship")]
        birth = None
        for birth_node in children(entity, "birthdate"):
            birth = birth_node.attrib.get("birthdate") or birth_node.attrib.get("year")
            if birth:
                break
        ident = None
        for ident_node in children(entity, "identification"):
            ident = (
                ident_node.attrib.get("number")
                or ident_node.attrib.get("passportNumber")
                or ident_node.attrib.get("nationalIdentificationNumber")
            )
            if ident:
                break
        regulation = next((child for child in children(entity, "regulation")), None)
        reg_text = None
        fecha_sancion = None
        if regulation is not None:
            reg_text = "|".join(
                part
                for part in [
                    regulation.attrib.get("programme"),
                    regulation.attrib.get("numberTitle"),
                    regulation.attrib.get("regulationType"),
                ]
                if part
            )
            fecha_sancion = regulation.attrib.get("entryIntoForceDate") or regulation.attrib.get("publicationDate")
        records.append(
            make_record(
                fuente="EU",
                source_record_id=logical_id,
                tipo_sujeto=tipo_sujeto,
                nombres=first if tipo_sujeto == "PERSONA_NATURAL" else whole,
                apellidos=last if tipo_sujeto == "PERSONA_NATURAL" else None,
                aliases=aliases,
                fecha_nacimiento=birth,
                nacionalidad=citizenships,
                numero_documento=ident,
                tipo_sancion=reg_text,
                fecha_sancion=fecha_sancion,
                fecha_vencimiento=None,
                activo=True,
                fecha_ingesta=fecha_ingesta,
                raw_payload={
                    "logicalId": logical_id,
                    "euReferenceNumber": entity.attrib.get("euReferenceNumber"),
                    "designationDetails": entity.attrib.get("designationDetails"),
                },
            )
        )
    return records


def parse_paco_disc_zip(path: Path, fecha_ingesta: str) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    with zipfile.ZipFile(path) as archive:
        names = [name for name in archive.namelist() if not name.endswith("/")]
        if not names:
            return records
        with archive.open(names[0]) as raw:
            text = io.TextIOWrapper(raw, encoding="utf-8-sig", newline="")
            reader = csv.reader(text)
            for idx, row in enumerate(reader, start=1):
                if len(row) != len(PACO_DISC_COLUMNS):
                    continue
                item = dict(zip(PACO_DISC_COLUMNS, row, strict=True))
                fecha_sancion = parse_date(item.get("fecha_sancion"))
                fecha_vencimiento = add_duration(
                    fecha_sancion,
                    item.get("duracion_anios"),
                    item.get("duracion_meses"),
                    item.get("duracion_dias"),
                )
                source_id = "|".join(
                    [
                        item.get("id_siri", ""),
                        item.get("numero_documento", ""),
                        item.get("sancion", ""),
                        item.get("instancia", ""),
                        item.get("fecha_sancion", ""),
                        item.get("providencia", ""),
                        str(idx),
                    ]
                )
                tipo_sancion = " | ".join(
                    part
                    for part in [
                        item.get("clase_proceso"),
                        item.get("sancion"),
                        item.get("instancia"),
                        item.get("autoridad"),
                    ]
                    if clean_scalar(part)
                )
                records.append(
                    make_record(
                        fuente="PACO_DISC",
                        source_record_id=source_id,
                        tipo_sujeto="PERSONA_NATURAL",
                        nombres=join_name(item.get("nombre_1"), item.get("nombre_2")),
                        apellidos=join_name(item.get("apellido_1"), item.get("apellido_2")),
                        aliases=[],
                        fecha_nacimiento=None,
                        nacionalidad=["CO"],
                        numero_documento=item.get("numero_documento"),
                        tipo_sancion=tipo_sancion,
                        fecha_sancion=fecha_sancion,
                        fecha_vencimiento=fecha_vencimiento,
                        activo=is_active(fecha_vencimiento),
                        fecha_ingesta=fecha_ingesta,
                        raw_payload={k: item.get(k) for k in ["id_siri", "cargo", "entidad", "duracion_texto"]},
                    )
                )
    return records


def parse_paco_penal_csv(path: Path, fecha_ingesta: str) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            source_id = row.get("id")
            tipo_sancion = " | ".join(
                part
                for part in [row.get("TITULO"), row.get("CAPITULO"), row.get("ARTICULO")]
                if clean_scalar(part)
            )
            records.append(
                make_record(
                    fuente="PACO_PENAL",
                    source_record_id=source_id,
                    tipo_sujeto="PERSONA_NATURAL",
                    nombres=None,
                    apellidos=None,
                    aliases=[],
                    fecha_nacimiento=None,
                    nacionalidad=["CO"],
                    numero_documento=None,
                    tipo_sancion=tipo_sancion,
                    fecha_sancion=row.get("AÑO_ACTUACION") or row.get("ANIO_ACTUACION"),
                    fecha_vencimiento=None,
                    activo=True,
                    fecha_ingesta=fecha_ingesta,
                    raw_payload=row,
                )
            )
    return records


def clean_sec_display_name(value: str) -> str:
    text = re.sub(r"\s*\([^)]*\)", "", value)
    return normalize_name(text) or ""


def parse_fcpa_json(path: Path, fecha_ingesta: str) -> list[dict[str, Any]]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    records: list[dict[str, Any]] = []
    for hit in payload.get("hits", []):
        source = hit.get("_source", {})
        display_names = source.get("display_names") or []
        if not display_names:
            continue
        primary = clean_sec_display_name(display_names[0])
        aliases = [clean_sec_display_name(name) for name in display_names[1:]]
        source_id = hit.get("_id") or source.get("adsh") or primary
        sanction_parts = [
            "SEC EDGAR FCPA QUERY HIT",
            source.get("form"),
            source.get("file_type"),
            source.get("file_description"),
        ]
        records.append(
            make_record(
                fuente="FCPA",
                source_record_id=source_id,
                tipo_sujeto="PERSONA_JURIDICA",
                nombres=primary,
                apellidos=None,
                aliases=aliases,
                fecha_nacimiento=None,
                nacionalidad=[],
                numero_documento=next(iter(source.get("ciks") or []), None),
                tipo_sancion=" | ".join(part for part in sanction_parts if clean_scalar(part)),
                fecha_sancion=source.get("file_date"),
                fecha_vencimiento=None,
                activo=True,
                fecha_ingesta=fecha_ingesta,
                raw_payload={"adsh": source.get("adsh"), "file_num": source.get("file_num"), "query": payload.get("query")},
            )
        )
    return records


def build_world_bank_address(row: dict[str, Any]) -> str | None:
    parts = [
        row.get("SUPP_ADDR"),
        row.get("SUPP_CITY"),
        row.get("SUPP_STATE_CODE"),
        row.get("SUPP_ZIP_CODE"),
        row.get("COUNTRY_NAME"),
    ]
    return clean_scalar(", ".join(part for part in (clean_scalar(value) for value in parts) if part))


def extract_world_bank_aliases(additional_info: Any) -> list[str]:
    text = clean_scalar(additional_info)
    if not text:
        return []
    without_notes = re.sub(r"\*\d+", "", text).strip(" ,;")
    if not without_notes:
        return []
    match = re.search(r"\balso\b(.+)$", without_notes, flags=re.IGNORECASE)
    if match:
        return [match.group(1).strip(" ,;")]
    return []


def parse_world_bank_json(path: Path, fecha_ingesta: str, result: SourceResult | None = None) -> list[dict[str, Any]]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    rows = payload.get("response", {}).get("ZPROCSUPP", [])
    if result is not None:
        result.metadata["world_bank_rows_extracted"] = len(rows)
        result.metadata["world_bank_pages_documented"] = None
        result.metadata["world_bank_pagination_note"] = (
            "El HTML observado carga todos los registros por un endpoint JSON y renderiza una grilla Kendo en cliente; "
            "no se encontro configuracion pageable en el HTML descargado."
        )
    records: list[dict[str, Any]] = []
    for row in rows:
        source_id = row.get("SUPP_ID")
        supp_type = row.get("SUPP_TYPE_CODE")
        tipo_sujeto = "PERSONA_NATURAL" if supp_type == "I" else "PERSONA_JURIDICA"
        aliases = [
            alias
            for alias in extract_world_bank_aliases(row.get("ADD_SUPP_INFO"))
            if normalize_name(alias) != normalize_name(row.get("SUPP_NAME"))
        ]
        expiration = row.get("DEBAR_TO_DATE")
        if expiration == "2999-12-31":
            expiration = None
        records.append(
            make_record(
                fuente="WORLD_BANK",
                source_record_id=source_id,
                tipo_sujeto=tipo_sujeto,
                nombres=row.get("SUPP_NAME"),
                apellidos=None,
                aliases=aliases,
                fecha_nacimiento=None,
                nacionalidad=[row.get("LAND1") or row.get("COUNTRY_NAME")],
                numero_documento=row.get("REGISTER_ID"),
                tipo_sancion=" | ".join(
                    part
                    for part in [
                        row.get("SUPP_ELIG_STAT") or row.get("ELIG_STAT"),
                        row.get("INELIGIBLY_STATUS"),
                        row.get("DEBAR_REASON"),
                    ]
                    if clean_scalar(part)
                ),
                fecha_sancion=row.get("DEBAR_FROM_DATE"),
                fecha_vencimiento=expiration,
                activo=is_active(parse_date(expiration)),
                fecha_ingesta=fecha_ingesta,
                raw_payload={
                    "SUPP_ID": source_id,
                    "SUPP_TYPE_CODE": supp_type,
                    "ADD_SUPP_INFO": row.get("ADD_SUPP_INFO"),
                    "SUPPLIER_ADDRESS": build_world_bank_address(row),
                    "INELIGIBLY_STATUS": row.get("INELIGIBLY_STATUS"),
                    "LAST_REFRESH_DATE": row.get("LAST_REFRESH_DATE"),
                },
            )
        )
    return records


def prepare_database(conn: duckdb.DuckDBPyConnection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS sanctions_current (
            id_registro TEXT,
            fuente TEXT NOT NULL,
            tipo_sujeto TEXT,
            nombres TEXT,
            apellidos TEXT,
            aliases TEXT,
            fecha_nacimiento TEXT,
            nacionalidad TEXT,
            numero_documento TEXT,
            tipo_sancion TEXT,
            fecha_sancion TEXT,
            fecha_vencimiento TEXT,
            activo INTEGER,
            fecha_ingesta TEXT,
            hash_contenido TEXT,
            source_record_id TEXT,
            raw_payload TEXT
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS sanctions_history (
            run_id TEXT,
            change_type TEXT,
            id_registro TEXT,
            fuente TEXT,
            hash_contenido TEXT,
            changed_at TEXT,
            record_json TEXT
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS ingestion_runs (
            run_id TEXT,
            started_at TEXT,
            finished_at TEXT,
            env TEXT,
            status TEXT,
            report_json TEXT
        )
        """
    )
    conn.commit()


def drop_sanctions_indexes(conn: duckdb.DuckDBPyConnection) -> None:
    conn.execute("DROP INDEX IF EXISTS idx_sanctions_fuente")
    conn.execute("DROP INDEX IF EXISTS idx_sanctions_documento")
    conn.execute("DROP INDEX IF EXISTS idx_sanctions_nombre")


def create_sanctions_indexes(conn: duckdb.DuckDBPyConnection) -> None:
    conn.execute("CREATE INDEX IF NOT EXISTS idx_sanctions_fuente ON sanctions_current(fuente)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_sanctions_documento ON sanctions_current(numero_documento)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_sanctions_nombre ON sanctions_current(nombres, apellidos)")


def serialize_for_db(record: dict[str, Any]) -> dict[str, Any]:
    output = dict(record)
    output["aliases"] = json.dumps(record.get("aliases") or [], ensure_ascii=False)
    output["nacionalidad"] = json.dumps(record.get("nacionalidad") or [], ensure_ascii=False)
    output["raw_payload"] = json.dumps(record.get("raw_payload") or {}, ensure_ascii=False, sort_keys=True)
    output["activo"] = 1 if record.get("activo") else 0
    return output


def duckdb_path_literal(path: Path) -> str:
    normalized = path.resolve().as_posix().replace("'", "''")
    return f"'{normalized}'"


def bulk_insert_csv(
    conn: duckdb.DuckDBPyConnection,
    table: str,
    columns: list[str],
    rows: Iterable[Iterable[Any]],
    *,
    run_id: str,
) -> None:
    tmp_path = PROCESSED_DIR / f".{table}_{run_id}.csv"
    wrote_rows = 0
    try:
        with tmp_path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle, lineterminator="\n")
            writer.writerow(columns)
            for row in rows:
                writer.writerow(row)
                wrote_rows += 1
        if wrote_rows == 0:
            return
        column_sql = ", ".join(columns)
        conn.execute(
            f"""
            COPY {table} ({column_sql})
            FROM {duckdb_path_literal(tmp_path)}
            (HEADER, DELIMITER ',', NULL '')
            """
        )
    finally:
        tmp_path.unlink(missing_ok=True)


def load_records(
    conn: duckdb.DuckDBPyConnection,
    records: list[dict[str, Any]],
    *,
    run_id: str,
    started_at: str,
    env: str,
) -> dict[str, Any]:
    prepare_database(conn)
    previous = {
        row[0]: row[1]
        for row in conn.execute("SELECT id_registro, hash_contenido FROM sanctions_current").fetchall()
    }
    current = {record["id_registro"]: record for record in records}
    new_ids = sorted(set(current) - set(previous))
    deleted_ids = sorted(set(previous) - set(current))
    modified_ids = sorted(
        record_id
        for record_id in set(current).intersection(previous)
        if current[record_id]["hash_contenido"] != previous[record_id]
    )

    drop_sanctions_indexes(conn)
    conn.execute("DELETE FROM sanctions_current")
    bulk_insert_csv(
        conn,
        "sanctions_current",
        CANONICAL_FIELDS,
        (
            tuple(serialize_for_db(record).get(field) for field in CANONICAL_FIELDS)
            for record in records
        ),
        run_id=run_id,
    )
    create_sanctions_indexes(conn)

    changed_at = utc_now()
    history_rows = []
    for change_type, ids in [("NEW", new_ids), ("MODIFIED", modified_ids)]:
        for record_id in ids:
            record = current[record_id]
            history_rows.append(
                (
                    run_id,
                    change_type,
                    record_id,
                    record["fuente"],
                    record["hash_contenido"],
                    changed_at,
                    stable_json(record),
                )
            )
    for record_id in deleted_ids:
        history_rows.append((run_id, "DELETED", record_id, None, previous[record_id], changed_at, None))
    bulk_insert_csv(
        conn,
        "sanctions_history",
        ["run_id", "change_type", "id_registro", "fuente", "hash_contenido", "changed_at", "record_json"],
        history_rows,
        run_id=run_id,
    )
    summary = {
        "new": len(new_ids),
        "modified": len(modified_ids),
        "deleted": len(deleted_ids),
    }
    conn.execute("DELETE FROM ingestion_runs WHERE run_id = ?", (run_id,))
    conn.execute(
        """
        INSERT INTO ingestion_runs
        (run_id, started_at, finished_at, env, status, report_json)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (run_id, started_at, utc_now(), env, "SUCCESS", json.dumps(summary, ensure_ascii=False)),
    )
    conn.commit()
    return summary


def deduplicate_records(records: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    by_id: dict[str, dict[str, Any]] = {}
    same_content = 0
    collisions = 0
    for record in records:
        record_id = record["id_registro"]
        if record_id not in by_id:
            by_id[record_id] = record
            continue
        if by_id[record_id]["hash_contenido"] == record["hash_contenido"]:
            same_content += 1
            continue
        collisions += 1
        collision_record = dict(record)
        suffix = hashlib.sha1(stable_json(record).encode("utf-8")).hexdigest()[:8].upper()
        collision_record["id_registro"] = f"{record_id}_DUP_{suffix}"
        collision_record["hash_contenido"] = content_hash(collision_record)
        by_id[collision_record["id_registro"]] = collision_record
    metadata = {
        "input_records": len(records),
        "output_records": len(by_id),
        "same_content_duplicates_removed": same_content,
        "id_collisions_with_different_content": collisions,
    }
    return list(by_id.values()), metadata


def ingest_source(source: str, session: requests.Session, fecha_ingesta: str, args: argparse.Namespace) -> SourceResult:
    result = SourceResult(source=source)
    source_dir = RAW_DIR / source.lower()
    source_dir.mkdir(parents=True, exist_ok=True)
    stage_start = time.perf_counter()
    try:
        if source == "OFAC":
            page_path = download_text_file(session, SOURCE_URLS["OFAC_PAGE"], source_dir / "ofac_sdn_page.html")
            xml_path = download_file(session, SOURCE_URLS["OFAC_XML"], source_dir / "sdn.xml", timeout=180)
            result.raw_files.extend([str(page_path), str(xml_path)])
            result.timings["download_seconds"] = elapsed(stage_start)
            parse_start = time.perf_counter()
            result.records = parse_ofac_xml(xml_path, fecha_ingesta)
            result.timings["parse_seconds"] = elapsed(parse_start)
        elif source == "UN":
            xml_path = download_file(session, SOURCE_URLS["UN"], source_dir / "consolidated.xml", timeout=120)
            result.raw_files.append(str(xml_path))
            result.timings["download_seconds"] = elapsed(stage_start)
            parse_start = time.perf_counter()
            result.records = parse_un_xml(xml_path, fecha_ingesta)
            result.timings["parse_seconds"] = elapsed(parse_start)
        elif source == "EU":
            xml_path = download_eu_xml(session, source_dir / "eu_full_sanctions.xml", result)
            result.raw_files.append(str(xml_path))
            result.timings["download_seconds"] = elapsed(stage_start)
            parse_start = time.perf_counter()
            result.records = parse_eu_xml(xml_path, fecha_ingesta)
            result.timings["parse_seconds"] = elapsed(parse_start)
        elif source == "FCPA":
            query = os.getenv("FCPA_QUERY", args.fcpa_query)
            json_path, metadata = download_fcpa_json(
                session,
                source_dir / "sec_fcpa_search.json",
                query=query,
                size=args.fcpa_page_size,
                max_pages=args.fcpa_max_pages,
            )
            result.raw_files.append(str(json_path))
            result.metadata.update(metadata)
            result.timings["download_seconds"] = elapsed(stage_start)
            parse_start = time.perf_counter()
            result.records = parse_fcpa_json(json_path, fecha_ingesta)
            result.timings["parse_seconds"] = elapsed(parse_start)
        elif source == "PACO_DISC":
            zip_path = download_file(session, SOURCE_URLS["PACO_DISC"], source_dir / "antecedentes_siri_sanciones.zip", timeout=120)
            result.raw_files.append(str(zip_path))
            result.timings["download_seconds"] = elapsed(stage_start)
            parse_start = time.perf_counter()
            result.records = parse_paco_disc_zip(zip_path, fecha_ingesta)
            result.timings["parse_seconds"] = elapsed(parse_start)
        elif source == "PACO_PENAL":
            csv_path = download_file(session, SOURCE_URLS["PACO_PENAL"], source_dir / "sanciones_penales_fgn.csv", timeout=120)
            result.raw_files.append(str(csv_path))
            result.timings["download_seconds"] = elapsed(stage_start)
            parse_start = time.perf_counter()
            result.records = parse_paco_penal_csv(csv_path, fecha_ingesta)
            result.timings["parse_seconds"] = elapsed(parse_start)
        elif source == "WORLD_BANK":
            paths = download_world_bank(session, source_dir, result)
            result.timings["download_seconds"] = elapsed(stage_start)
            parse_start = time.perf_counter()
            result.records = parse_world_bank_json(paths["json"], fecha_ingesta, result)
            result.timings["parse_seconds"] = elapsed(parse_start)
        else:
            result.errors.append(f"Fuente desconocida: {source}")
    except Exception as exc:  # noqa: BLE001
        result.errors.append(str(exc))
    if args.limit_per_source and result.records:
        result.metadata["limited_original_count"] = len(result.records)
        result.records = result.records[: args.limit_per_source]
    return result


def full_name(record: dict[str, Any]) -> str:
    parts = [record.get("nombres"), record.get("apellidos")]
    return normalize_name(" ".join(part for part in parts if part)) or ""


def token_sort(value: str) -> str:
    tokens = [t for t in (normalize_name(value) or "").split() if t not in LEGAL_SUFFIXES]
    return " ".join(sorted(tokens))


def similarity(a: str, b: str) -> float:
    from difflib import SequenceMatcher

    a_norm = token_sort(a)
    b_norm = token_sort(b)
    if not a_norm or not b_norm:
        return 0.0
    if a_norm == b_norm:
        return 100.0
    return round(100.0 * SequenceMatcher(None, a_norm, b_norm).ratio(), 2)


def blocking_keys(value: str) -> set[str]:
    tokens = [token for token in (normalize_name(value) or "").split() if len(token) >= 3 and token not in LEGAL_SUFFIXES]
    keys = set(tokens[:2])
    if tokens:
        keys.add(tokens[0][:4])
    return keys


def load_sanctions_for_matching(conn: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    rows = conn.execute(
        """
        SELECT id_registro, fuente, tipo_sujeto, nombres, apellidos, aliases, fecha_nacimiento,
               nacionalidad, numero_documento, tipo_sancion, activo
        FROM sanctions_current
        WHERE activo = 1
        """
    ).fetchall()
    records: list[dict[str, Any]] = []
    for row in rows:
        record = {
            "id_registro": row[0],
            "fuente": row[1],
            "tipo_sujeto": row[2],
            "nombres": row[3],
            "apellidos": row[4],
            "aliases": json.loads(row[5] or "[]"),
            "fecha_nacimiento": row[6],
            "nacionalidad": json.loads(row[7] or "[]"),
            "numero_documento": row[8],
            "tipo_sancion": row[9],
            "activo": bool(row[10]),
        }
        records.append(record)
    return records


def build_match_index(records: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    index: dict[str, list[dict[str, Any]]] = {}
    for record in records:
        names = [full_name(record), *(record.get("aliases") or [])]
        for name in names:
            for key in blocking_keys(name):
                index.setdefault(key, []).append(record)
    return index


def match_third_parties(
    sanctions: list[dict[str, Any]],
    terceros: Iterable[dict[str, Any]],
    *,
    threshold: float = 88.0,
) -> list[dict[str, Any]]:
    index = build_match_index(sanctions)
    by_document = {
        record["numero_documento"]: record
        for record in sanctions
        if record.get("numero_documento")
    }
    alerts: list[dict[str, Any]] = []
    for tercero in terceros:
        tercero_id = tercero.get("id_tercero") or tercero.get("id") or tercero.get("numero_documento") or ""
        tercero_doc = normalize_doc(tercero.get("numero_documento"))
        tercero_name = normalize_name(
            tercero.get("razon_social")
            or " ".join(
                part
                for part in [
                    clean_scalar(tercero.get("nombres")),
                    clean_scalar(tercero.get("apellidos")),
                ]
                if part
            )
        )
        if tercero_doc and tercero_doc in by_document:
            record = by_document[tercero_doc]
            alerts.append(
                {
                    "id_tercero": tercero_id,
                    "id_registro": record["id_registro"],
                    "fuente": record["fuente"],
                    "score": 100.0,
                    "nivel": "ALTA",
                    "criterio": "DOCUMENTO_EXACTO",
                    "nombre_tercero": tercero_name,
                    "nombre_lista": full_name(record),
                }
            )
            continue
        if not tercero_name:
            continue
        candidates: dict[str, dict[str, Any]] = {}
        for key in blocking_keys(tercero_name):
            for record in index.get(key, []):
                candidates[record["id_registro"]] = record
        for record in candidates.values():
            candidate_names = [full_name(record), *(record.get("aliases") or [])]
            score = max(similarity(tercero_name, candidate_name) for candidate_name in candidate_names if candidate_name)
            if score < threshold:
                continue
            dob = parse_date(tercero.get("fecha_nacimiento"))
            if dob and record.get("fecha_nacimiento"):
                score += 5 if dob == record.get("fecha_nacimiento") else -10
            country = normalize_country(tercero.get("nacionalidad"))
            if country and record.get("nacionalidad"):
                score += 3 if country in record.get("nacionalidad") else -5
            score = max(0.0, min(100.0, round(score, 2)))
            if score >= threshold:
                alerts.append(
                    {
                        "id_tercero": tercero_id,
                        "id_registro": record["id_registro"],
                        "fuente": record["fuente"],
                        "score": score,
                        "nivel": "ALTA" if score >= 95 else "MEDIA" if score >= 90 else "BAJA",
                        "criterio": "NOMBRE_FUZZY_BLOQUEADO",
                        "nombre_tercero": tercero_name,
                        "nombre_lista": full_name(record),
                    }
                )
    alerts.sort(key=lambda item: (item["id_tercero"], -item["score"]))
    return alerts


def read_third_party_csv(path: Path) -> list[dict[str, Any]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def write_report(report: dict[str, Any], run_id: str) -> tuple[Path, Path]:
    json_path = REPORTS_DIR / f"ingesta_{run_id}.json"
    md_path = REPORTS_DIR / f"ingesta_{run_id}.md"
    json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    lines = [
        f"# Reporte de ingesta {run_id}",
        "",
        f"- Inicio: {report['started_at']}",
        f"- Fin: {report['finished_at']}",
        f"- Ambiente: {report['env']}",
        f"- Estado: {report['status']}",
        "",
        "## Registros por fuente",
    ]
    for source, count in report["records_by_source"].items():
        lines.append(f"- {source}: {count}")
    lines.extend(
        [
            "",
            "## Cambios",
            f"- Nuevos: {report['changes']['new']}",
            f"- Modificados: {report['changes']['modified']}",
            f"- Eliminados: {report['changes']['deleted']}",
            "",
            "## Errores",
        ]
    )
    if report["errors"]:
        for error in report["errors"]:
            lines.append(f"- {error}")
    else:
        lines.append("- Sin errores bloqueantes.")
    lines.extend(["", "## Tiempos por fuente"])
    for source, timing in report["timings"].items():
        lines.append(f"- {source}: {timing}")
    if report.get("quality_observability"):
        qo = report["quality_observability"]
        lines.extend(
            [
                "",
                "## Calidad y monitoreo",
                f"- Estado calidad: {qo['quality_status']}",
                f"- Alertas operacionales activadas: {qo['operational_alerts_triggered']}",
                f"- Eventos de nuevos matches: {qo['notification_events']}",
                f"- Filas de linaje: {qo['lineage_rows']}",
            ]
        )
        for name, path in qo["outputs"].items():
            lines.append(f"- {name}: {path}")
    md_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return json_path, md_path


def run_pipeline(args: argparse.Namespace) -> dict[str, Any]:
    ensure_dirs()
    started_at = utc_now()
    run_id = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    fecha_ingesta = started_at
    db_path = Path(args.db_path) if args.db_path else (SAMPLE_DB_PATH if args.limit_per_source else DB_PATH)
    session = requests.Session()
    selected_sources = args.sources or SOURCE_LABELS
    results = [ingest_source(source, session, fecha_ingesta, args) for source in selected_sources]
    raw_records = [record for result in results for record in result.records]
    all_records, dedupe_metadata = deduplicate_records(raw_records)

    load_start = time.perf_counter()
    match_report: dict[str, Any] | None = None
    conn = duckdb.connect(str(db_path))
    try:
        changes = load_records(conn, all_records, run_id=run_id, started_at=started_at, env=args.env)
        load_seconds = elapsed(load_start)
    finally:
        conn.close()

    if args.third_party_csv:
        match_start = time.perf_counter()
        matching_result = run_matching_from_args(args, db_path=db_path, run_id=run_id)
        match_report = {
            "third_parties": matching_result["metrics"]["total_terceros_procesados"],
            "alerts": matching_result["metrics"]["total_alertas"],
            "outputs": matching_result["outputs"],
            "evaluation": matching_result.get("evaluation"),
            "match_seconds": elapsed(match_start),
        }

    raw_records_by_source = {result.source: len(result.records) for result in results}
    records_by_source = dict(sorted(Counter(record["fuente"] for record in all_records).items()))
    report = {
        "run_id": run_id,
        "started_at": started_at,
        "finished_at": utc_now(),
        "env": args.env,
        "status": "SUCCESS" if all_records else "SUCCESS_WITHOUT_RECORDS",
        "database": str(db_path),
        "records_total": len(all_records),
        "records_total_before_deduplication": len(raw_records),
        "records_by_source": records_by_source,
        "records_by_source_before_deduplication": raw_records_by_source,
        "changes": changes,
        "errors": [
            f"{result.source}: {error}"
            for result in results
            for error in result.errors
        ],
        "timings": {result.source: result.timings for result in results} | {"load_seconds": load_seconds},
        "metadata": ({result.source: result.metadata for result in results if result.metadata} | {"deduplication": dedupe_metadata}),
        "raw_files": {result.source: result.raw_files for result in results},
        "matching": match_report,
    }
    from pipeline.calidad import run_quality_observability

    quality_result = run_quality_observability(
        report=report,
        records=all_records,
        selected_sources=selected_sources,
        terceros_path=Path(args.third_party_csv) if args.third_party_csv else ROOT / "data" / "terceros.csv",
        matching_outputs=match_report["outputs"] if match_report else None,
        reports_dir=REPORTS_DIR,
    )
    report["quality_observability"] = quality_result
    if quality_result["quality_status"] == "FAILED":
        report["status"] = "FAILED_QUALITY"
    json_report, md_report = write_report(report, run_id)
    report["report_json"] = str(json_report)
    report["report_md"] = str(md_report)
    return report


def run_matching_from_args(args: argparse.Namespace, *, db_path: Path | None = None, run_id: str | None = None) -> dict[str, Any]:
    from pipeline.matching import MatchingConfig, run_matching

    terceros_path = Path(args.third_party_csv) if args.third_party_csv else ROOT / "data" / "terceros.csv"
    selected_db_path = db_path or (Path(args.db_path) if args.db_path else DB_PATH)
    ground_truth_path = (
        Path(args.ground_truth_csv)
        if args.ground_truth_csv
        else ROOT / "synthetic_data" / "matches_documentados.csv"
    )
    reports_dir = Path(args.matching_reports_dir) if args.matching_reports_dir else REPORTS_DIR

    def as_score(value: float) -> float:
        return value / 100.0 if value > 1 else value

    fuzzy_threshold = as_score(args.match_threshold)
    paco_fuzzy_threshold = as_score(args.paco_fuzzy_threshold)
    short_name_fuzzy_threshold = as_score(args.short_name_fuzzy_threshold)
    partial_country_boost_score = as_score(args.partial_country_boost_score)
    config = MatchingConfig(
        fuzzy_threshold=fuzzy_threshold,
        review_threshold=as_score(args.review_threshold),
        auto_match_threshold=as_score(args.auto_match_threshold),
        max_candidates=args.max_candidates,
        max_fuzzy_alerts_per_tercero=args.max_fuzzy_alerts_per_tercero,
        max_document_frequency=args.max_document_frequency,
        partial_country_boost_score=partial_country_boost_score,
        enable_partial_country_boost=not args.disable_partial_country_boost,
        short_name_fuzzy_threshold=short_name_fuzzy_threshold,
        source_fuzzy_thresholds={"PACO_DISC": paco_fuzzy_threshold},
    )
    return run_matching(
        terceros_path=terceros_path,
        db_path=selected_db_path,
        reports_dir=reports_dir,
        ground_truth_path=ground_truth_path,
        config=config,
        run_id=run_id,
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Pipeline ETL local de listas de sanciones")
    parser.add_argument("--env", default="local", choices=["local"], help="Ambiente de ejecucion")
    parser.add_argument(
        "--sources",
        nargs="*",
        choices=SOURCE_LABELS,
        help="Fuentes a ejecutar. Por defecto ejecuta todas.",
    )
    parser.add_argument(
        "--limit-per-source",
        type=int,
        default=0,
        help="Limita registros por fuente para pruebas rapidas; 0 procesa todo.",
    )
    parser.add_argument(
        "--fcpa-query",
        default='"Foreign Corrupt Practices Act"',
        help="Query enviada al search-index de SEC.",
    )
    parser.add_argument("--fcpa-page-size", type=int, default=100, help="Tamano de pagina SEC/EDGAR.")
    parser.add_argument("--fcpa-max-pages", type=int, default=5, help="Maximo de paginas SEC/EDGAR.")
    parser.add_argument("--third-party-csv", help="CSV opcional de terceros para generar alertas.")
    parser.add_argument("--match-threshold", type=float, default=0.88, help="Umbral minimo fuzzy en rango 0-1; tambien acepta 88 como porcentaje.")
    parser.add_argument("--db-path", help="Ruta opcional de DuckDB. Por defecto usa la base principal o sample si hay limite.")
    parser.add_argument("--matching-only", action="store_true", help="Ejecuta solo el motor de matching con la base DuckDB existente.")
    parser.add_argument("--ground-truth-csv", help="CSV opcional con pares plantados para evaluar precision/recall.")
    parser.add_argument("--matching-reports-dir", help="Directorio de salida para reportes de matching.")
    parser.add_argument("--review-threshold", type=float, default=0.88, help="Limite inferior de zona gris fuzzy.")
    parser.add_argument("--auto-match-threshold", type=float, default=0.94, help="Umbral fuzzy desde el cual no se exige revision por score.")
    parser.add_argument("--max-candidates", type=int, default=60, help="Maximo de candidatos fuzzy evaluados por tercero.")
    parser.add_argument("--max-fuzzy-alerts-per-tercero", type=int, default=4, help="Maximo de alertas fuzzy conservadas por tercero.")
    parser.add_argument("--max-document-frequency", type=int, default=20, help="Frecuencia maxima de un documento en listas para usarlo como match exacto.")
    parser.add_argument("--paco-fuzzy-threshold", type=float, default=0.88, help="Umbral fuzzy minimo para PACO_DISC; acepta 0-1 o porcentaje.")
    parser.add_argument("--short-name-fuzzy-threshold", type=float, default=0.92, help="Umbral fuzzy minimo para nombres de dos tokens o menos.")
    parser.add_argument("--partial-country-boost-score", type=float, default=0.93, help="Score asignado a nombre parcial con pais/nacionalidad compatible.")
    parser.add_argument("--disable-partial-country-boost", action="store_true", help="Desactiva el refuerzo de nombre parcial con pais compatible.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.matching_only:
        result = run_matching_from_args(args)
        print(
            json.dumps(
                {
                    "status": "SUCCESS",
                    "metrics": result["metrics"],
                    "evaluation": result.get("evaluation"),
                    "outputs": result["outputs"],
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    report = run_pipeline(args)
    print(json.dumps({k: report[k] for k in ["run_id", "status", "records_total", "records_by_source", "changes", "report_json", "report_md"]}, ensure_ascii=False, indent=2))
    if report["errors"]:
        print("Errores no bloqueantes:", file=sys.stderr)
        for error in report["errors"]:
            print(f"- {error}", file=sys.stderr)
    return 2 if report.get("status") == "FAILED_QUALITY" else 0


if __name__ == "__main__":
    raise SystemExit(main())
