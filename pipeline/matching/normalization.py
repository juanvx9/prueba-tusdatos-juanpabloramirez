from __future__ import annotations

import re
import unicodedata
from typing import Any


LEGAL_SUFFIXES = {
    "SA",
    "S A",
    "SAS",
    "S A S",
    "LTDA",
    "LIMITADA",
    "INC",
    "LLC",
    "LTD",
    "CORP",
    "CORPORATION",
    "COMPANY",
    "CO",
    "GMBH",
    "BV",
    "AG",
    "PLC",
}

INVALID_DOCUMENT_VALUES = {
    "MALE",
    "FEMALE",
    "PRIVATECOMPANY",
    "SUBJECTTOSECONDARYSANCTIONS",
}

INVALID_DOCUMENT_SUBSTRINGS = {
    "EXECUTIVEORDER",
    "SECTION",
    "SUBJECTTO",
    "SANCTION",
    "PROGRAM",
}


def clean_scalar(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    if text.lower() in {"none", "null", "nan", "n/a", "na"}:
        return None
    return text


def strip_accents(value: str) -> str:
    decomposed = unicodedata.normalize("NFKD", value)
    return "".join(ch for ch in decomposed if not unicodedata.combining(ch))


def normalize_name(value: Any, *, remove_legal_suffixes: bool = False) -> str:
    text = clean_scalar(value)
    if text is None:
        return ""
    text = strip_accents(text)
    text = text.upper()
    text = text.replace("&", " AND ")
    text = re.sub(r"\bS\s*\.?\s*A\s*\.?\s*S\b\.?", " SAS ", text)
    text = re.sub(r"\bS\s*\.?\s*A\b\.?", " SA ", text)
    text = re.sub(r"['`´’]", "", text)
    text = re.sub(r"[-_/]", " ", text)
    text = re.sub(r"[^A-Z0-9]+", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    if not text:
        return ""
    if remove_legal_suffixes:
        tokens = [token for token in text.split() if token not in LEGAL_SUFFIXES]
        text = " ".join(tokens)
    return text


def normalize_doc(value: Any) -> str:
    text = clean_scalar(value)
    if text is None:
        return ""
    text = strip_accents(text).upper()
    return re.sub(r"[^A-Z0-9]", "", text)


def is_valid_document(value: Any) -> bool:
    doc = normalize_doc(value)
    if not doc:
        return False
    if doc in INVALID_DOCUMENT_VALUES:
        return False
    if any(fragment in doc for fragment in INVALID_DOCUMENT_SUBSTRINGS):
        return False
    if len(doc) < 5:
        return False
    # En estas fuentes, los identificadores utiles para matching nominal contienen al menos un digito.
    # Textos puramente alfabeticos de OFAC suelen ser notas regulatorias o genero, no documentos.
    return any(char.isdigit() for char in doc)


def split_json_list_text(value: Any) -> list[str]:
    text = clean_scalar(value)
    if not text:
        return []
    parts = re.split(r"[|;,]", text)
    return [part.strip() for part in parts if part.strip()]
