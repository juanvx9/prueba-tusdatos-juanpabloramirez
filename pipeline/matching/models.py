from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ThirdParty:
    id_tercero: str
    tipo_sujeto: str
    nombres: str
    apellidos: str
    fecha_nacimiento: str
    nacionalidad: str
    numero_documento: str
    tipo_documento: str
    pais_residencia: str
    nombre_original: str
    nombre_normalizado: str
    documento_normalizado: str


@dataclass(frozen=True)
class SanctionRecord:
    id_registro: str
    fuente: str
    tipo_sujeto: str
    nombres: str
    apellidos: str
    aliases: tuple[str, ...]
    fecha_nacimiento: str
    nacionalidad: tuple[str, ...]
    numero_documento: str
    nombre_original: str
    nombre_normalizado: str
    documento_normalizado: str


@dataclass(frozen=True)
class MatchAlert:
    id_tercero: str
    id_registro: str
    fuente: str
    tipo_match: str
    score_similitud: float
    nombre_tercero: str
    nombre_lista: str
    requiere_revision: bool
    documento_tercero: str = ""
    documento_lista: str = ""
    alias_coincidente: str = ""
    score_jaro_winkler: float | None = None
    score_token_sort: float | None = None
    regla_blocking: str = ""
    fecha_ejecucion: str = ""
    version_motor: str = ""
