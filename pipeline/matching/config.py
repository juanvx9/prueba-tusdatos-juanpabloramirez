from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class MatchingConfig:
    fuzzy_threshold: float = 0.88
    review_threshold: float = 0.88
    auto_match_threshold: float = 0.94
    max_candidates: int = 60
    max_fuzzy_alerts_per_tercero: int = 4
    max_document_frequency: int = 20
    jaro_weight: float = 0.45
    token_sort_weight: float = 0.55
    partial_token_subset_score: float = 0.91
    partial_country_boost_score: float = 0.93
    enable_partial_country_boost: bool = True
    short_name_fuzzy_threshold: float = 0.92
    source_fuzzy_thresholds: dict[str, float] = field(default_factory=lambda: {"PACO_DISC": 0.88})
    min_block_token_length: int = 3
    max_block_token_frequency: int = 750
    remove_legal_suffixes: bool = True
    allow_raw_fallback: bool = True
    engine_version: str = "matching-v1.0"

    def validate(self) -> None:
        if not 0 <= self.fuzzy_threshold <= 1:
            raise ValueError("fuzzy_threshold debe estar entre 0 y 1")
        if not 0 <= self.review_threshold <= 1:
            raise ValueError("review_threshold debe estar entre 0 y 1")
        if not 0 <= self.auto_match_threshold <= 1:
            raise ValueError("auto_match_threshold debe estar entre 0 y 1")
        if self.review_threshold > self.auto_match_threshold:
            raise ValueError("review_threshold no puede ser mayor que auto_match_threshold")
        if self.jaro_weight < 0 or self.token_sort_weight < 0:
            raise ValueError("Los pesos de similitud no pueden ser negativos")
        total_weight = self.jaro_weight + self.token_sort_weight
        if abs(total_weight - 1.0) > 0.000001:
            raise ValueError("jaro_weight + token_sort_weight debe ser 1.0")
        if self.max_candidates < 1:
            raise ValueError("max_candidates debe ser positivo")
        if self.max_fuzzy_alerts_per_tercero < 1:
            raise ValueError("max_fuzzy_alerts_per_tercero debe ser positivo")
        if self.max_document_frequency < 1:
            raise ValueError("max_document_frequency debe ser positivo")
        if not 0 <= self.short_name_fuzzy_threshold <= 1:
            raise ValueError("short_name_fuzzy_threshold debe estar entre 0 y 1")
        if not 0 <= self.partial_country_boost_score <= 1:
            raise ValueError("partial_country_boost_score debe estar entre 0 y 1")
        for source, threshold in self.source_fuzzy_thresholds.items():
            if not source:
                raise ValueError("source_fuzzy_thresholds no puede tener fuentes vacias")
            if not 0 <= threshold <= 1:
                raise ValueError(f"Umbral fuzzy invalido para {source}: {threshold}")
        if self.max_block_token_frequency < 1:
            raise ValueError("max_block_token_frequency debe ser positivo")
