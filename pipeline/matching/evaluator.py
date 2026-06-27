from __future__ import annotations

import csv
from collections import Counter
from pathlib import Path
from typing import Any

from .models import MatchAlert


def read_ground_truth(path: Path) -> list[dict[str, str]]:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def _safe_div(num: int | float, den: int | float) -> float:
    return round(float(num) / float(den), 6) if den else 0.0


def evaluate_alerts(alerts: list[MatchAlert], ground_truth: list[dict[str, str]]) -> dict[str, Any]:
    truth_pairs = {(row["id_tercero"], row["id_registro"]) for row in ground_truth}
    predicted_pairs = {(alert.id_tercero, alert.id_registro) for alert in alerts}
    true_positive_pairs = predicted_pairs.intersection(truth_pairs)
    false_positive_pairs = predicted_pairs - truth_pairs
    false_negative_pairs = truth_pairs - predicted_pairs

    precision = _safe_div(len(true_positive_pairs), len(true_positive_pairs) + len(false_positive_pairs))
    recall = _safe_div(len(true_positive_pairs), len(true_positive_pairs) + len(false_negative_pairs))
    f1 = _safe_div(2 * precision * recall, precision + recall)

    truth_by_type: dict[str, set[tuple[str, str]]] = {}
    for row in ground_truth:
        truth_by_type.setdefault(row.get("match_type", "UNKNOWN"), set()).add((row["id_tercero"], row["id_registro"]))

    by_type: dict[str, dict[str, Any]] = {}
    for match_type, pairs in truth_by_type.items():
        tp = len(pairs.intersection(predicted_pairs))
        fn = len(pairs - predicted_pairs)
        by_type[match_type] = {
            "plantados": len(pairs),
            "detectados": tp,
            "false_negatives": fn,
            "recall": _safe_div(tp, tp + fn),
        }

    predicted_type_counts = Counter(alert.tipo_match for alert in alerts)
    return {
        "ground_truth_records": len(ground_truth),
        "predicted_alerts": len(alerts),
        "true_positives": len(true_positive_pairs),
        "false_positives": len(false_positive_pairs),
        "false_negatives": len(false_negative_pairs),
        "precision": precision,
        "recall": recall,
        "f1_score": f1,
        "by_planted_match_type": by_type,
        "predicted_type_counts": dict(predicted_type_counts),
        "false_positive_pairs_sample": [list(pair) for pair in sorted(false_positive_pairs)[:50]],
        "false_negative_pairs_sample": [list(pair) for pair in sorted(false_negative_pairs)[:50]],
    }
