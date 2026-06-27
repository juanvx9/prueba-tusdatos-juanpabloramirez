from __future__ import annotations

import json
from pathlib import Path
from typing import Any


def detect_record_changes(
    *,
    previous_records: dict[str, dict[str, Any]],
    current_records: list[dict[str, Any]],
    execution_id: str,
    detected_at: str,
) -> list[dict[str, Any]]:
    current_by_id = {str(record["id_registro"]): record for record in current_records if record.get("id_registro")}
    previous_ids = set(previous_records)
    current_ids = set(current_by_id)
    rows: list[dict[str, Any]] = []
    for record_id in sorted(current_ids - previous_ids):
        record = current_by_id[record_id]
        rows.append(
            {
                "fuente": record.get("fuente"),
                "id_registro": record_id,
                "id_registro_original": record.get("source_record_id"),
                "change_type": "NEW",
                "previous_hash": None,
                "current_hash": record.get("hash_contenido"),
                "detected_at": detected_at,
                "execution_id": execution_id,
            }
        )
    for record_id in sorted(current_ids & previous_ids):
        record = current_by_id[record_id]
        previous_hash = previous_records[record_id].get("hash_contenido")
        current_hash = record.get("hash_contenido")
        change_type = "UNCHANGED" if previous_hash == current_hash else "UPDATED"
        rows.append(
            {
                "fuente": record.get("fuente"),
                "id_registro": record_id,
                "id_registro_original": record.get("source_record_id"),
                "change_type": change_type,
                "previous_hash": previous_hash,
                "current_hash": current_hash,
                "detected_at": detected_at,
                "execution_id": execution_id,
            }
        )
    for record_id in sorted(previous_ids - current_ids):
        previous = previous_records[record_id]
        rows.append(
            {
                "fuente": previous.get("fuente"),
                "id_registro": record_id,
                "id_registro_original": previous.get("source_record_id"),
                "change_type": "REMOVED",
                "previous_hash": previous.get("hash_contenido"),
                "current_hash": None,
                "detected_at": detected_at,
                "execution_id": execution_id,
            }
        )
    return rows


def summarize_changes(changes: list[dict[str, Any]]) -> dict[str, Any]:
    counts: dict[str, int] = {"NEW": 0, "UPDATED": 0, "UNCHANGED": 0, "REMOVED": 0}
    by_source: dict[str, dict[str, int]] = {}
    for row in changes:
        change_type = row["change_type"]
        source = row.get("fuente") or "UNKNOWN"
        counts[change_type] = counts.get(change_type, 0) + 1
        by_source.setdefault(source, {"NEW": 0, "UPDATED": 0, "UNCHANGED": 0, "REMOVED": 0})
        by_source[source][change_type] += 1
    return {"counts": counts, "by_source": by_source}


def incremental_matching_plan(changes: list[dict[str, Any]], *, matching_engine_version_changed: bool = False) -> dict[str, Any]:
    changed_ids = [row["id_registro"] for row in changes if row["change_type"] in {"NEW", "UPDATED"}]
    removed_ids = [row["id_registro"] for row in changes if row["change_type"] == "REMOVED"]
    return {
        "strategy": "FULL_REPROCESS_REQUIRED" if matching_engine_version_changed else "INCREMENTAL_ELIGIBLE",
        "matching_engine_version_changed": matching_engine_version_changed,
        "records_to_match": changed_ids,
        "records_to_match_count": len(changed_ids),
        "records_to_inactivate": removed_ids,
        "records_to_inactivate_count": len(removed_ids),
        "full_reprocess_reasons": ["matching_engine_version_changed"] if matching_engine_version_changed else [],
    }


def write_change_report(path: Path, changes: list[dict[str, Any]], plan: dict[str, Any]) -> dict[str, Any]:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {"summary": summarize_changes(changes), "incremental_matching_plan": plan, "changes": changes}
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return payload
