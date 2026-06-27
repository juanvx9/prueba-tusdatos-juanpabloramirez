from __future__ import annotations

import json
import uuid
from pathlib import Path
from typing import Any


def generate_new_match_events(
    *,
    current_alerts: list[dict[str, str]],
    previous_state: dict[str, Any],
    execution_id: str,
    detected_at: str,
) -> list[dict[str, Any]]:
    previous_alerted = set(previous_state.get("alerted_third_parties", [])) if isinstance(previous_state, dict) else set()
    events: list[dict[str, Any]] = []
    emitted_thirds: set[str] = set()
    for alert in current_alerts:
        id_tercero = alert.get("id_tercero")
        if not id_tercero or id_tercero in previous_alerted or id_tercero in emitted_thirds:
            continue
        event_key = "|".join(
            [
                execution_id,
                id_tercero,
                alert.get("id_registro", ""),
                alert.get("fuente", ""),
                alert.get("tipo_match", ""),
            ]
        )
        events.append(
            {
                "event_type": "THIRD_PARTY_NEW_MATCH",
                "event_id": str(uuid.uuid5(uuid.NAMESPACE_URL, event_key)),
                "execution_id": execution_id,
                "id_tercero": id_tercero,
                "id_registro": alert.get("id_registro"),
                "fuente": alert.get("fuente"),
                "tipo_match": alert.get("tipo_match"),
                "score_similitud": float(alert.get("score_similitud") or 0.0),
                "previous_status": "CLEAN",
                "current_status": "MATCHED",
                "detected_at": detected_at,
                "channel": "FILE",
            }
        )
        emitted_thirds.add(id_tercero)
    return events


def write_jsonl(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False) + "\n")


class WebhookNotificationChannel:
    def send(self, event: dict[str, Any]) -> None:
        raise NotImplementedError("Stub local: no se envian webhooks reales en esta prueba.")


class EmailNotificationChannel:
    def send(self, event: dict[str, Any]) -> None:
        raise NotImplementedError("Stub local: no se envian correos reales en esta prueba.")
