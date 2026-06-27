from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = PROJECT_ROOT / "data"
REPORTS_DIR = DATA_DIR / "reports"
STATE_DIR = DATA_DIR / "state"

SOURCE_LABELS = [
    "OFAC",
    "UN",
    "EU",
    "FCPA",
    "PACO_DISC",
    "PACO_PENAL",
    "WORLD_BANK",
]


@dataclass(frozen=True)
class SourceUpdatePolicy:
    enabled: bool
    update_frequency: str
    max_staleness_hours: int
    max_volume_drop: float = 0.30


@dataclass(frozen=True)
class MonitoringConfig:
    max_processing_time_seconds: float = 900.0
    match_rate_spike_factor: float = 2.0
    quality_failure_rate_threshold: float = 0.05
    review_queue_threshold: int = 2500
    average_score_delta_threshold: float = 0.12
    sample_failure_limit: int = 20
    alert_channel: str = "CONSOLE,FILE"
    normalization_version: str = "canonical-v1.0"
    state_path: Path = STATE_DIR / "source_manifest.json"


SOURCE_POLICIES: dict[str, SourceUpdatePolicy] = {
    "OFAC": SourceUpdatePolicy(True, "daily", 48, 0.30),
    "UN": SourceUpdatePolicy(True, "weekly", 192, 0.30),
    "EU": SourceUpdatePolicy(True, "daily", 72, 0.30),
    "FCPA": SourceUpdatePolicy(True, "weekly", 192, 0.40),
    "PACO_DISC": SourceUpdatePolicy(True, "weekly", 192, 0.35),
    "PACO_PENAL": SourceUpdatePolicy(True, "weekly", 192, 0.35),
    "WORLD_BANK": SourceUpdatePolicy(True, "daily", 72, 0.30),
}
