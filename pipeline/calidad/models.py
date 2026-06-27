from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


SEVERITY_ORDER = {"INFO": 0, "WARNING": 1, "ERROR": 2, "CRITICAL": 3}


@dataclass(frozen=True)
class QualityResult:
    rule_id: str
    rule_name: str
    description: str
    severity: str
    status: str
    source: str
    records_evaluated: int
    failed_records: int
    failure_rate: float
    execution_id: str
    execution_timestamp: str
    sample_failures: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class OperationalAlert:
    alert_id: str
    name: str
    description: str
    metric: str
    threshold: Any
    observed_value: Any
    severity: str
    channel: str
    status: str
    execution_id: str
    timestamp: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def max_severity(results: list[QualityResult]) -> str:
    if not results:
        return "INFO"
    return max((result.severity for result in results), key=lambda item: SEVERITY_ORDER.get(item, 0))


def quality_global_status(results: list[QualityResult]) -> str:
    failed = [result for result in results if result.status == "FAILED"]
    if any(result.severity == "CRITICAL" for result in failed):
        return "FAILED"
    if failed or any(result.status == "WARNING" for result in results):
        return "SUCCESS_WITH_WARNINGS"
    return "SUCCESS"
