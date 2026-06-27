"""Motor de matching masivo contra listas consolidadas."""

from .config import MatchingConfig
from .engine import run_matching

__all__ = ["MatchingConfig", "run_matching"]
