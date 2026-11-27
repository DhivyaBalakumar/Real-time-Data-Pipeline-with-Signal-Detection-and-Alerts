"""signalpipe: real-time GPU/CPU telemetry x grid-carbon pipeline with signal detection."""

from .config import Config
from .models import Alert, CarbonReading, EnrichedEvent, ScoredEvent, Severity, TelemetryEvent
from .pipeline import Pipeline

__version__ = "1.0.0"
__all__ = ["Alert", "CarbonReading", "Config", "EnrichedEvent", "Pipeline", "ScoredEvent",
           "Severity", "TelemetryEvent"]
