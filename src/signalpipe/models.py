"""Core data contracts that flow through the pipeline.

Every stage takes one of these in and hands the next one out, so each stage can
be tested on its own:

    TelemetryEvent ─┐
                    ├─► join ─► EnrichedEvent ─► detect ─► ScoredEvent ─► alerts ─► Alert
    CarbonReading ──┘
"""

from __future__ import annotations

import uuid
from dataclasses import asdict, dataclass, field
from enum import IntEnum
from typing import Any

# When two signals are equally strong, the more specific diagnosis wins the title
# ("idle burn" says more than "power spike" about what is actually wrong).
SPECIFICITY = {"idle_burn": 5, "thermal": 4, "drift": 3, "power_spike": 2, "carbon_hotspot": 1}


def rank_signals(signals: list[Signal]) -> list[Signal]:
    """Active signals, strongest first, ties broken by specificity."""
    active = [s for s in signals if s.strength > 0]
    return sorted(active, key=lambda s: (round(s.strength, 3), SPECIFICITY.get(s.name, 0)),
                  reverse=True)


class Severity(IntEnum):
    """Ordered so that comparisons (`sev >= Severity.HIGH`) read naturally."""

    NONE = 0
    LOW = 1
    MEDIUM = 2
    HIGH = 3
    CRITICAL = 4

    @classmethod
    def from_score(cls, score: float, thresholds: dict[str, float]) -> Severity:
        if score >= thresholds["critical"]:
            return cls.CRITICAL
        if score >= thresholds["high"]:
            return cls.HIGH
        if score >= thresholds["medium"]:
            return cls.MEDIUM
        if score >= thresholds["low"]:
            return cls.LOW
        return cls.NONE


@dataclass(frozen=True, slots=True)
class TelemetryEvent:
    """One sample of resource usage for one workload on one device."""

    ts: float  # unix seconds (event time, not arrival time)
    workload_id: str  # job / pod / process the device is working for
    host: str
    region: str  # used to look up the grid's carbon intensity
    device: str  # e.g. "gpu0", "cpu"
    utilization_pct: float  # 0-100
    power_watts: float
    memory_used_pct: float = 0.0
    temperature_c: float | None = None
    source: str = "unknown"


@dataclass(frozen=True, slots=True)
class CarbonReading:
    """Grid carbon intensity for a region at a point in time."""

    ts: float
    region: str
    intensity_g_per_kwh: float  # grams of CO2-equivalent per kWh consumed
    source: str = "unknown"
    is_forecast: bool = False


@dataclass(slots=True)
class EnrichedEvent:
    """A telemetry sample after it has been joined with carbon data."""

    telemetry: TelemetryEvent
    intensity_g_per_kwh: float
    carbon_age_s: float  # how old the carbon reading was at join time
    carbon_stale: bool  # True if we fell back to a default/old value
    interval_s: float  # time since this workload's previous sample
    energy_kwh: float  # energy used during that interval
    emissions_g: float  # CO2e emitted during that interval
    emissions_rate_g_per_h: float  # instantaneous carbon "burn rate"

    @property
    def key(self) -> str:
        t = self.telemetry
        return f"{t.workload_id}/{t.device}"


@dataclass(slots=True)
class Signal:
    """Output of one detector: how strongly a pattern is present (0..1)."""

    name: str
    strength: float  # 0 = not present, 1 = maximally present
    value: float  # the raw number the detector looked at
    detail: str = ""


@dataclass(slots=True)
class ScoredEvent:
    event: EnrichedEvent
    signals: list[Signal]
    score: float  # 0-100 composite
    severity: Severity

    @property
    def top_signal(self) -> Signal | None:
        ranked = rank_signals(self.signals)
        return ranked[0] if ranked else None

    def to_dict(self) -> dict[str, Any]:
        t = self.event.telemetry
        return {
            "ts": t.ts,
            "workload_id": t.workload_id,
            "device": t.device,
            "host": t.host,
            "region": t.region,
            "utilization_pct": round(t.utilization_pct, 2),
            "power_watts": round(t.power_watts, 2),
            "memory_used_pct": round(t.memory_used_pct, 2),
            "temperature_c": t.temperature_c,
            "intensity_g_per_kwh": round(self.event.intensity_g_per_kwh, 1),
            "carbon_stale": self.event.carbon_stale,
            "emissions_g": round(self.event.emissions_g, 4),
            "emissions_rate_g_per_h": round(self.event.emissions_rate_g_per_h, 2),
            "score": round(self.score, 1),
            "severity": self.severity.name,
            "signals": [asdict(s) for s in self.signals if s.strength > 0],
        }


@dataclass(slots=True)
class Alert:
    workload_id: str
    device: str
    severity: Severity
    score: float
    title: str
    signals: list[Signal]
    ts: float
    status: str = "firing"  # "firing" | "resolved"
    id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    context: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "ts": self.ts,
            "status": self.status,
            "workload_id": self.workload_id,
            "device": self.device,
            "severity": self.severity.name,
            "score": round(self.score, 1),
            "title": self.title,
            "signals": [asdict(s) for s in self.signals],
            "context": self.context,
        }
