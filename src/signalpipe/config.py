"""Configuration: YAML file + environment variable substitution.

Secrets never live in the YAML. Write `${ELECTRICITYMAPS_TOKEN}` and the value is
read from the environment at load time.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

_ENV_PATTERN = re.compile(r"\$\{([A-Z0-9_]+)(?::-([^}]*))?\}")


def _expand_env(value: Any) -> Any:
    """Recursively replace ${VAR} or ${VAR:-default} in strings."""
    if isinstance(value, str):
        return _ENV_PATTERN.sub(lambda m: os.environ.get(m.group(1), m.group(2) or ""), value)
    if isinstance(value, dict):
        return {k: _expand_env(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_expand_env(v) for v in value]
    return value


@dataclass
class JoinConfig:
    max_carbon_staleness_s: float = 3600.0  # older than this => flagged stale
    default_intensity_g_per_kwh: float = 450.0  # used before any reading arrives
    max_interval_s: float = 60.0  # cap dt so a gap doesn't create a fake energy spike
    history_per_region: int = 256


@dataclass
class DetectConfig:
    ewma_alpha: float = 0.1  # smoothing for the per-workload baseline
    warmup_samples: int = 20  # no z-score alerts until the baseline has settled
    zscore_threshold: float = 3.0  # |z| at which a spike starts to count
    idle_util_pct: float = 15.0  # below this utilisation the device is "idle"
    idle_power_ratio: float = 0.6  # ...but drawing >= 60% of its typical busy power
    thermal_limit_c: float = 85.0
    carbon_high_percentile: float = 0.8  # region's dirtiest 20% of recent readings
    carbon_min_power_watts: float = 150.0  # only flag workloads big enough to matter
    carbon_min_history: int = 12  # readings needed before "dirtiest part of range" means much
    drift_reference_samples: int = 60  # samples before drift is evaluated
    drift_fast_alpha: float = 0.05  # ~20-sample memory: "recent" power
    drift_slow_alpha: float = 0.002  # ~500-sample memory: "long-run" power
    drift_min_rise: float = 0.15  # fast/slow - 1 at which drift starts to count
    drift_full_rise: float = 0.40  # ...and at which it counts fully
    weights: dict[str, float] = field(
        default_factory=lambda: {
            "power_spike": 0.9,
            "idle_burn": 0.85,
            "thermal": 0.8,
            "carbon_hotspot": 0.6,
            "drift": 0.7,
        }
    )
    severity_thresholds: dict[str, float] = field(
        default_factory=lambda: {"low": 25.0, "medium": 45.0, "high": 65.0, "critical": 85.0}
    )


@dataclass
class AlertConfig:
    min_severity: str = "MEDIUM"  # don't alert below this
    debounce_events: int = 3  # need N consecutive bad samples before firing
    resolve_events: int = 5  # need N consecutive good samples before resolving
    cooldown_s: float = 600.0  # don't re-fire the same alert within this window
    sinks: list[dict[str, Any]] = field(default_factory=lambda: [{"type": "console"}])


@dataclass
class StorageConfig:
    path: str = "data/signalpipe.db"
    retention_s: float = 86400.0


@dataclass
class ApiConfig:
    enabled: bool = True
    host: str = "0.0.0.0"
    port: int = 8000


@dataclass
class Config:
    telemetry_sources: list[dict[str, Any]] = field(
        default_factory=lambda: [{"type": "simulated"}]
    )
    carbon_sources: list[dict[str, Any]] = field(default_factory=lambda: [{"type": "simulated"}])
    queue_size: int = 10_000
    join: JoinConfig = field(default_factory=JoinConfig)
    detect: DetectConfig = field(default_factory=DetectConfig)
    alerts: AlertConfig = field(default_factory=AlertConfig)
    storage: StorageConfig = field(default_factory=StorageConfig)
    api: ApiConfig = field(default_factory=ApiConfig)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> Config:
        raw = _expand_env(raw or {})
        cfg = cls()
        for key in ("telemetry_sources", "carbon_sources", "queue_size"):
            if key in raw:
                setattr(cfg, key, raw[key])
        sections = {
            "join": JoinConfig,
            "detect": DetectConfig,
            "alerts": AlertConfig,
            "storage": StorageConfig,
            "api": ApiConfig,
        }
        for name, klass in sections.items():
            if name in raw:
                current = getattr(cfg, name)
                merged = {**current.__dict__, **raw[name]}
                if name == "detect":
                    # merge nested dicts instead of replacing them wholesale
                    for nested in ("weights", "severity_thresholds"):
                        merged[nested] = {**getattr(current, nested), **raw[name].get(nested, {})}
                setattr(cfg, name, klass(**merged))
        return cfg

    @classmethod
    def load(cls, path: str | Path | None) -> Config:
        if path is None:
            return cls()
        with open(path, encoding="utf-8") as fh:
            return cls.from_dict(yaml.safe_load(fh))
