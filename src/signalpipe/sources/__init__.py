"""Source registry: maps the `type:` field in config.yaml to a class."""

from __future__ import annotations

from typing import Any

from .base import PollingSource, Source
from .carbon import ElectricityMapsSource, SimulatedCarbonSource, UKCarbonIntensitySource
from .telemetry import LocalHostSource, PrometheusDCGMSource, SimulatedTelemetrySource

TELEMETRY_TYPES: dict[str, type[Source]] = {
    "simulated": SimulatedTelemetrySource,
    "prometheus_dcgm": PrometheusDCGMSource,
    "localhost": LocalHostSource,
}

CARBON_TYPES: dict[str, type[Source]] = {
    "simulated": SimulatedCarbonSource,
    "uk_carbon_intensity": UKCarbonIntensitySource,
    "electricity_maps": ElectricityMapsSource,
}


def build(spec: dict[str, Any], registry: dict[str, type[Source]]) -> Source:
    spec = dict(spec)
    kind = spec.pop("type")
    try:
        klass = registry[kind]
    except KeyError as exc:
        raise ValueError(f"unknown source type {kind!r}; choose from {sorted(registry)}") from exc
    return klass(**spec)


__all__ = [
    "CARBON_TYPES", "TELEMETRY_TYPES", "ElectricityMapsSource", "LocalHostSource",
    "PollingSource", "PrometheusDCGMSource", "SimulatedCarbonSource",
    "SimulatedTelemetrySource", "Source", "UKCarbonIntensitySource", "build",
]
