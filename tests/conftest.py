from __future__ import annotations

import pytest

from signalpipe.models import CarbonReading, TelemetryEvent


def make_event(ts: float, power: float = 200.0, util: float = 70.0, temp: float | None = 60.0,
               workload: str = "job-a", device: str = "gpu0", region: str = "GB"
               ) -> TelemetryEvent:
    return TelemetryEvent(ts=ts, workload_id=workload, host="node-1", region=region,
                          device=device, utilization_pct=util, power_watts=power,
                          memory_used_pct=50.0, temperature_c=temp, source="test")


def make_carbon(ts: float, value: float, region: str = "GB") -> CarbonReading:
    return CarbonReading(ts=ts, region=region, intensity_g_per_kwh=value, source="test")


@pytest.fixture
def event_factory():
    return make_event


@pytest.fixture
def carbon_factory():
    return make_carbon
