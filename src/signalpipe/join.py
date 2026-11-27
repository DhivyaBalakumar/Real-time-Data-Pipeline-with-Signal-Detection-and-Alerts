"""Stream join: telemetry ⋈ carbon intensity.

The two streams tick at very different rates (GPU telemetry every few seconds,
grid intensity every 15-60 minutes), so this is an *as-of join*: each telemetry
event is matched with the most recent carbon reading for its region whose
timestamp is at or before the event's timestamp. That's the same thing
`pandas.merge_asof` or a temporal join in Flink/Kafka Streams does, done
incrementally with a small per-region history.

The join also turns power (watts) into energy and emissions:

    energy_kwh  = power_w * interval_s / 3_600_000
    emissions_g = energy_kwh * intensity_g_per_kwh
"""

from __future__ import annotations

import bisect
from collections import deque
from dataclasses import dataclass, field

from .config import JoinConfig
from .models import CarbonReading, EnrichedEvent, TelemetryEvent


@dataclass
class _RegionHistory:
    ts: deque[float] = field(default_factory=deque)
    readings: deque[CarbonReading] = field(default_factory=deque)


class CarbonJoiner:
    def __init__(self, config: JoinConfig | None = None) -> None:
        self.cfg = config or JoinConfig()
        self._history: dict[str, _RegionHistory] = {}
        self._last_seen: dict[str, float] = {}  # workload/device -> last event ts

    # ------------------------------------------------------------------ carbon side

    def update_carbon(self, reading: CarbonReading) -> None:
        h = self._history.setdefault(reading.region, _RegionHistory())
        if h.ts and reading.ts < h.ts[-1]:
            # out-of-order reading: insert in sorted position (rare, small deque)
            idx = bisect.bisect_right(list(h.ts), reading.ts)
            h.ts.insert(idx, reading.ts)
            h.readings.insert(idx, reading)
        elif h.ts and reading.ts == h.ts[-1]:
            h.readings[-1] = reading  # same period re-published (e.g. forecast -> actual)
        else:
            h.ts.append(reading.ts)
            h.readings.append(reading)
        while len(h.ts) > self.cfg.history_per_region:
            h.ts.popleft()
            h.readings.popleft()

    def lookup(self, region: str, ts: float) -> CarbonReading | None:
        """Most recent reading at or before `ts` (as-of semantics)."""
        h = self._history.get(region)
        if not h or not h.ts:
            return None
        idx = bisect.bisect_right(h.ts, ts) - 1
        if idx < 0:
            # every reading is newer than the event; the oldest one is the best guess
            return h.readings[0]
        return h.readings[idx]

    def recent_intensities(self, region: str) -> list[float]:
        h = self._history.get(region)
        return [r.intensity_g_per_kwh for r in h.readings] if h else []

    # ------------------------------------------------------------------ telemetry side

    def enrich(self, event: TelemetryEvent) -> EnrichedEvent:
        reading = self.lookup(event.region, event.ts)
        if reading is None:
            intensity, age, stale = self.cfg.default_intensity_g_per_kwh, float("inf"), True
        else:
            intensity = reading.intensity_g_per_kwh
            age = max(0.0, event.ts - reading.ts)
            stale = age > self.cfg.max_carbon_staleness_s

        key = f"{event.workload_id}/{event.device}"
        prev = self._last_seen.get(key)
        if prev is None or event.ts <= prev:
            interval = 0.0  # first sample (or duplicate): no elapsed time to bill
        else:
            interval = min(event.ts - prev, self.cfg.max_interval_s)
        if prev is None or event.ts > prev:
            self._last_seen[key] = event.ts

        energy_kwh = event.power_watts * interval / 3_600_000
        return EnrichedEvent(
            telemetry=event,
            intensity_g_per_kwh=intensity,
            carbon_age_s=age,
            carbon_stale=stale,
            interval_s=interval,
            energy_kwh=energy_kwh,
            emissions_g=energy_kwh * intensity,
            emissions_rate_g_per_h=event.power_watts / 1000 * intensity,
        )
