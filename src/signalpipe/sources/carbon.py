"""Grid carbon-intensity sources.

UKCarbonIntensitySource  - National Grid ESO's free public API (no key needed).
ElectricityMapsSource    - Electricity Maps API, global coverage (needs a token).
SimulatedCarbonSource    - a daily curve with a solar dip and evening peak.

All of them emit CarbonReading(region=...), where `region` is the same string the
telemetry events carry. That shared key is what the join stage matches on.
"""

from __future__ import annotations

import asyncio
import math
import random
import time
from collections.abc import AsyncIterator, Iterable
from datetime import datetime

import httpx

from ..models import CarbonReading
from .base import PollingSource, Source


def _parse_iso(ts: str) -> float:
    # API timestamps look like "2026-11-27T10:30Z" or "...T10:30:00.000Z"
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()


class UKCarbonIntensitySource(PollingSource[CarbonReading]):
    """https://carbonintensity.org.uk - half-hourly GB intensity.

    `regionid` (1-17) selects a GB region; omit it for the national figure.
    `actual` is filled in after the half hour ends, so we fall back to the
    forecast for the current period.
    """

    name = "uk-carbon-intensity"
    BASE = "https://api.carbonintensity.org.uk"

    def __init__(
        self,
        region: str = "GB",
        regionid: int | None = None,
        interval_s: float = 900.0,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        super().__init__(interval_s, client)
        self.region = region
        self.regionid = regionid

    async def poll(self) -> Iterable[CarbonReading]:
        path = f"/regional/regionid/{self.regionid}" if self.regionid else "/intensity"
        resp = await self.client.get(self.BASE + path, headers={"Accept": "application/json"})
        resp.raise_for_status()
        body = resp.json()
        if self.regionid:
            period = body["data"][0]["data"][0]
        else:
            period = body["data"][0]
        intensity = period["intensity"]
        actual = intensity.get("actual")
        value = actual if actual is not None else intensity["forecast"]
        return [
            CarbonReading(
                ts=_parse_iso(period["from"]), region=self.region,
                intensity_g_per_kwh=float(value), source=self.name,
                is_forecast=actual is None,
            )
        ]


class ElectricityMapsSource(PollingSource[CarbonReading]):
    """https://api.electricitymap.org - latest intensity for one zone (e.g. "IN-SO", "DE")."""

    name = "electricity-maps"
    BASE = "https://api.electricitymap.org/v3"

    def __init__(
        self,
        zone: str,
        token: str,
        region: str | None = None,
        interval_s: float = 900.0,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        super().__init__(interval_s, client)
        if not token:
            raise ValueError("ElectricityMapsSource needs a token (set ELECTRICITYMAPS_TOKEN)")
        self.zone = zone
        self.region = region or zone
        self.token = token

    async def poll(self) -> Iterable[CarbonReading]:
        resp = await self.client.get(
            f"{self.BASE}/carbon-intensity/latest",
            params={"zone": self.zone},
            headers={"auth-token": self.token},
        )
        resp.raise_for_status()
        body = resp.json()
        return [
            CarbonReading(
                ts=_parse_iso(body["datetime"]), region=self.region,
                intensity_g_per_kwh=float(body["carbonIntensity"]), source=self.name,
                is_forecast=bool(body.get("isEstimated", False)),
            )
        ]


class SimulatedCarbonSource(Source[CarbonReading]):
    """Daily intensity curves per region: cleaner midday (solar), dirtier evenings."""

    name = "simulated-carbon"

    # (mean g/kWh, daily swing) - rough real-world ballparks
    PROFILES = {"GB": (180.0, 90.0), "DE": (380.0, 120.0), "IN-SO": (620.0, 110.0),
                "FR": (55.0, 20.0)}

    def __init__(
        self,
        regions: list[str] | None = None,
        interval_s: float = 300.0,
        speed: float = 1.0,
        seed: int | None = 7,
        start_ts: float | None = None,
        max_events: int | None = None,
    ) -> None:
        self.regions = regions or list(self.PROFILES)
        self.interval_s = interval_s
        self.speed = speed
        self.rng = random.Random(seed)
        self.start_ts = start_ts if start_ts is not None else time.time()
        self.max_events = max_events

    def value_at(self, region: str, ts: float) -> float:
        mean, swing = self.PROFILES.get(region, (400.0, 100.0))
        hour = (ts % 86400) / 3600
        # peak around 19:00, trough around 13:00
        curve = math.cos((hour - 19) / 24 * 2 * math.pi)
        return max(5.0, mean + swing * curve + self.rng.gauss(0, swing * 0.05))

    async def stream(self) -> AsyncIterator[CarbonReading]:
        tick, emitted = 0, 0
        while True:
            ts = self.start_ts + tick * self.interval_s
            for region in self.regions:
                yield CarbonReading(ts=ts, region=region,
                                    intensity_g_per_kwh=round(self.value_at(region, ts), 1),
                                    source=self.name)
                emitted += 1
                if self.max_events and emitted >= self.max_events:
                    return
            tick += 1
            await asyncio.sleep(self.interval_s / self.speed)
