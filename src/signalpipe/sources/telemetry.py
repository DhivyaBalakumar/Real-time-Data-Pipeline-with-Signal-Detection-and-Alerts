"""GPU/CPU telemetry sources.

PrometheusDCGMSource  - the production path. NVIDIA's DCGM exporter publishes per-GPU
                        metrics to Prometheus; we query Prometheus' HTTP API.
LocalHostSource       - reads this machine directly (psutil for CPU, NVML for GPUs
                        when the `pynvml` package and a driver are present).
SimulatedTelemetrySource - a fleet of fake workloads with realistic noise and
                        scripted incidents, so the whole pipeline runs anywhere.
"""

from __future__ import annotations

import asyncio
import math
import random
import socket
import time
from collections.abc import AsyncIterator, Iterable
from dataclasses import dataclass, field
from typing import Any

import httpx

from ..models import TelemetryEvent
from .base import PollingSource, Source

# --------------------------------------------------------------------------- Prometheus


class PrometheusDCGMSource(PollingSource[TelemetryEvent]):
    """Query DCGM exporter metrics through the Prometheus HTTP API.

    One instant query per metric, then the series are joined on (host, gpu) so
    each GPU becomes one TelemetryEvent. The workload is read from a label
    (Kubernetes pod by default) so GPU usage is attributed to a job, not a card.
    """

    name = "prometheus-dcgm"

    METRICS = {
        "utilization_pct": "DCGM_FI_DEV_GPU_UTIL",
        "power_watts": "DCGM_FI_DEV_POWER_USAGE",
        "temperature_c": "DCGM_FI_DEV_GPU_TEMP",
        "fb_used": "DCGM_FI_DEV_FB_USED",
        "fb_free": "DCGM_FI_DEV_FB_FREE",
    }

    def __init__(
        self,
        url: str,
        region: str,
        interval_s: float = 15.0,
        workload_label: str = "pod",
        host_label: str = "Hostname",
        gpu_label: str = "gpu",
        region_label: str | None = None,
        client: httpx.AsyncClient | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(interval_s, client)
        self.url = url.rstrip("/")
        self.region = region
        self.workload_label = workload_label
        self.host_label = host_label
        self.gpu_label = gpu_label
        self.region_label = region_label
        self.headers = headers or {}

    async def _query(self, promql: str) -> list[dict[str, Any]]:
        resp = await self.client.get(
            f"{self.url}/api/v1/query", params={"query": promql}, headers=self.headers
        )
        resp.raise_for_status()
        body = resp.json()
        if body.get("status") != "success":
            raise RuntimeError(f"prometheus error: {body.get('error', body)}")
        return body["data"]["result"]

    async def poll(self) -> Iterable[TelemetryEvent]:
        results = await asyncio.gather(*(self._query(m) for m in self.METRICS.values()))
        rows: dict[tuple[str, str], dict[str, Any]] = {}
        for field_name, series_list in zip(self.METRICS, results, strict=True):
            for series in series_list:
                labels = series["metric"]
                key = (labels.get(self.host_label, "unknown"), labels.get(self.gpu_label, "0"))
                row = rows.setdefault(key, {"labels": labels, "ts": float(series["value"][0])})
                row[field_name] = float(series["value"][1])

        events = []
        for (host, gpu), row in rows.items():
            if "power_watts" not in row or "utilization_pct" not in row:
                continue  # incomplete scrape; skip rather than guess
            labels = row["labels"]
            used, free = row.get("fb_used", 0.0), row.get("fb_free", 0.0)
            events.append(
                TelemetryEvent(
                    ts=row["ts"],
                    workload_id=labels.get(self.workload_label) or f"{host}-gpu{gpu}-idle",
                    host=host,
                    region=labels.get(self.region_label, self.region) if self.region_label
                    else self.region,
                    device=f"gpu{gpu}",
                    utilization_pct=row["utilization_pct"],
                    power_watts=row["power_watts"],
                    memory_used_pct=100.0 * used / (used + free) if used + free else 0.0,
                    temperature_c=row.get("temperature_c"),
                    source=self.name,
                )
            )
        return events


# --------------------------------------------------------------------------- local host


class LocalHostSource(Source[TelemetryEvent]):
    """Sample the machine the pipeline runs on.

    CPUs don't report wattage portably, so CPU power is estimated with the
    standard linear model: idle + (tdp - idle) * utilisation.
    """

    name = "localhost"

    def __init__(
        self,
        region: str,
        workload_id: str | None = None,
        interval_s: float = 5.0,
        cpu_tdp_watts: float = 65.0,
        cpu_idle_watts: float = 10.0,
    ) -> None:
        import psutil  # local import: optional dependency for other sources

        self.psutil = psutil
        self.region = region
        self.host = socket.gethostname()
        self.workload_id = workload_id or self.host
        self.interval_s = interval_s
        self.tdp, self.idle = cpu_tdp_watts, cpu_idle_watts
        self.nvml = self._init_nvml()
        psutil.cpu_percent(None)  # first call primes the counter

    @staticmethod
    def _init_nvml() -> Any:
        try:
            import pynvml  # type: ignore[import-not-found]

            pynvml.nvmlInit()
            return pynvml
        except Exception:  # noqa: BLE001 - no GPU / no driver is a normal case
            return None

    def sample(self) -> list[TelemetryEvent]:
        now = time.time()
        util = self.psutil.cpu_percent(None)
        temp = None
        try:
            temps = self.psutil.sensors_temperatures() or {}
            readings = [t.current for group in temps.values() for t in group]
            temp = max(readings) if readings else None
        except (AttributeError, OSError):
            pass
        events = [
            TelemetryEvent(
                ts=now, workload_id=self.workload_id, host=self.host, region=self.region,
                device="cpu", utilization_pct=util,
                power_watts=self.idle + (self.tdp - self.idle) * util / 100.0,
                memory_used_pct=self.psutil.virtual_memory().percent,
                temperature_c=temp, source=self.name,
            )
        ]
        if self.nvml:
            nv = self.nvml
            for i in range(nv.nvmlDeviceGetCount()):
                h = nv.nvmlDeviceGetHandleByIndex(i)
                mem = nv.nvmlDeviceGetMemoryInfo(h)
                events.append(
                    TelemetryEvent(
                        ts=now, workload_id=self.workload_id, host=self.host,
                        region=self.region, device=f"gpu{i}",
                        utilization_pct=float(nv.nvmlDeviceGetUtilizationRates(h).gpu),
                        power_watts=nv.nvmlDeviceGetPowerUsage(h) / 1000.0,  # mW -> W
                        memory_used_pct=100.0 * mem.used / mem.total,
                        temperature_c=float(nv.nvmlDeviceGetTemperature(h, 0)),
                        source=self.name,
                    )
                )
        return events

    async def stream(self) -> AsyncIterator[TelemetryEvent]:
        while True:
            for event in await asyncio.to_thread(self.sample):
                yield event
            await asyncio.sleep(self.interval_s)


# --------------------------------------------------------------------------- simulator


@dataclass
class Incident:
    """A scripted anomaly applied to one workload for a window of sim time."""

    workload_id: str
    kind: str  # "power_spike" | "idle_burn" | "thermal" | "drift"
    start_s: float  # seconds after simulation start
    duration_s: float


@dataclass
class _SimWorkload:
    workload_id: str
    host: str
    region: str
    device: str
    base_util: float
    busy_power: float
    idle_power: float
    rng: random.Random = field(repr=False, default_factory=random.Random)
    phase: float = 0.0


class SimulatedTelemetrySource(Source[TelemetryEvent]):
    """A small fleet of GPU/CPU workloads with scripted incidents.

    `speed` compresses time: at speed=60 each real second advances the
    simulation by a minute, which makes daily carbon cycles visible in a demo.
    """

    name = "simulated-telemetry"

    DEFAULT_FLEET = [
        ("train-llm-7b", "gpu-node-1", "GB", "gpu0", 92, 380, 70),
        ("train-llm-7b", "gpu-node-1", "GB", "gpu1", 90, 375, 70),
        ("inference-api", "gpu-node-2", "GB", "gpu0", 55, 220, 60),
        ("batch-embeddings", "gpu-node-3", "IN-SO", "gpu0", 75, 290, 65),
        ("etl-nightly", "cpu-node-1", "IN-SO", "cpu", 60, 140, 25),
        ("notebook-research", "gpu-node-4", "DE", "gpu0", 30, 180, 55),
    ]

    DEFAULT_INCIDENTS = [
        Incident("inference-api", "power_spike", 240, 90),
        Incident("notebook-research", "idle_burn", 420, 240),
        Incident("batch-embeddings", "thermal", 700, 120),
        Incident("etl-nightly", "drift", 900, 900),
    ]

    def __init__(
        self,
        interval_s: float = 5.0,
        speed: float = 1.0,
        seed: int | None = 42,
        fleet: list[dict[str, Any]] | None = None,
        incidents: list[dict[str, Any]] | None = None,
        start_ts: float | None = None,
        max_events: int | None = None,
    ) -> None:
        self.interval_s = interval_s
        self.speed = speed
        self.rng = random.Random(seed)
        self.start_ts = start_ts if start_ts is not None else time.time()
        self.max_events = max_events
        rows = fleet or [
            dict(zip(("workload_id", "host", "region", "device", "base_util",
                      "busy_power", "idle_power"), r, strict=True))
            for r in self.DEFAULT_FLEET
        ]
        self.workloads = [
            _SimWorkload(**r, rng=random.Random(self.rng.random()), phase=self.rng.random() * 6.28)
            for r in rows
        ]
        self.incidents = (
            [Incident(**i) for i in incidents] if incidents is not None
            else list(self.DEFAULT_INCIDENTS)
        )

    def _active(self, workload_id: str, t: float) -> set[str]:
        return {
            i.kind for i in self.incidents
            if i.workload_id == workload_id and i.start_s <= t < i.start_s + i.duration_s
        }

    def _sample(self, w: _SimWorkload, sim_t: float) -> TelemetryEvent:
        rng = w.rng
        # normal behaviour: slow wobble + noise around the workload's base load
        util = w.base_util + 6 * math.sin(sim_t / 300 + w.phase) + rng.gauss(0, 3)
        temp = 45 + 0.35 * util + rng.gauss(0, 1.5)
        active = self._active(w.workload_id, sim_t)
        drift_extra = 0.0
        if "drift" in active:
            inc = next(i for i in self.incidents
                       if i.workload_id == w.workload_id and i.kind == "drift")
            drift_extra = 0.9 * (sim_t - inc.start_s) / inc.duration_s  # up to +90%
        if "idle_burn" in active:
            util = rng.uniform(1, 6)  # the job stopped doing work...
        util = max(0.0, min(100.0, util))
        power = w.idle_power + (w.busy_power - w.idle_power) * util / 100
        power += rng.gauss(0, w.busy_power * 0.02)
        if "idle_burn" in active:
            power = w.busy_power * rng.uniform(0.8, 0.95)  # ...but the card is still pinned
        if "power_spike" in active:
            power *= rng.uniform(1.6, 1.9)
        if "thermal" in active:
            temp = rng.uniform(88, 95)
        power *= 1 + drift_extra
        return TelemetryEvent(
            ts=self.start_ts + sim_t, workload_id=w.workload_id, host=w.host,
            region=w.region, device=w.device, utilization_pct=round(util, 2),
            power_watts=round(max(power, 0.0), 2),
            memory_used_pct=round(min(100.0, 40 + util * 0.5 + rng.gauss(0, 2)), 2),
            temperature_c=round(temp, 1), source=self.name,
        )

    async def stream(self) -> AsyncIterator[TelemetryEvent]:
        tick, emitted = 0, 0
        while True:
            sim_t = tick * self.interval_s
            for w in self.workloads:
                yield self._sample(w, sim_t)
                emitted += 1
                if self.max_events and emitted >= self.max_events:
                    return
            tick += 1
            await asyncio.sleep(self.interval_s / self.speed)
