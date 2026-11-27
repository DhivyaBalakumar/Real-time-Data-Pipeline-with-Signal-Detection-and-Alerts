"""The orchestrator: wires sources → queue → join → score → alert → store.

    ┌──────────────┐  pump   ┌─────────────────┐   ┌──────┐  ┌───────┐  ┌────────┐
    │ telemetry src├────────►│                 │   │      │  │       │  │ alert  │──► sinks
    ├──────────────┤  pump   │  bounded queue  ├──►│ join ├─►│ score ├─►│ manager│
    │ carbon src   ├────────►│ (backpressure)  │   │      │  │       │  └────────┘
    └──────────────┘         └─────────────────┘   └──────┘  └───┬───┘
                                                                 ├──► SQLite (batched)
                                                                 └──► live subscribers (SSE)

* Each source runs in its own task ("pump") and pushes into one bounded
  asyncio.Queue. If the consumer falls behind, `put()` blocks and the sources
  slow down instead of memory growing without limit (backpressure).
* A single consumer owns all join/detector state, so there are no locks.
  To scale out, partition by region/workload and run one consumer per
  partition: the same model as Kafka consumer groups.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections import deque
from typing import Any

from .alerts import AlertManager, AlertSink
from .config import Config
from .detect import Scorer
from .join import CarbonJoiner
from .models import Alert, CarbonReading, ScoredEvent, TelemetryEvent
from .sources import CARBON_TYPES, TELEMETRY_TYPES, Source, build
from .store import Store

log = logging.getLogger(__name__)
_SENTINEL = object()


class Metrics:
    """Self-monitoring counters, exposed in Prometheus text format at /metrics."""

    def __init__(self) -> None:
        self.telemetry_in = 0
        self.carbon_in = 0
        self.alerts_fired = 0
        self.alerts_resolved = 0
        self.source_errors = 0
        self.process_seconds_total = 0.0
        self.last_event_lag_s = 0.0
        self.started = time.time()
        self.queue_depth = 0

    def prometheus(self) -> str:
        n = max(self.telemetry_in, 1)
        rows = [
            ("signalpipe_telemetry_events_total", "counter", self.telemetry_in),
            ("signalpipe_carbon_readings_total", "counter", self.carbon_in),
            ("signalpipe_alerts_fired_total", "counter", self.alerts_fired),
            ("signalpipe_alerts_resolved_total", "counter", self.alerts_resolved),
            ("signalpipe_queue_depth", "gauge", self.queue_depth),
            ("signalpipe_event_lag_seconds", "gauge", round(self.last_event_lag_s, 3)),
            ("signalpipe_process_seconds_avg", "gauge", self.process_seconds_total / n),
            ("signalpipe_uptime_seconds", "gauge", round(time.time() - self.started, 1)),
        ]
        return "".join(f"# TYPE {k} {t}\n{k} {v}\n" for k, t, v in rows)


class Pipeline:
    def __init__(
        self,
        config: Config | None = None,
        telemetry_sources: list[Source] | None = None,
        carbon_sources: list[Source] | None = None,
        sinks: list[AlertSink] | None = None,
        store: Store | None = None,
        flush_every_s: float = 0.5,
        flush_batch: int = 500,
    ) -> None:
        self.cfg = config or Config()
        self.telemetry_sources = telemetry_sources if telemetry_sources is not None else [
            build(s, TELEMETRY_TYPES) for s in self.cfg.telemetry_sources]
        self.carbon_sources = carbon_sources if carbon_sources is not None else [
            build(s, CARBON_TYPES) for s in self.cfg.carbon_sources]
        self.joiner = CarbonJoiner(self.cfg.join)
        self.scorer = Scorer(self.cfg.detect, self.joiner)
        self.alerts = AlertManager(self.cfg.alerts, sinks)
        self.store = store if store is not None else Store(self.cfg.storage.path)
        self.queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=self.cfg.queue_size)
        self.metrics = Metrics()
        self.flush_every_s, self.flush_batch = flush_every_s, flush_batch
        self._buffer: list[ScoredEvent] = []
        self._subscribers: set[asyncio.Queue] = set()
        self.latest: dict[str, dict[str, Any]] = {}  # workload/device -> last scored event
        self.recent_alerts: deque[dict[str, Any]] = deque(maxlen=200)
        self.carbon_latest: dict[str, dict[str, Any]] = {}

    # ------------------------------------------------------------- pub/sub for the API

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=1000)
        self._subscribers.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue) -> None:
        self._subscribers.discard(q)

    def _publish(self, kind: str, data: dict[str, Any]) -> None:
        for q in list(self._subscribers):
            with contextlib.suppress(asyncio.QueueFull):  # slow client: drop, don't block
                q.put_nowait({"type": kind, "data": data})

    # ------------------------------------------------------------- stages

    async def _pump(self, source: Source) -> None:
        try:
            async for item in source.stream():
                await self.queue.put(item)  # blocks when full -> backpressure
        except asyncio.CancelledError:
            raise
        except Exception:
            self.metrics.source_errors += 1
            log.exception("source %s crashed", getattr(source, "name", source))
        finally:
            with contextlib.suppress(Exception):
                await source.aclose()

    async def process(self, item: TelemetryEvent | CarbonReading) -> list[Alert]:
        """Handle one item. Public so tests and replays can drive it directly."""
        if isinstance(item, CarbonReading):
            self.joiner.update_carbon(item)
            self.metrics.carbon_in += 1
            info = {"region": item.region, "ts": item.ts,
                    "intensity_g_per_kwh": item.intensity_g_per_kwh, "source": item.source}
            self.carbon_latest[item.region] = info
            self._publish("carbon", info)
            return []

        started = time.perf_counter()
        enriched = self.joiner.enrich(item)
        scored = self.scorer.score(enriched)
        fired = self.alerts.evaluate(scored)

        self.metrics.telemetry_in += 1
        self.metrics.last_event_lag_s = max(0.0, time.time() - item.ts)
        payload = scored.to_dict()
        self.latest[enriched.key] = payload
        self._buffer.append(scored)
        self._publish("event", payload)

        for alert in fired:
            if alert.status == "resolved":
                self.metrics.alerts_resolved += 1
            else:
                self.metrics.alerts_fired += 1
            d = alert.to_dict()
            self.recent_alerts.appendleft(d)
            await asyncio.to_thread(self.store.insert_alert, alert)
            await self.alerts.dispatch(alert)
            self._publish("alert", d)

        if len(self._buffer) >= self.flush_batch:
            await self.flush()
        self.metrics.process_seconds_total += time.perf_counter() - started
        return fired

    async def flush(self) -> None:
        if not self._buffer:
            return
        batch, self._buffer = self._buffer, []
        await asyncio.to_thread(self.store.insert_events, batch)

    async def _consume(self) -> None:
        while True:
            item = await self.queue.get()
            self.metrics.queue_depth = self.queue.qsize()
            if item is _SENTINEL:
                break
            try:
                await self.process(item)
            except Exception:  # noqa: BLE001 - one bad event must not stop the stream
                log.exception("failed to process %r", item)

    async def _periodic(self) -> None:
        last_prune = time.monotonic()
        while True:
            await asyncio.sleep(self.flush_every_s)
            await self.flush()
            if time.monotonic() - last_prune > 300:
                await asyncio.to_thread(self.store.prune, self.cfg.storage.retention_s)
                last_prune = time.monotonic()

    # ------------------------------------------------------------- lifecycle

    async def run(self) -> None:
        """Run until the telemetry sources end (simulations) or until cancelled."""
        consumer = asyncio.create_task(self._consume(), name="consumer")
        periodic = asyncio.create_task(self._periodic(), name="flusher")
        carbon = [asyncio.create_task(self._pump(s), name=f"carbon:{s.name}")
                  for s in self.carbon_sources]
        # give carbon sources a head start so the first telemetry joins real data
        await asyncio.sleep(0)
        telemetry = [asyncio.create_task(self._pump(s), name=f"telemetry:{s.name}")
                     for s in self.telemetry_sources]
        try:
            await asyncio.gather(*telemetry)
        finally:
            for t in carbon + telemetry:
                t.cancel()
            await asyncio.gather(*carbon, *telemetry, return_exceptions=True)
            if not consumer.done():
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(self.queue.put(_SENTINEL), timeout=5)
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(consumer, timeout=30)
            periodic.cancel()
            await asyncio.gather(periodic, return_exceptions=True)
            await self.flush()
            await self.alerts.aclose()
            log.info("pipeline stopped: %d events, %d alerts fired, %d resolved",
                     self.metrics.telemetry_in, self.metrics.alerts_fired,
                     self.metrics.alerts_resolved)
