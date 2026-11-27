"""Turning scores into alerts people can act on.

A raw score crosses thresholds constantly; paging on every crossing trains
people to ignore alerts. The AlertManager keeps a small state machine per
workload/device:

    OK ──(N consecutive bad samples: debounce)──► FIRING
    FIRING ──(severity goes up)──────────────────► re-notify (escalation)
    FIRING ──(M consecutive good samples)────────► RESOLVED ──► OK

and a cooldown so a flapping workload doesn't re-fire the same alert
every few minutes.

Sinks are where alerts go: console, a JSONL file, Slack, or any webhook.
A sink that fails is logged and skipped; it never blocks the pipeline.
"""

from __future__ import annotations

import asyncio
import json
import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

import httpx

from .config import AlertConfig
from .models import Alert, ScoredEvent, Severity, rank_signals

log = logging.getLogger(__name__)

SEVERITY_EMOJI = {Severity.LOW: "🔵", Severity.MEDIUM: "🟡", Severity.HIGH: "🟠",
                  Severity.CRITICAL: "🔴"}

TITLES = {
    "power_spike": "Power spike",
    "idle_burn": "Idle burn: high power, no useful work",
    "thermal": "Thermal limit exceeded",
    "carbon_hotspot": "Running in a high-carbon grid window",
    "drift": "Sustained power drift",
}


# --------------------------------------------------------------------------- sinks


class AlertSink(ABC):
    @abstractmethod
    async def send(self, alert: Alert) -> None: ...

    async def aclose(self) -> None:
        return None


class ConsoleSink(AlertSink):
    async def send(self, alert: Alert) -> None:
        tag = "RESOLVED" if alert.status == "resolved" else alert.severity.name
        print(f"{SEVERITY_EMOJI.get(alert.severity, '⚪')} [{tag}] {alert.workload_id}/"
              f"{alert.device} score={alert.score:.0f} :: {alert.title}", flush=True)
        for s in alert.signals:
            print(f"      • {s.name} ({s.strength:.2f}) {s.detail}", flush=True)


class JsonlSink(AlertSink):
    def __init__(self, path: str = "data/alerts.jsonl") -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    async def send(self, alert: Alert) -> None:
        line = json.dumps(alert.to_dict(), ensure_ascii=False) + "\n"
        await asyncio.to_thread(self._append, line)

    def _append(self, line: str) -> None:
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(line)


class WebhookSink(AlertSink):
    """POST the alert JSON to any URL (PagerDuty/Opsgenie bridges, n8n, Zapier...)."""

    def __init__(self, url: str, headers: dict[str, str] | None = None,
                 client: httpx.AsyncClient | None = None) -> None:
        if not url:
            raise ValueError("webhook sink needs a url")
        self.url, self.headers = url, headers or {}
        self._owns = client is None
        self.client = client or httpx.AsyncClient(timeout=10)

    def payload(self, alert: Alert) -> dict[str, Any]:
        return alert.to_dict()

    async def send(self, alert: Alert) -> None:
        resp = await self.client.post(self.url, json=self.payload(alert), headers=self.headers)
        resp.raise_for_status()

    async def aclose(self) -> None:
        if self._owns:
            await self.client.aclose()


class SlackSink(WebhookSink):
    """Slack incoming webhook with a Block Kit message."""

    def payload(self, alert: Alert) -> dict[str, Any]:
        emoji = "✅" if alert.status == "resolved" else SEVERITY_EMOJI.get(alert.severity, "⚪")
        status = "RESOLVED" if alert.status == "resolved" else alert.severity.name
        lines = "\n".join(f"• *{s.name}* ({s.strength:.2f}): {s.detail}" for s in alert.signals)
        ctx = alert.context
        return {
            "text": f"{emoji} [{status}] {alert.title} on {alert.workload_id}",
            "blocks": [
                {"type": "header", "text": {"type": "plain_text",
                                            "text": f"{emoji} {alert.title}"}},
                {"type": "section", "fields": [
                    {"type": "mrkdwn", "text": f"*Workload*\n{alert.workload_id}/{alert.device}"},
                    {"type": "mrkdwn", "text": f"*Status*\n{status} (score {alert.score:.0f})"},
                    {"type": "mrkdwn", "text": f"*Power*\n{ctx.get('power_watts', '?')} W"},
                    {"type": "mrkdwn",
                     "text": f"*Grid*\n{ctx.get('intensity_g_per_kwh', '?')} gCO2e/kWh"},
                ]},
                {"type": "section", "text": {"type": "mrkdwn", "text": lines or "_no signals_"}},
            ],
        }


SINK_TYPES: dict[str, type[AlertSink]] = {
    "console": ConsoleSink, "jsonl": JsonlSink, "webhook": WebhookSink, "slack": SlackSink,
}


def build_sinks(specs: list[dict[str, Any]]) -> list[AlertSink]:
    sinks: list[AlertSink] = []
    for spec in specs:
        spec = dict(spec)
        kind = spec.pop("type")
        if spec.get("url", "x") == "":
            log.info("skipping %s sink: no url configured", kind)
            continue
        sinks.append(SINK_TYPES[kind](**spec))
    return sinks


# --------------------------------------------------------------------------- manager


@dataclass
class _AlertState:
    bad_streak: int = 0
    good_streak: int = 0
    active: Alert | None = None
    last_fired_ts: float = float("-inf")
    last_fired_signal: str | None = None
    peak: list[ScoredEvent] = field(default_factory=list)


class AlertManager:
    def __init__(self, config: AlertConfig | None = None,
                 sinks: list[AlertSink] | None = None) -> None:
        self.cfg = config or AlertConfig()
        self.min_sev = Severity[self.cfg.min_severity.upper()]
        self.sinks = sinks if sinks is not None else build_sinks(self.cfg.sinks)
        self._state: dict[str, _AlertState] = {}
        self.fired = 0
        self.resolved = 0

    def active_alerts(self) -> list[Alert]:
        return [s.active for s in self._state.values() if s.active]

    def evaluate(self, scored: ScoredEvent) -> list[Alert]:
        """Pure state transition: returns alerts to emit (may be empty)."""
        key = scored.event.key
        st = self._state.setdefault(key, _AlertState())
        now = scored.event.telemetry.ts
        bad = scored.severity >= self.min_sev
        out: list[Alert] = []

        if bad:
            st.bad_streak += 1
            st.good_streak = 0
        else:
            st.good_streak += 1
            st.bad_streak = 0

        if st.active is None:
            if bad and st.bad_streak >= self.cfg.debounce_events:
                top = scored.top_signal
                same_as_last = top is not None and top.name == st.last_fired_signal
                if same_as_last and now - st.last_fired_ts < self.cfg.cooldown_s:
                    return out  # in cooldown for this kind of alert
                st.active = self._make_alert(scored)
                st.last_fired_ts, st.last_fired_signal = now, top.name if top else None
                out.append(st.active)
                self.fired += 1
        else:
            if bad and scored.severity > st.active.severity:
                # escalation: same incident, got worse -> tell people again
                escalated = self._make_alert(scored)
                escalated.id = st.active.id
                escalated.context["escalated_from"] = st.active.severity.name
                st.active = escalated
                out.append(escalated)
            elif bad:
                st.active.score = max(st.active.score, scored.score)
            elif st.good_streak >= self.cfg.resolve_events:
                # emit a copy: the "firing" alert already handed out must not change
                resolved = replace(st.active, status="resolved", signals=list(st.active.signals),
                                   context={**st.active.context, "resolved_ts": now,
                                            "duration_s": round(now - st.active.ts, 1)})
                out.append(resolved)
                st.active = None
                self.resolved += 1
        return out

    def _make_alert(self, scored: ScoredEvent) -> Alert:
        t = scored.event.telemetry
        active = rank_signals(scored.signals)
        top = active[0].name if active else "anomaly"
        return Alert(
            workload_id=t.workload_id, device=t.device, severity=scored.severity,
            score=scored.score, title=TITLES.get(top, top), signals=active, ts=t.ts,
            context={
                "host": t.host, "region": t.region, "power_watts": round(t.power_watts, 1),
                "utilization_pct": round(t.utilization_pct, 1),
                "temperature_c": t.temperature_c,
                "intensity_g_per_kwh": round(scored.event.intensity_g_per_kwh, 1),
                "emissions_rate_g_per_h": round(scored.event.emissions_rate_g_per_h, 1),
            },
        )

    async def dispatch(self, alert: Alert) -> None:
        results = await asyncio.gather(*(s.send(alert) for s in self.sinks),
                                       return_exceptions=True)
        for sink, res in zip(self.sinks, results, strict=True):
            if isinstance(res, Exception):
                log.error("alert sink %s failed: %s", type(sink).__name__, res)

    async def aclose(self) -> None:
        for s in self.sinks:
            await s.aclose()
