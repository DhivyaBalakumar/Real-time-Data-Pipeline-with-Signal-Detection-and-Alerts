import json

import httpx

from signalpipe.alerts import AlertManager, JsonlSink, SlackSink, build_sinks
from signalpipe.config import AlertConfig
from signalpipe.join import CarbonJoiner
from signalpipe.models import ScoredEvent, Severity, Signal


def scored(event_factory, ts, score, sev, name="power_spike", workload="job-a"):
    ev = CarbonJoiner().enrich(event_factory(ts, workload=workload))
    strength = 1.0 if score else 0.0
    return ScoredEvent(ev, [Signal(name, strength, 1.0, "detail")], score, sev)


def run(mgr, items):
    out = []
    for x in items:
        out.extend(mgr.evaluate(x))
    return out


def test_debounce_requires_consecutive_bad_samples(event_factory):
    mgr = AlertManager(AlertConfig(debounce_events=3), sinks=[])
    bad = [scored(event_factory, t, 70, Severity.HIGH) for t in range(2)]
    assert run(mgr, bad) == []
    ok = scored(event_factory, 2, 0, Severity.NONE)
    assert run(mgr, [ok] + [scored(event_factory, t, 70, Severity.HIGH) for t in (3, 4)]) == []
    fired = run(mgr, [scored(event_factory, 5, 70, Severity.HIGH)])
    assert len(fired) == 1 and fired[0].status == "firing"


def test_below_min_severity_never_fires(event_factory):
    mgr = AlertManager(AlertConfig(min_severity="HIGH", debounce_events=1), sinks=[])
    assert run(mgr, [scored(event_factory, t, 50, Severity.MEDIUM) for t in range(10)]) == []


def test_resolution_after_good_streak(event_factory):
    mgr = AlertManager(AlertConfig(debounce_events=1, resolve_events=3), sinks=[])
    fired = run(mgr, [scored(event_factory, 0, 70, Severity.HIGH)])
    assert len(fired) == 1
    out = run(mgr, [scored(event_factory, t, 0, Severity.NONE) for t in (10, 20, 30)])
    assert len(out) == 1 and out[0].status == "resolved" and out[0].id == fired[0].id
    assert out[0].context["duration_s"] == 30
    assert mgr.active_alerts() == []


def test_escalation_renotifies_with_same_id(event_factory):
    mgr = AlertManager(AlertConfig(debounce_events=1), sinks=[])
    first = run(mgr, [scored(event_factory, 0, 50, Severity.MEDIUM)])[0]
    same = run(mgr, [scored(event_factory, 1, 55, Severity.MEDIUM)])
    assert same == []  # no repeat while already firing at that level
    esc = run(mgr, [scored(event_factory, 2, 90, Severity.CRITICAL)])
    assert len(esc) == 1 and esc[0].id == first.id
    assert esc[0].context["escalated_from"] == "MEDIUM"


def test_cooldown_suppresses_flapping(event_factory):
    mgr = AlertManager(AlertConfig(debounce_events=1, resolve_events=1, cooldown_s=600), sinks=[])
    seq = [
        scored(event_factory, 0, 70, Severity.HIGH),  # fire
        scored(event_factory, 10, 0, Severity.NONE),  # resolve
        scored(event_factory, 20, 70, Severity.HIGH),  # within cooldown -> suppressed
        scored(event_factory, 700, 70, Severity.HIGH),  # after cooldown -> fires
    ]
    statuses = [a.status for a in run(mgr, seq)]
    assert statuses == ["firing", "resolved", "firing"]


def test_workloads_are_independent(event_factory):
    mgr = AlertManager(AlertConfig(debounce_events=2), sinks=[])
    out = run(mgr, [
        scored(event_factory, 0, 70, Severity.HIGH, workload="a"),
        scored(event_factory, 0, 70, Severity.HIGH, workload="b"),
        scored(event_factory, 1, 70, Severity.HIGH, workload="a"),
    ])
    assert [a.workload_id for a in out] == ["a"]


async def test_jsonl_sink(tmp_path, event_factory):
    mgr = AlertManager(AlertConfig(debounce_events=1), sinks=[JsonlSink(tmp_path / "a.jsonl")])
    alert = mgr.evaluate(scored(event_factory, 0, 70, Severity.HIGH))[0]
    await mgr.dispatch(alert)
    line = json.loads((tmp_path / "a.jsonl").read_text().strip())
    assert line["workload_id"] == "job-a" and line["severity"] == "HIGH"


async def test_slack_payload_and_failing_sink_is_isolated(event_factory, tmp_path):
    sent = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(json.loads(request.content))
        return httpx.Response(200)

    def broken(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500)

    good = SlackSink("https://hooks.slack.test/x",
                     client=httpx.AsyncClient(transport=httpx.MockTransport(handler)))
    bad = SlackSink("https://hooks.slack.test/y",
                    client=httpx.AsyncClient(transport=httpx.MockTransport(broken)))
    mgr = AlertManager(AlertConfig(debounce_events=1), sinks=[bad, good])
    alert = mgr.evaluate(scored(event_factory, 0, 70, Severity.HIGH))[0]
    await mgr.dispatch(alert)  # must not raise even though one sink 500s
    assert len(sent) == 1
    assert "job-a" in sent[0]["text"] and sent[0]["blocks"][0]["type"] == "header"


def test_build_sinks_skips_empty_urls():
    sinks = build_sinks([{"type": "console"}, {"type": "slack", "url": ""}])
    assert len(sinks) == 1
