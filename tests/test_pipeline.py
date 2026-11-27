"""End-to-end: simulated fleet with scripted incidents through the whole pipeline."""

from fastapi.testclient import TestClient

from signalpipe.api import create_app
from signalpipe.config import Config
from signalpipe.pipeline import Pipeline
from signalpipe.sources import SimulatedCarbonSource, SimulatedTelemetrySource
from signalpipe.store import Store


def build(tmp_path, minutes=60, seed=42):
    tel = SimulatedTelemetrySource(interval_s=5, speed=1e6, seed=seed, start_ts=1_700_000_000)
    tel.max_events = int(minutes * 60 / 5) * len(tel.workloads)
    carbon = SimulatedCarbonSource(interval_s=300, speed=1e6, start_ts=tel.start_ts)
    cfg = Config()
    return Pipeline(cfg, telemetry_sources=[tel], carbon_sources=[carbon], sinks=[],
                    store=Store(str(tmp_path / "t.db")))


async def test_every_scripted_incident_is_detected_with_the_right_diagnosis(tmp_path):
    p = build(tmp_path)
    await p.run()

    firing = [a for a in p.store.recent_alerts(500) if a["status"] == "firing"]
    by_workload = {}
    for a in firing:
        by_workload.setdefault(a["workload_id"], set()).update(s["name"] for s in a["signals"])

    assert "power_spike" in by_workload["inference-api"]
    assert "idle_burn" in by_workload["notebook-research"]
    assert "thermal" in by_workload["batch-embeddings"]
    assert "drift" in by_workload["etl-nightly"]

    titles = {a["workload_id"]: a["title"] for a in firing if a["workload_id"] ==
              "notebook-research"}
    assert titles["notebook-research"].startswith("Idle burn")


async def test_no_false_alarms_on_healthy_workloads(tmp_path):
    for seed in (1, 2, 3):
        p = build(tmp_path / str(seed), seed=seed)
        await p.run()
        firing = [a for a in p.store.recent_alerts(500) if a["status"] == "firing"]
        # train-llm-7b has no scripted incident: the only alerts allowed are the
        # advisory carbon-window ones. A weak incidental signal may be listed as
        # supporting evidence, but never one strong enough to alert on its own.
        for a in firing:
            if a["workload_id"] == "train-llm-7b":
                assert a["title"] == "Running in a high-carbon grid window", a
                others = [s for s in a["signals"] if s["name"] != "carbon_hotspot"]
                assert all(s["strength"] < 0.5 for s in others), a


async def test_everything_is_persisted_and_metrics_add_up(tmp_path):
    p = build(tmp_path, minutes=10)
    await p.run()
    assert p.metrics.telemetry_in == 10 * 12 * 6
    assert len(p.store.events(limit=5000)) == p.metrics.telemetry_in
    summary = p.store.workload_summary()
    assert {r["workload_id"] for r in summary} >= {"train-llm-7b", "etl-nightly"}
    assert all(r["emissions_g"] > 0 for r in summary)
    assert "signalpipe_telemetry_events_total 720" in p.metrics.prometheus()


async def test_api_endpoints(tmp_path):
    p = build(tmp_path, minutes=20)
    await p.run()
    with TestClient(create_app(p, run_pipeline=False)) as c:
        assert c.get("/health").json()["telemetry_events"] == p.metrics.telemetry_in
        wl = c.get("/api/workloads").json()
        assert len(wl) == 6 and wl[0]["score"] >= wl[-1]["score"]
        assert c.get("/api/alerts").json()
        assert c.get("/api/events", params={"workload_id": "etl-nightly", "limit": 5}).json()
        assert set(c.get("/api/carbon").json()) >= {"GB", "IN-SO", "DE"}
        assert "signalpipe_alerts_fired_total" in c.get("/metrics").text
        assert "<title>" in c.get("/").text
