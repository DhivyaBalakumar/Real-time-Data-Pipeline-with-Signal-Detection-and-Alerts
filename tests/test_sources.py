"""Source parsers tested against recorded API response shapes (no network needed)."""

import httpx
import pytest

from signalpipe.sources import (
    ElectricityMapsSource,
    PrometheusDCGMSource,
    SimulatedCarbonSource,
    SimulatedTelemetrySource,
    UKCarbonIntensitySource,
)
from signalpipe.sources.base import PollingSource


def client(handler):
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def test_uk_carbon_national_uses_actual_then_forecast():
    def handler(req):
        assert req.url.path == "/intensity"
        return httpx.Response(200, json={"data": [{
            "from": "2026-11-27T10:00Z", "to": "2026-11-27T10:30Z",
            "intensity": {"forecast": 190, "actual": None, "index": "moderate"}}]})

    (r,) = await UKCarbonIntensitySource(client=client(handler)).poll()
    assert r.intensity_g_per_kwh == 190 and r.is_forecast and r.region == "GB"


async def test_uk_carbon_regional():
    def handler(req):
        assert req.url.path == "/regional/regionid/13"
        return httpx.Response(200, json={"data": [{"regionid": 13, "data": [{
            "from": "2026-11-27T10:00Z", "to": "2026-11-27T10:30Z",
            "intensity": {"forecast": 150, "index": "low"}, "generationmix": []}]}]})

    (r,) = await UKCarbonIntensitySource(region="GB-LDN", regionid=13,
                                         client=client(handler)).poll()
    assert r.region == "GB-LDN" and r.intensity_g_per_kwh == 150


async def test_electricity_maps_sends_token_and_parses():
    def handler(req):
        assert req.headers["auth-token"] == "secret"
        assert req.url.params["zone"] == "IN-SO"
        return httpx.Response(200, json={
            "zone": "IN-SO", "carbonIntensity": 612, "datetime": "2026-11-27T10:00:00.000Z",
            "updatedAt": "2026-11-27T10:05:00.000Z", "isEstimated": True})

    (r,) = await ElectricityMapsSource("IN-SO", token="secret", client=client(handler)).poll()
    assert r.intensity_g_per_kwh == 612 and r.region == "IN-SO" and r.is_forecast


def test_electricity_maps_requires_token():
    with pytest.raises(ValueError):
        ElectricityMapsSource("DE", token="")


async def test_prometheus_dcgm_joins_metrics_per_gpu():
    values = {
        "DCGM_FI_DEV_GPU_UTIL": {"0": 95, "1": 3},
        "DCGM_FI_DEV_POWER_USAGE": {"0": 310.5, "1": 240.0},
        "DCGM_FI_DEV_GPU_TEMP": {"0": 71, "1": 66},
        "DCGM_FI_DEV_FB_USED": {"0": 30000, "1": 1000},
        "DCGM_FI_DEV_FB_FREE": {"0": 10000, "1": 39000},
    }

    def handler(req):
        metric = req.url.params["query"]
        result = [{"metric": {"__name__": metric, "Hostname": "dgx-1", "gpu": g,
                              "pod": "train-a" if g == "0" else ""},
                   "value": [1764237600.0, str(v)]} for g, v in values[metric].items()]
        return httpx.Response(200, json={"status": "success",
                                         "data": {"resultType": "vector", "result": result}})

    src = PrometheusDCGMSource("http://prom:9090", region="GB", client=client(handler))
    events = sorted(await src.poll(), key=lambda e: e.device)
    assert [e.device for e in events] == ["gpu0", "gpu1"]
    assert events[0].workload_id == "train-a" and events[0].power_watts == 310.5
    assert events[0].memory_used_pct == pytest.approx(75.0)
    assert events[1].workload_id == "dgx-1-gpu1-idle"  # no pod label -> unattributed


async def test_prometheus_error_raises():
    src = PrometheusDCGMSource("http://prom:9090", region="GB", client=client(
        lambda req: httpx.Response(200, json={"status": "error", "error": "bad query"})))
    with pytest.raises(RuntimeError):
        await src.poll()


async def test_polling_source_survives_failures_and_backs_off(monkeypatch):
    class Flaky(PollingSource[int]):
        name = "flaky"
        calls = 0

        async def poll(self):
            self.calls += 1
            if self.calls < 3:
                raise ConnectionError("boom")
            return [self.calls]

    sleeps = []

    async def fake_sleep(s):
        sleeps.append(s)

    monkeypatch.setattr("signalpipe.sources.base.asyncio.sleep", fake_sleep)
    src = Flaky(interval_s=10, client=client(lambda r: httpx.Response(200)))
    got = await anext(src.stream())
    assert got == 3 and src.failures == 0
    assert len(sleeps) == 2 and sleeps[1] > sleeps[0] * 0.9  # backoff grows (with jitter)


async def test_simulators_are_deterministic_and_finite():
    a = SimulatedTelemetrySource(speed=1e9, seed=1, start_ts=0, max_events=12)
    b = SimulatedTelemetrySource(speed=1e9, seed=1, start_ts=0, max_events=12)
    ea = [e async for e in a.stream()]
    eb = [e async for e in b.stream()]
    assert len(ea) == 12 and ea == eb
    c = [r async for r in SimulatedCarbonSource(speed=1e9, start_ts=0, max_events=8).stream()]
    assert len(c) == 8 and all(r.intensity_g_per_kwh > 0 for r in c)
