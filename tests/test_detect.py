import random

from signalpipe.config import DetectConfig
from signalpipe.detect import EWMA, Scorer, _ramp
from signalpipe.join import CarbonJoiner
from signalpipe.models import Severity


def feed(scorer, joiner, events):
    return [scorer.score(joiner.enrich(e)) for e in events]


def normal_series(event_factory, n, start=0, power=200.0, util=70.0, seed=0, **kw):
    rng = random.Random(seed)
    return [event_factory(start + i * 5, power=power + rng.gauss(0, 4),
                          util=util + rng.gauss(0, 2), **kw) for i in range(n)]


def signal(scored, name):
    return next(s for s in scored.signals if s.name == name)


def test_ewma_tracks_mean_and_variance():
    e = EWMA(alpha=0.05)
    rng = random.Random(1)
    for _ in range(2000):
        e.update(100 + rng.gauss(0, 5))
    assert abs(e.mean - 100) < 2
    assert 3 < e.var ** 0.5 < 7
    assert e.zscore(130) > 4


def test_ramp():
    assert _ramp(1, 2, 4) == 0
    assert _ramp(3, 2, 4) == 0.5
    assert _ramp(9, 2, 4) == 1


def test_normal_traffic_scores_low(event_factory):
    j = CarbonJoiner()
    s = Scorer(DetectConfig(), j)
    scored = feed(s, j, normal_series(event_factory, 300))
    assert max(x.score for x in scored[30:]) < 25
    assert all(x.severity == Severity.NONE for x in scored[30:])


def test_power_spike_detected_after_warmup(event_factory):
    j = CarbonJoiner()
    s = Scorer(DetectConfig(), j)
    feed(s, j, normal_series(event_factory, 100))
    spike = s.score(j.enrich(event_factory(600, power=380)))
    assert signal(spike, "power_spike").strength == 1.0
    assert spike.severity >= Severity.HIGH


def test_no_spike_alerts_during_warmup(event_factory):
    j = CarbonJoiner()
    s = Scorer(DetectConfig(warmup_samples=20), j)
    out = feed(s, j, normal_series(event_factory, 5) + [event_factory(30, power=900)])
    assert signal(out[-1], "power_spike").strength == 0


def test_spike_does_not_poison_baseline(event_factory):
    j = CarbonJoiner()
    s = Scorer(DetectConfig(), j)
    feed(s, j, normal_series(event_factory, 100))
    before = s._state["job-a/gpu0"].power.mean
    feed(s, j, [event_factory(600 + i, power=400) for i in range(10)])
    assert abs(s._state["job-a/gpu0"].power.mean - before) < 1


def test_idle_burn(event_factory):
    j = CarbonJoiner()
    s = Scorer(DetectConfig(), j)
    feed(s, j, normal_series(event_factory, 100, power=300, util=80))
    hung = s.score(j.enrich(event_factory(600, power=280, util=2)))
    assert signal(hung, "idle_burn").strength == 1.0
    assert hung.top_signal.name == "idle_burn"  # wins the tie on specificity
    # genuinely idle (low util, low power) is fine
    resting = s.score(j.enrich(event_factory(605, power=60, util=2, workload="job-a")))
    assert signal(resting, "idle_burn").strength == 0


def test_thermal(event_factory):
    j = CarbonJoiner()
    s = Scorer(DetectConfig(thermal_limit_c=85), j)
    assert signal(s.score(j.enrich(event_factory(0, temp=80))), "thermal").strength == 0
    assert signal(s.score(j.enrich(event_factory(5, temp=93))), "thermal").strength == 1
    assert signal(s.score(j.enrich(event_factory(10, temp=None))), "thermal").strength == 0


def test_drift_catches_slow_climb_that_zscore_misses(event_factory):
    j = CarbonJoiner()
    s = Scorer(DetectConfig(), j)
    rng = random.Random(3)
    feed(s, j, normal_series(event_factory, 200, power=100, util=60))
    climb = [event_factory(1000 + i * 5, power=100 * (1 + 0.8 * i / 200) + rng.gauss(0, 2),
                           util=60) for i in range(200)]
    out = feed(s, j, climb)
    assert max(signal(x, "drift").strength for x in out) == 1.0
    # the per-sample z-score never saw a "spike": the baseline moved with it
    assert max(signal(x, "power_spike").strength for x in out) < 0.5


def test_drift_ignores_seasonal_wobble(event_factory):
    import math

    j = CarbonJoiner()
    s = Scorer(DetectConfig(), j)
    rng = random.Random(4)
    wobble = [event_factory(i * 5, power=100 + 8 * math.sin(i / 60) + rng.gauss(0, 3), util=60)
              for i in range(2000)]
    out = feed(s, j, wobble)
    assert max(signal(x, "drift").strength for x in out) == 0


def test_carbon_hotspot_needs_big_workload_in_dirty_window(event_factory, carbon_factory):
    j = CarbonJoiner()
    s = Scorer(DetectConfig(carbon_min_history=12), j)
    for i, v in enumerate([100, 110, 120, 130, 140, 150, 160, 170, 180, 190, 200, 210, 300]):
        j.update_carbon(carbon_factory(i * 300, v))
    ts = 12 * 300 + 10
    big = s.score(j.enrich(event_factory(ts, power=400)))
    small = s.score(j.enrich(event_factory(ts, power=50, workload="tiny")))
    assert signal(big, "carbon_hotspot").strength == 1.0
    assert signal(small, "carbon_hotspot").strength == 0


def test_noisy_or_combination(event_factory):
    j = CarbonJoiner()
    cfg = DetectConfig(thermal_limit_c=85)
    s = Scorer(cfg, j)
    out = s.score(j.enrich(event_factory(0, temp=200)))
    assert out.score == 100 * cfg.weights["thermal"]  # single signal = its weight
    assert 0 <= out.score <= 100
