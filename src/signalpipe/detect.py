"""Signal detection and scoring.

Each detector looks at one enriched event (plus the state it keeps per
workload) and returns a Signal with a strength between 0 and 1. The scorer then
combines all signals into one 0-100 score.

Detectors
---------
power_spike     Power far above this workload's own baseline (EWMA z-score).
idle_burn       Utilisation near zero while power stays high: a hung kernel,
                a zombie job, or someone mining on your cluster.
thermal         Device temperature over the safe limit.
carbon_hotspot  A large workload running while its grid is in the dirtiest part
                of its recent range: a candidate to pause or move.
drift           A slow, sustained climb in power that never trips the z-score:
                a fast EWMA pulling away from a slow EWMA by a relative margin.

Combining signals
-----------------
A "noisy-OR" is used rather than a sum or a max:

    score = 100 * (1 - Π (1 - weight_i * strength_i))

One strong signal alone can produce a high score, several weak signals add
up, and the result can never exceed 100.
"""

from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass

from .config import DetectConfig
from .join import CarbonJoiner
from .models import EnrichedEvent, ScoredEvent, Severity, Signal


@dataclass
class EWMA:
    """Exponentially weighted mean and variance, updated one value at a time.

    O(1) memory per stream. Lets every workload have its own sense of "normal"
    without storing a window of history.
    """

    alpha: float
    mean: float = 0.0
    var: float = 0.0
    n: int = 0

    def zscore(self, x: float) -> float:
        if self.n < 2:
            return 0.0
        std = math.sqrt(self.var)
        # floor std at 1% of the mean so a perfectly flat series doesn't blow up
        std = max(std, abs(self.mean) * 0.01, 1e-9)
        return (x - self.mean) / std

    def update(self, x: float) -> None:
        self.n += 1
        if self.n == 1:
            self.mean, self.var = x, 0.0
            return
        diff = x - self.mean
        incr = self.alpha * diff
        self.mean += incr
        self.var = (1 - self.alpha) * (self.var + diff * incr)


def _ramp(x: float, start: float, full: float) -> float:
    """0 below `start`, 1 above `full`, linear in between."""
    if full == start:
        return 1.0 if x >= full else 0.0
    return max(0.0, min(1.0, (x - start) / (full - start)))


class _WorkloadState:
    def __init__(self, cfg: DetectConfig) -> None:
        self.power = EWMA(cfg.ewma_alpha)
        # drift: a fast and a slow average of power. Normal wobble moves both
        # together; a sustained climb pulls the fast one away from the slow one.
        self.drift_fast = EWMA(cfg.drift_fast_alpha)
        self.drift_slow = EWMA(cfg.drift_slow_alpha)
        self.busy_power = EWMA(0.05)  # typical power when the device is doing work
        self.samples = 0


class Scorer:
    def __init__(self, config: DetectConfig | None = None,
                 joiner: CarbonJoiner | None = None) -> None:
        self.cfg = config or DetectConfig()
        self.joiner = joiner  # used to read each region's recent carbon range
        self._state: dict[str, _WorkloadState] = defaultdict(lambda: _WorkloadState(self.cfg))

    # ----------------------------------------------------------------- detectors

    def _power_spike(self, st: _WorkloadState, power: float) -> Signal:
        z = st.power.zscore(power)
        if st.samples < self.cfg.warmup_samples:
            return Signal("power_spike", 0.0, z, "warming up")
        t = self.cfg.zscore_threshold
        strength = _ramp(z, t, t * 2)
        return Signal("power_spike", strength, round(z, 2),
                      f"power {power:.0f}W is {z:.1f}σ above baseline {st.power.mean:.0f}W")

    def _idle_burn(self, st: _WorkloadState, util: float, power: float) -> Signal:
        typical = st.busy_power.mean
        if st.busy_power.n < 5 or typical <= 0 or util >= self.cfg.idle_util_pct:
            return Signal("idle_burn", 0.0, 0.0)
        ratio = power / typical
        strength = _ramp(ratio, self.cfg.idle_power_ratio, 0.9)
        return Signal("idle_burn", strength, round(ratio, 2),
                      f"{util:.0f}% utilisation but drawing {ratio:.0%} of busy power")

    def _thermal(self, temp: float | None) -> Signal:
        if temp is None:
            return Signal("thermal", 0.0, 0.0)
        limit = self.cfg.thermal_limit_c
        strength = _ramp(temp, limit, limit + 8)
        return Signal("thermal", strength, temp, f"{temp:.0f}°C vs limit {limit:.0f}°C")

    def _carbon_hotspot(self, ev: EnrichedEvent) -> Signal:
        t = ev.telemetry
        if ev.carbon_stale or not self.joiner or t.power_watts < self.cfg.carbon_min_power_watts:
            return Signal("carbon_hotspot", 0.0, ev.intensity_g_per_kwh)
        history = sorted(self.joiner.recent_intensities(t.region))
        if len(history) < self.cfg.carbon_min_history:
            return Signal("carbon_hotspot", 0.0, ev.intensity_g_per_kwh, "not enough history")
        # where does the current intensity sit in the region's recent range?
        rank = bisect_rank(history, ev.intensity_g_per_kwh)
        p = self.cfg.carbon_high_percentile
        strength = _ramp(rank, p, 1.0) * _ramp(t.power_watts, self.cfg.carbon_min_power_watts,
                                                self.cfg.carbon_min_power_watts * 2)
        return Signal("carbon_hotspot", strength, round(ev.intensity_g_per_kwh, 1),
                      f"grid at {ev.intensity_g_per_kwh:.0f} g/kWh (p{rank * 100:.0f} of recent); "
                      f"{ev.emissions_rate_g_per_h:.0f} gCO2e/h")

    def _drift(self, st: _WorkloadState) -> Signal:
        if st.samples < self.cfg.drift_reference_samples or st.drift_slow.mean <= 0:
            return Signal("drift", 0.0, 0.0, "learning reference")
        rise = st.drift_fast.mean / st.drift_slow.mean - 1
        strength = _ramp(rise, self.cfg.drift_min_rise, self.cfg.drift_full_rise)
        return Signal("drift", strength, round(rise, 3),
                      f"recent power {st.drift_fast.mean:.0f}W is {rise:+.0%} vs its "
                      f"long-run level {st.drift_slow.mean:.0f}W")

    # ----------------------------------------------------------------- scoring

    def score(self, ev: EnrichedEvent) -> ScoredEvent:
        t = ev.telemetry
        st = self._state[ev.key]
        signals = [
            self._power_spike(st, t.power_watts),
            self._idle_burn(st, t.utilization_pct, t.power_watts),
            self._thermal(t.temperature_c),
            self._carbon_hotspot(ev),
            self._drift(st),
        ]

        keep_out = 1.0
        for s in signals:
            keep_out *= 1 - self.cfg.weights.get(s.name, 1.0) * s.strength
        score = 100 * (1 - keep_out)

        # Update baselines *after* scoring so an anomaly is judged against the
        # past, and don't let clearly anomalous samples pollute the baseline.
        spike = next(s for s in signals if s.name == "power_spike")
        if spike.strength < 0.5:
            st.power.update(t.power_watts)
        if t.utilization_pct >= self.cfg.idle_util_pct * 2:
            st.busy_power.update(t.power_watts)
        st.samples += 1
        if spike.strength < 0.5:  # short spikes are the spike detector's job, not drift's
            st.drift_fast.update(t.power_watts)
            st.drift_slow.update(t.power_watts)

        return ScoredEvent(ev, signals, score,
                           Severity.from_score(score, self.cfg.severity_thresholds))


def bisect_rank(sorted_values: list[float], x: float) -> float:
    """Fraction of values <= x (an empirical percentile)."""
    import bisect

    return bisect.bisect_right(sorted_values, x) / len(sorted_values)
