# Architecture and design notes

This document explains *why* the pipeline is built the way it is: the trade-offs, the
failure modes it handles, and what would change at larger scale.

## Data contracts

Every stage takes one type in and produces the next, so each one can be tested on its own
([`models.py`](../src/signalpipe/models.py)):

```
TelemetryEvent ─┐
                ├─► CarbonJoiner.enrich ─► EnrichedEvent ─► Scorer.score ─► ScoredEvent
CarbonReading ──┘                                                              │
                                                     AlertManager.evaluate ◄───┘
                                                              │
                                                            Alert ─► sinks
```

`TelemetryEvent.ts` is **event time** (when the sample was taken), not arrival time. All
windows, joins and durations use event time, so replays and simulations at 1000× speed
behave the same as live data.

## Concurrency model

- One asyncio task per source ("pump") pushes into a single **bounded** `asyncio.Queue`
  (default 10,000 items).
- One consumer task processes items in order. It owns all mutable state: join history,
  EWMAs and alert state machines. That means **no locks**, and processing is deterministic for a
  given input order.
- Blocking work (SQLite writes, file appends, psutil/NVML calls) runs in `asyncio.to_thread`,
  so it never stalls the event loop.
- **Backpressure:** if the consumer falls behind, `queue.put()` blocks the pumps. Polling
  sources then simply poll late. Memory stays bounded and nothing is silently dropped.
- Live dashboard subscribers each get their own small queue. A slow browser has messages
  *dropped* (`put_nowait`), because a UI must never slow the pipeline down.

Measured throughput: about 40 µs per telemetry event end-to-end (join + 5 detectors + alert
evaluation + buffering) on one core, roughly 25,000 events/s. A fleet of 1,000 GPUs sampled every
15 s produces about 67 events/s.

## Join semantics

`CarbonJoiner` keeps, per region, a sorted deque of the last 256 readings.

- **Lookup:** `bisect_right(ts, event.ts) - 1` gives the latest reading at or before the event:
  O(log n).
- **Event before any reading:** use the oldest reading available (better than nothing), and mark
  its age.
- **No reading at all:** use `default_intensity_g_per_kwh` and flag `carbon_stale=True`. Carbon
  detectors skip stale events, so a broken carbon API produces *silence* rather than false
  carbon alerts. Power, idle and thermal detection keep working.
- **Duplicate period** (the UK API publishes a forecast, then the actual): the newer value
  replaces the old one.

Energy uses the interval since the workload's previous sample, capped at `max_interval_s`.
Without the cap, a 1-hour gap in telemetry would make the next sample look like it used an
hour's worth of energy.

## Detector maths

### EWMA baseline

For each new value `x`, with `α` = `ewma_alpha` (default 0.1, ~10-sample memory):

```
diff  = x − mean
mean += α · diff
var   = (1 − α) · (var + α · diff²)
z     = (x − mean) / max(√var, 1% of mean)
```

The 1% floor stops a perfectly flat series (e.g. a capped GPU) from producing huge z-scores
on tiny changes.

**Baseline protection:** samples with `power_spike` strength ≥ 0.5 don't update the baseline.
Otherwise a 10-minute incident would raise the baseline until the incident looked normal and
the alert resolved itself while the problem was still happening.

### Idle burn

The detector learns `busy_power`, a slow EWMA of power only while utilisation is above 2× the
idle threshold. It fires when utilisation is below `idle_util_pct` yet power is at least
`idle_power_ratio` of busy power. Comparing against the workload's *own* busy power (rather
than a fixed number of watts) makes it work for a 70 W inference card and a 700 W H100 alike.

### Drift

Two EWMAs over power: fast (α = 0.05, ~20 samples) and slow (α = 0.002, ~500 samples).
`rise = fast / slow − 1`, and strength ramps from 0 at +15% to 1 at +40%.

*Why not CUSUM?* The first version used CUSUM against a frozen reference learned during
warm-up. Real workloads have slow seasonality (daily traffic, batch cycles) that a short
warm-up window can't capture, so CUSUM accumulated on every seasonal crest and fired false
alarms. A relative gate between two EWMAs ignores ±8% wobble by design, still catches a +40%
climb within minutes, and absorbs a genuine permanent level change over ~40 minutes (acting
as an automatic "this is the new normal").

### Carbon hotspot

The current intensity's empirical percentile within the region's recent history
(`bisect_right(sorted_history, x) / n`), multiplied by a power ramp so small workloads aren't
flagged. It needs at least `carbon_min_history` readings before it says anything. "Dirtiest
20%" is relative to *that grid's* recent range, so it works in a clean grid (France, ~60 g/kWh)
and a coal-heavy one (~700 g/kWh) alike.

### Noisy-OR

`score = 100 · (1 − Π(1 − wᵢ·sᵢ))`. Compared with the alternatives:

- **Sum** isn't bounded, and many weak signals could add up to a critical score.
- **Max** ignores agreement between detectors: spike + idle + drift should rank above a lone
  spike.
- **Noisy-OR** is bounded, one strong signal is enough, agreement raises the score, and weights
  read as "how much do I trust this detector on its own".

## Alert state machine

Per `workload/device`:

| State | Event | Action |
|---|---|---|
| OK | bad sample, streak < debounce | count |
| OK | bad streak reaches debounce, not in cooldown for this signal | **fire** |
| OK | bad streak reaches debounce, in cooldown | suppress |
| FIRING | bad sample, higher severity | **escalate** (same id) |
| FIRING | bad sample, same or lower severity | track peak score |
| FIRING | good streak reaches `resolve_events` | **resolve** (emits a copy; the firing alert object is never mutated) |

Cooldown is keyed on the *top signal*. A thermal alert right after a power-spike alert on the
same workload still fires, because it's new information.

## Failure modes handled

| Failure | Behaviour |
|---|---|
| External API down or erroring | Backoff with jitter; other sources unaffected; joins keep using the last reading until it goes stale |
| Carbon data stale | Carbon detectors stand down; the event is flagged; the other detectors continue |
| Telemetry gap | Energy interval capped; EWMA simply resumes |
| Out-of-order carbon readings | Inserted in time order |
| Bad event (parsing bug, odd value) | Logged and skipped; the stream continues |
| Alert sink down (Slack 500) | Logged; the other sinks still receive the alert |
| Slow dashboard client | Its messages are dropped; the pipeline is unaffected |
| Process restart | Stored events and alerts survive in SQLite; detector baselines warm up again (see scaling) |

## Scaling path

| Concern | Now | At scale |
|---|---|---|
| Transport | in-process `asyncio.Queue` | Kafka / Redpanda, topics keyed by region |
| Parallelism | 1 consumer | 1 consumer per partition (consumer group); state is per workload, so it shards cleanly |
| State | in memory | RocksDB / Redis checkpoint of EWMA + alert state, so restarts skip warm-up |
| Storage | SQLite (WAL, batched) | TimescaleDB or ClickHouse (only `store.py` changes) |
| Join | per-region bisect | Flink/Kafka Streams temporal table join, same semantics |
| Ingestion | pull (polling) | Push via OpenTelemetry/Prometheus remote-write for telemetry; carbon stays pull |
