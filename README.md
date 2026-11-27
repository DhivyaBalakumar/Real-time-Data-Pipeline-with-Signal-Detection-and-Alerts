# Real-time Data Pipeline with Signal Detection and Alerts

[![CI](https://github.com/DhivyaBalakumar/Real-time-Data-Pipeline-with-Signal-Detection-and-Alerts/actions/workflows/ci.yml/badge.svg)](https://github.com/DhivyaBalakumar/Real-time-Data-Pipeline-with-Signal-Detection-and-Alerts/actions/workflows/ci.yml)

**signalpipe** ingests live GPU/CPU telemetry and grid carbon-intensity data from external
APIs, joins the two streams, and scores every workload continuously so anomalies are flagged
and routed to the right channel within seconds.

It's the same pattern as **signal-based account alerts** in GTM tooling: many noisy event
streams come in, they're joined onto one entity, each entity is scored against its own
baseline, and only debounced, explained alerts reach a human.

![Live dashboard](docs/dashboard.png)

---

## What it does

| Stage | What happens | Code |
|---|---|---|
| **Ingest** | Polls NVIDIA DCGM metrics through Prometheus, the local host (psutil/NVML), the UK Carbon Intensity API and the Electricity Maps API. Each source has retries, exponential backoff with jitter, and drift-free scheduling. | [`sources/`](src/signalpipe/sources) |
| **Buffer** | All sources push into one bounded asyncio queue. When processing falls behind, producers block instead of using unbounded memory (backpressure). | [`pipeline.py`](src/signalpipe/pipeline.py) |
| **Join** | An as-of stream join attaches each telemetry sample to the latest carbon reading for its region, then turns watts into kWh and gCO2e. | [`join.py`](src/signalpipe/join.py) |
| **Detect** | Five detectors each produce a 0–1 signal: power spike, idle burn, thermal, carbon hotspot, drift. A noisy-OR combines them into a 0–100 score. | [`detect.py`](src/signalpipe/detect.py) |
| **Alert** | A per-workload state machine handles debounce, escalation, resolution and cooldown, then fans out to console, JSONL, Slack or any webhook. | [`alerts.py`](src/signalpipe/alerts.py) |
| **Serve** | Batched SQLite storage, a REST API, a Server-Sent Events live stream, Prometheus `/metrics`, and the dashboard above. | [`store.py`](src/signalpipe/store.py), [`api.py`](src/signalpipe/api.py) |

```mermaid
flowchart LR
    subgraph Sources
        A[Prometheus / DCGM<br/>GPU telemetry]
        B[Local host<br/>psutil + NVML]
        C[UK Carbon Intensity API]
        D[Electricity Maps API]
    end
    A & B & C & D -->|async pumps| Q[(Bounded queue<br/>backpressure)]
    Q --> J[As-of join<br/>region + time]
    J --> F[Energy & emissions<br/>kWh, gCO2e]
    F --> S[Detectors<br/>spike · idle · thermal<br/>carbon · drift]
    S --> N[Noisy-OR score<br/>0-100 + severity]
    N --> M[Alert state machine<br/>debounce · escalate · resolve · cooldown]
    M --> K[Console · JSONL · Slack · Webhook]
    N --> DB[(SQLite, batched)]
    N --> SSE[SSE live stream] --> UI[Dashboard]
    DB --> API[REST API]
```

## Quick start

```bash
git clone https://github.com/DhivyaBalakumar/Real-time-Data-Pipeline-with-Signal-Detection-and-Alerts.git
cd Real-time-Data-Pipeline-with-Signal-Detection-and-Alerts
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

# 1) Live: pipeline + API + dashboard on http://localhost:8000
python -m signalpipe run

# 2) Demo: simulate 3 hours of a 6-workload fleet in ~10 seconds, then print a report
python -m signalpipe demo

# 3) Tests
pytest -q
```

Or with Docker: `docker compose up --build`, then open http://localhost:8000.

Out of the box everything is **simulated** (a 6-workload fleet with scripted incidents and
daily carbon curves), so it runs on any laptop with no GPU and no API keys. Switching to real
data is a config change; see [Real data sources](#real-data-sources).

### What the demo shows

The simulator scripts four incidents. The pipeline catches each one and names the right cause:

```
🔴 [CRITICAL] inference-api/gpu0 score=90 :: Power spike
      • power_spike (1.00) power 230W is 15.4σ above baseline 138W
🔴 [CRITICAL] notebook-research/gpu0 score=98 :: Idle burn: high power, no useful work
      • idle_burn (1.00) 5% utilisation but drawing 177% of busy power
      • power_spike (1.00) power 165W is 14.1σ above baseline 84W
🟠 [HIGH] batch-embeddings/gpu0 score=80 :: Thermal limit exceeded
      • thermal (1.00) 94°C vs limit 85°C
🟡 [MEDIUM] etl-nightly/cpu score=50 :: Sustained power drift
      • drift (0.71) recent power 142W is +33% vs its long-run level 107W
🟠 [HIGH] etl-nightly/cpu score=65 :: Sustained power drift          ← escalation, same alert id
      • drift (0.93) recent power 150W is +38% vs its long-run level 109W
🟡 [MEDIUM] train-llm-7b/gpu0 score=60 :: Running in a high-carbon grid window
      • carbon_hotspot (1.00) grid at 272 g/kWh (p100 of recent); 99 gCO2e/h

Processed 12960 telemetry events and 200 carbon readings
Avg processing time: 41 µs per event
```

The test suite checks this across several random seeds: every incident is caught, and the
healthy training job never gets a false alarm.

---

## How it works

### 1. Ingestion: polling external APIs without falling over

Every API poller inherits from [`PollingSource`](src/signalpipe/sources/base.py), which handles:

- **Drift-free scheduling.** The next poll is timed from the *start* of the previous one, so a
  slow API doesn't push the schedule later and later.
- **Exponential backoff with jitter** on errors (`interval × 2^failures`, randomised, capped),
  so a flaky API isn't hammered and many pollers don't retry in lockstep.
- **Isolation.** One failed poll is logged and retried. It never kills the pipeline.

| Source | API | Notes |
|---|---|---|
| `prometheus_dcgm` | Prometheus `GET /api/v1/query` over NVIDIA [DCGM exporter](https://github.com/NVIDIA/dcgm-exporter) metrics | Queries util, power, temp and memory in parallel, joins them per GPU, and attributes each GPU to a workload via a label (`pod` by default) |
| `localhost` | psutil + NVML | CPU power is estimated with the standard linear model `idle + (TDP − idle) × util`; GPU power is read directly |
| `uk_carbon_intensity` | [carbonintensity.org.uk](https://carbonintensity.org.uk) | Free, no key. Uses `actual` when published, else `forecast` |
| `electricity_maps` | [Electricity Maps](https://www.electricitymaps.com) `/v3/carbon-intensity/latest` | Global zones (e.g. `IN-SO`, `DE`); token from env |
| `simulated` | — | Deterministic (seeded) fleet and carbon curves with a time-compression `speed` |

### 2. The stream join: two streams at very different speeds

GPU telemetry arrives every few seconds; grid intensity changes every 15–60 minutes. You can't
join them on equal timestamps, so the pipeline does an **as-of join**: each telemetry event
gets the most recent carbon reading for its region **at or before** the event's own timestamp.
That's what `pandas.merge_asof` or a temporal join in Flink does, done incrementally with a
small sorted history per region and `bisect` lookups.

Details that matter in production:

- **Out-of-order readings** are inserted in time order; a re-published period (forecast →
  actual) replaces the old value instead of duplicating it.
- **Staleness** is tracked. If the newest reading is older than `max_carbon_staleness_s`, the
  event is flagged `carbon_stale` and carbon-based detectors stand down rather than act on bad
  data.
- **Energy accounting:** `energy_kWh = W × Δt / 3.6e6` and `gCO2e = kWh × intensity`. `Δt` is
  capped, so a 1-hour telemetry outage doesn't bill a fake hour of energy to the next sample.

### 3. Signal detection: every workload judged against itself

A 400 W training job and a 90 W notebook can't share one threshold. Each workload/device keeps
its own **EWMA** (exponentially weighted mean and variance), which takes O(1) memory, needs no
stored window, and adapts as the workload changes.

| Detector | Fires when | Why it's useful |
|---|---|---|
| `power_spike` | power z-score vs the workload's own EWMA baseline > 3σ | Sudden runaway: a bad batch size, a retry storm |
| `idle_burn` | utilisation < 15% **and** power ≥ 60% of the workload's typical busy power | Hung kernels, zombie jobs, unauthorised mining: paying for power that does no work |
| `thermal` | temperature over the limit | Throttling and hardware risk |
| `carbon_hotspot` | a ≥150 W workload while its grid is in the top 20% of its recent intensity range | A candidate to pause or move to a cleaner window or region |
| `drift` | fast EWMA (≈20 samples) pulls ≥15% above slow EWMA (≈500 samples) | Slow climbs (leaks, growing data) that a z-score misses because its baseline follows them |

Each detector returns a **strength from 0 to 1** (using a linear ramp, not a hard on/off),
together with a human-readable explanation. Two design choices keep scores trustworthy:

- **Score first, then learn.** A sample is judged against the baseline *before* it updates it,
  and clearly anomalous samples don't update it at all. Otherwise a long incident would teach
  the model that the incident is normal.
- **Relative gate for drift.** A first version used CUSUM against a frozen baseline and
  false-fired on normal ±8% seasonal wobble. Comparing two EWMAs on a *relative* margin fixed
  that; `test_drift_ignores_seasonal_wobble` stops it coming back.

**Combining signals with a noisy-OR.** Signals are merged as
`score = 100 × (1 − Π(1 − weightᵢ × strengthᵢ))`. One strong signal is enough for a high score,
several weak ones add up, and the score can never exceed 100. Severity bands:
LOW ≥ 25, MEDIUM ≥ 45, HIGH ≥ 65, CRITICAL ≥ 85.

### 4. Alerting: from scores to alerts people trust

Paging on every threshold crossing trains people to ignore alerts. Each workload has a small
state machine:

```mermaid
stateDiagram-v2
    [*] --> OK
    OK --> FIRING: N consecutive bad samples (debounce)
    FIRING --> FIRING: severity rises → re-notify (escalation, same alert id)
    FIRING --> OK: M consecutive good samples → RESOLVED
    OK --> OK: same alert within cooldown → suppressed
```

- **Debounce** (3 samples) ignores one-off blips.
- **Escalation** re-notifies only when it gets *worse*, keeping the same alert id so tools can
  thread it.
- **Resolution** (5 good samples) sends an explicit "resolved" message with the incident's
  duration.
- **Cooldown** (10 min per workload and signal type) stops a flapping workload from spamming.
- **Sinks** run concurrently. A failing Slack webhook is logged and never blocks the other
  sinks or the pipeline.

Each alert carries the evidence: which signals fired, how strongly, and the context (power,
utilisation, grid intensity, gCO2e/h), so the person receiving it can act without opening a
dashboard.

### 5. Serving

| Endpoint | Purpose |
|---|---|
| `GET /` | Live dashboard (vanilla JS, Server-Sent Events, no build step) |
| `GET /api/stream` | SSE stream of every event, alert and carbon update |
| `GET /api/workloads` | Latest scored sample per workload, highest score first |
| `GET /api/summary?since_s=3600` | Energy and emissions totals per workload |
| `GET /api/alerts`, `/api/events?workload_id=`, `/api/carbon` | History and current state |
| `GET /metrics` | Prometheus metrics about the pipeline itself (throughput, lag, queue depth) |
| `GET /health` | Liveness and counters |

Writes to SQLite (WAL mode) are **batched**: one transaction every 0.5 s or 500 rows, so
storage never becomes the bottleneck.

---

## The same pattern as signal-based account alerts

The architecture maps one-to-one onto GTM "signal" systems that watch accounts for buying
intent:

| This pipeline | Account-signal pipeline |
|---|---|
| GPU/CPU telemetry stream | Product usage events, website visits, intent data |
| Grid carbon-intensity stream | Firmographic or enrichment data (funding, hiring, tech stack) |
| As-of join on region + time | Joining events onto the account, using enrichment that was valid *at the time* |
| Workload/device | Account |
| Per-workload EWMA baseline | Each account's own normal activity level |
| `power_spike` | Sudden usage surge on an account |
| `drift` | Steady expansion (seats or usage creeping up) |
| `idle_burn` | Paying customer with no real usage: churn risk |
| `carbon_hotspot` (context × activity) | Activity that matters *because of* context (e.g. pricing page visits right after a funding round) |
| Noisy-OR score + severity | Account score / priority tier |
| Debounce, cooldown, escalation | Don't spam reps; re-alert only when intent rises |
| Slack sink with evidence | Rep gets "why now" with the alert |

Changing domains means writing new sources and detectors; the join, scoring, alerting and
serving layers stay as they are.

---

## Real data sources

Edit [`config.yaml`](config.yaml). Secrets come from environment variables (`${VAR}`), never
the file.

```yaml
telemetry_sources:
  - type: prometheus_dcgm
    url: ${PROMETHEUS_URL}
    region: GB
    workload_label: pod        # attribute each GPU to the Kubernetes pod using it
  - type: localhost
    region: IN-SO

carbon_sources:
  - type: uk_carbon_intensity  # free, no key
    region: GB
  - type: electricity_maps
    zone: IN-SO
    token: ${ELECTRICITYMAPS_TOKEN}

alerts:
  sinks:
    - type: slack
      url: ${SLACK_WEBHOOK_URL}
```

The `region` on telemetry and on carbon sources is the join key, so use the same string for both.

Every detector threshold, weight and alert timing setting is configurable; see
[`config.py`](src/signalpipe/config.py) for each default and what it means.

## Project layout

```
src/signalpipe/
├── sources/
│   ├── base.py        # PollingSource: scheduling, backoff, isolation
│   ├── telemetry.py   # Prometheus/DCGM, localhost, simulator
│   └── carbon.py      # UK Carbon Intensity, Electricity Maps, simulator
├── models.py          # data contracts between stages
├── join.py            # as-of stream join + energy/emissions
├── detect.py          # EWMA baselines, 5 detectors, noisy-OR scoring
├── alerts.py          # alert state machine + sinks
├── store.py           # batched SQLite storage
├── pipeline.py        # orchestration, backpressure, metrics, pub/sub
├── api.py             # FastAPI + SSE
├── static/index.html  # dashboard
└── __main__.py        # CLI: run / demo
tests/                 # 41 tests: unit, API parsing, end-to-end, API
docs/ARCHITECTURE.md   # deeper design notes and scaling path
```

## Testing

```bash
pytest -q          # 41 tests, ~2 s, no network needed
ruff check src tests
```

- **Unit tests** cover join semantics (as-of, out-of-order, staleness, energy maths), each
  detector, and every alert state transition.
- **Source tests** feed recorded API response shapes through `httpx.MockTransport`, so the
  parsers are checked without calling the real APIs.
- **End-to-end tests** run the simulated fleet through the full pipeline and check the right
  diagnosis for every incident, no false alarms across seeds, and that what's persisted
  matches what was processed.

CI runs lint, tests on Python 3.11–3.13, a demo smoke test, and a Docker build.

## Scaling beyond one node

The single consumer owns all join and detector state, so it needs no locks. To scale out:

1. Replace the in-process queue with **Kafka / Redpanda**, with topics partitioned by region (so a
   region's carbon readings and telemetry land on the same partition).
2. Run one consumer per partition, as a Kafka consumer group. Detector state is per workload,
   so it partitions cleanly.
3. Swap SQLite for **TimescaleDB or ClickHouse**; only `store.py` changes.
4. Checkpoint EWMA state, so a restarted consumer doesn't need a new warm-up period.

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for failure modes and trade-offs.

## License

MIT
