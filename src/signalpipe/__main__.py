"""Command line entry point.

    python -m signalpipe run   --config config.yaml      # pipeline + API + dashboard
    python -m signalpipe run   --no-api                  # pipeline only, alerts to sinks
    python -m signalpipe demo  --minutes 180 --speed 2000  # fast simulated run, then report
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys

from .config import Config
from .pipeline import Pipeline


def _setup_logging(level: str) -> None:
    logging.basicConfig(level=level.upper(),
                        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")


def cmd_run(args: argparse.Namespace) -> None:
    cfg = Config.load(args.config)
    pipeline = Pipeline(cfg)
    if args.no_api or not cfg.api.enabled:
        asyncio.run(pipeline.run())
        return
    import uvicorn

    from .api import create_app

    uvicorn.run(create_app(pipeline), host=args.host or cfg.api.host,
                port=args.port or cfg.api.port, log_level=args.log_level.lower())


def cmd_demo(args: argparse.Namespace) -> None:
    """Simulate `minutes` of fleet activity as fast as possible and print a report."""
    from .sources import SimulatedCarbonSource, SimulatedTelemetrySource

    cfg = Config.load(args.config) if args.config else Config()
    cfg.storage.path = args.db
    interval = 5.0
    tel = SimulatedTelemetrySource(interval_s=interval, speed=args.speed, seed=args.seed)
    n_workloads = len(tel.workloads)
    tel.max_events = int(args.minutes * 60 / interval) * n_workloads
    carbon = SimulatedCarbonSource(interval_s=300, speed=args.speed, start_ts=tel.start_ts)
    pipeline = Pipeline(cfg, telemetry_sources=[tel], carbon_sources=[carbon])
    asyncio.run(pipeline.run())

    m = pipeline.metrics
    print("\n" + "=" * 72)
    print(f"Processed {m.telemetry_in} telemetry events and {m.carbon_in} carbon readings")
    print(f"Alerts fired: {m.alerts_fired}   resolved: {m.alerts_resolved}")
    print(f"Avg processing time: {1e6 * m.process_seconds_total / max(m.telemetry_in, 1):.0f} µs"
          " per event")
    print("-" * 72)
    print(f"{'workload/device':32} {'avg W':>8} {'util %':>7} {'gCO2e':>9} {'max score':>10}")
    for row in pipeline.store.workload_summary(since_s=args.minutes * 60 + 60):
        print(f"{row['workload_id'] + '/' + row['device']:32} {row['avg_power_watts']:>8} "
              f"{row['avg_utilization_pct']:>7} {row['emissions_g']:>9} {row['max_score']:>10}")
    print("=" * 72)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="signalpipe", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--log-level", default="INFO")
    sub = p.add_subparsers(dest="cmd", required=True)

    r = sub.add_parser("run", help="run the pipeline (and API) continuously")
    r.add_argument("--config", default="config.yaml")
    r.add_argument("--host")
    r.add_argument("--port", type=int)
    r.add_argument("--no-api", action="store_true")
    r.set_defaults(func=cmd_run)

    d = sub.add_parser("demo", help="fast simulated run with a summary report")
    d.add_argument("--config")
    d.add_argument("--minutes", type=float, default=180)
    d.add_argument("--speed", type=float, default=2000)
    d.add_argument("--seed", type=int, default=42)
    d.add_argument("--db", default="data/demo.db")
    d.set_defaults(func=cmd_demo)

    args = p.parse_args(argv)
    _setup_logging(args.log_level)
    args.func(args)


if __name__ == "__main__":
    sys.exit(main())
