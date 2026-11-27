"""HTTP API + live dashboard.

GET /                 live dashboard (static HTML, updates over SSE)
GET /health           liveness + basic counters
GET /metrics          Prometheus metrics about the pipeline itself
GET /api/workloads    latest scored sample per workload/device
GET /api/summary      per-workload energy / emissions totals (last hour)
GET /api/alerts       recent alerts (firing and resolved)
GET /api/events       recent scored events, optionally ?workload_id=
GET /api/carbon       latest grid intensity per region
GET /api/stream       Server-Sent Events: every event, alert and carbon update
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Query, Request
from fastapi.responses import FileResponse, PlainTextResponse, StreamingResponse

from .pipeline import Pipeline

STATIC = Path(__file__).parent / "static"


def create_app(pipeline: Pipeline, run_pipeline: bool = True) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        task = asyncio.create_task(pipeline.run()) if run_pipeline else None
        app.state.pipeline_task = task
        yield
        if task:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task

    app = FastAPI(title="signalpipe", version="1.0.0", lifespan=lifespan)

    @app.get("/", include_in_schema=False)
    async def dashboard() -> FileResponse:
        return FileResponse(STATIC / "index.html")

    @app.get("/health")
    async def health() -> dict:
        task = app.state.pipeline_task
        m = pipeline.metrics
        return {
            "status": "ok" if task is None or not task.done() else "stopped",
            "telemetry_events": m.telemetry_in,
            "carbon_readings": m.carbon_in,
            "alerts_fired": m.alerts_fired,
            "active_alerts": len(pipeline.alerts.active_alerts()),
        }

    @app.get("/metrics", response_class=PlainTextResponse)
    async def metrics() -> str:
        pipeline.metrics.queue_depth = pipeline.queue.qsize()
        return pipeline.metrics.prometheus()

    @app.get("/api/workloads")
    async def workloads() -> list[dict]:
        return sorted(pipeline.latest.values(), key=lambda d: -d["score"])

    @app.get("/api/summary")
    async def summary(since_s: float = 3600) -> list[dict]:
        return await asyncio.to_thread(pipeline.store.workload_summary, since_s)

    @app.get("/api/alerts")
    async def alerts(limit: int = Query(50, le=500)) -> list[dict]:
        return await asyncio.to_thread(pipeline.store.recent_alerts, limit)

    @app.get("/api/events")
    async def events(workload_id: str | None = None,
                     limit: int = Query(200, le=5000)) -> list[dict]:
        return await asyncio.to_thread(pipeline.store.events, workload_id, limit)

    @app.get("/api/carbon")
    async def carbon() -> dict:
        return pipeline.carbon_latest

    @app.get("/api/stream")
    async def stream(request: Request) -> StreamingResponse:
        q = pipeline.subscribe()

        async def gen():
            try:
                yield "retry: 3000\n\n"
                while not await request.is_disconnected():
                    try:
                        msg = await asyncio.wait_for(q.get(), timeout=15)
                        yield f"event: {msg['type']}\ndata: {json.dumps(msg['data'])}\n\n"
                    except TimeoutError:
                        yield ": keep-alive\n\n"
            finally:
                pipeline.unsubscribe(q)

        return StreamingResponse(gen(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache"})

    return app
