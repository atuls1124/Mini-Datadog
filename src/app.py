"""FastAPI application exposing live WebSocket telemetry, REST APIs, and dashboard."""

from __future__ import annotations

import asyncio
import json
import random
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from src.config import EngineConfig
from src.ingestion import IngestionEngine

STATIC_DIR = Path(__file__).resolve().parent / "static"


class SimulationRequest(BaseModel):
    """Parameters for injecting synthetic TCP traffic directly from the UI."""

    service_name: str = Field(default="payment-api", min_length=1, max_length=64)
    count: int = Field(default=60, ge=1, le=5000)
    error_ratio: float = Field(default=0.35, ge=0.0, le=1.0)
    high_latency_ms: float = Field(default=680.0, ge=1.0, le=10000.0)


def create_app(config: EngineConfig | None = None) -> FastAPI:
    """Application factory enabling isolated test instances."""
    engine = IngestionEngine(config=config)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.engine = engine
        await engine.start()
        try:
            yield
        finally:
            await engine.stop()

    app = FastAPI(
        title="Mini-Datadog: Log & Network Anomaly Engine",
        version="1.0.0",
        lifespan=lifespan,
    )
    app.state.engine = engine

    if STATIC_DIR.exists():
        app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    @app.get("/")
    async def dashboard() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    @app.get("/health")
    async def health() -> dict[str, Any]:
        return {
            "status": "ok",
            "tcp_port": engine.tcp_port,
            "udp_port": engine.udp_port,
        }

    @app.get("/api/stats")
    async def get_stats() -> dict[str, Any]:
        return await engine.build_live_payload()

    @app.get("/api/logs")
    async def get_logs(
        limit: int = Query(default=50, ge=1, le=500),
        service: str | None = Query(default=None),
    ) -> dict[str, Any]:
        logs = await engine.storage.get_recent_logs(limit=limit, service_name=service)
        return {"logs": logs}

    @app.get("/api/metrics")
    async def get_metrics(
        service: str | None = Query(default=None),
        limit: int = Query(default=60, ge=1, le=500),
    ) -> dict[str, Any]:
        history = await engine.storage.get_metrics_history(
            service_name=service, limit=limit
        )
        return {"metrics": history}

    @app.get("/api/incidents")
    async def get_incidents(
        limit: int = Query(default=50, ge=1, le=200),
    ) -> dict[str, Any]:
        incidents = await engine.storage.get_incidents(limit=limit)
        return {"incidents": incidents}

    @app.post("/api/simulate/traffic")
    async def simulate_traffic(req: SimulationRequest) -> dict[str, Any]:
        """Send synthetic TCP log traffic into the local TCP listener for live demos."""
        target_host = "127.0.0.1"
        reader, writer = await asyncio.open_connection(target_host, engine.tcp_port)
        try:
            for idx in range(req.count):
                is_err = random.random() < req.error_ratio
                payload = {
                    "service": req.service_name,
                    "level": "ERROR" if is_err else "INFO",
                    "status_code": 502 if is_err else 200,
                    "latency_ms": round(
                        req.high_latency_ms + random.uniform(0, 120)
                        if is_err
                        else random.uniform(12.0, 85.0),
                        2,
                    ),
                    "message": (
                        f"upstream gateway timeout #{idx}"
                        if is_err
                        else f"request completed #{idx}"
                    ),
                    "timestamp": time.time(),
                }
                writer.write((json.dumps(payload) + "\n").encode("utf-8"))
            await writer.drain()
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

        return {"sent": req.count, "service": req.service_name, "protocol": "TCP"}

    @app.websocket("/ws/live")
    async def ws_live(websocket: WebSocket) -> None:
        await websocket.accept()
        queue = engine.subscribe_ws()
        try:
            initial = await engine.build_live_payload()
            await websocket.send_json(initial)
            while True:
                payload = await queue.get()
                await websocket.send_json(payload)
        except WebSocketDisconnect:
            pass
        finally:
            engine.unsubscribe_ws(queue)

    return app


app = create_app()
