"""End-to-end integration tests: TCP/UDP sockets -> RingBuffer -> SQLite -> FastAPI."""

import asyncio
import json
import socket
import time

import httpx
import pytest

from src.app import create_app
from src.config import EngineConfig


@pytest.mark.asyncio
async def test_tcp_udp_ingestion_and_api_end_to_end(tmp_path):
    db_file = tmp_path / "test_telemetry.db"
    cfg = EngineConfig(
        host="127.0.0.1",
        tcp_port=0,
        udp_port=0,
        ring_buffer_capacity=1000,
        batch_size=50,
        flush_interval_sec=0.1,
        db_path=str(db_file),
    )
    app = create_app(config=cfg)
    engine = app.state.engine

    await engine.start()
    try:
        # 1. Stream partial + multi-line TCP frames
        reader, writer = await asyncio.open_connection("127.0.0.1", engine.tcp_port)
        msg1 = json.dumps(
            {
                "service": "orders-api",
                "level": "INFO",
                "latency_ms": 34.5,
                "status_code": 200,
                "message": "order created",
                "timestamp": time.time(),
            }
        ).encode("utf-8")
        writer.write(msg1[:18])
        await writer.drain()
        await asyncio.sleep(0.02)
        writer.write(msg1[18:] + b"\n")
        await writer.drain()
        writer.close()
        await writer.wait_closed()

        # 2. Send UDP datagram
        udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        udp_payload = json.dumps(
            {
                "service": "edge-proxy",
                "level": "ERROR",
                "latency_ms": 612.0,
                "status_code": 502,
                "message": "upstream reset",
                "timestamp": time.time(),
            }
        ).encode("utf-8")
        udp_sock.sendto(udp_payload + b"\n", ("127.0.0.1", engine.udp_port))
        udp_sock.close()

        # Wait for worker batch flush
        await asyncio.sleep(0.35)

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            health = await client.get("/health")
            assert health.status_code == 200

            stats = (await client.get("/api/stats")).json()
            assert stats["network"]["tcp_received"] == 1
            assert stats["network"]["udp_received"] == 1
            assert stats["storage"]["persisted_logs"] == 2

            logs = (await client.get("/api/logs?limit=10")).json()["logs"]
            services = {row["service_name"] for row in logs}
            assert services == {"orders-api", "edge-proxy"}
    finally:
        await engine.stop()
