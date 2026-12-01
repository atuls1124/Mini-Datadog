"""Raw asyncio TCP/UDP socket ingestion engine, worker pool, and live pub/sub."""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import asdict
from typing import Any

from src.anomaly import SlidingWindowDetector
from src.config import EngineConfig
from src.framing import TCPStreamFramer, parse_log_payload
from src.models import LogEvent
from src.ring_buffer import BoundedRingBuffer
from src.storage import LogStorage

logger = logging.getLogger("mini_datadog.ingestion")


class _UDPLogProtocol(asyncio.DatagramProtocol):
    """Non-blocking UDP datagram receiver feeding the bounded ring buffer."""

    def __init__(self, engine: IngestionEngine) -> None:
        self._engine = engine

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        self._engine.handle_udp_datagram(data)


class IngestionEngine:
    """Coordinates TCP/UDP sockets, ring buffer workers, anomaly checks, and storage."""

    def __init__(self, config: EngineConfig | None = None) -> None:
        self.config = config or EngineConfig()
        self.ring_buffer: BoundedRingBuffer[LogEvent] = BoundedRingBuffer(
            capacity=self.config.ring_buffer_capacity,
            policy=self.config.backpressure_policy,  # type: ignore[arg-type]
        )
        self.detector = SlidingWindowDetector(
            window_seconds=self.config.window_seconds,
            error_rate_threshold=self.config.error_rate_threshold,
            p95_threshold_ms=self.config.p95_latency_threshold_ms,
            trigger_consecutive=self.config.trigger_consecutive_windows,
            resolve_consecutive=self.config.resolve_consecutive_windows,
            min_samples_for_alert=self.config.min_samples_for_alert,
        )
        self.storage = LogStorage(db_path=self.config.db_path)

        self._tcp_server: asyncio.AbstractServer | None = None
        self._udp_transport: asyncio.DatagramTransport | None = None
        self._tasks: list[asyncio.Task[None]] = []
        self._running = False

        self.tcp_port: int = self.config.tcp_port
        self.udp_port: int = self.config.udp_port
        self.tcp_received: int = 0
        self.udp_received: int = 0
        self.parse_errors: int = 0
        self.oversized_dropped: int = 0
        self.persisted_batches: int = 0
        self.active_tcp_connections: int = 0

        self._ws_subscribers: set[asyncio.Queue[dict[str, Any]]] = set()

    async def start(self) -> None:
        """Start SQLite storage, TCP/UDP listeners, workers, and evaluator loop."""
        if self._running:
            return
        self.storage.init_sync()
        self._running = True

        loop = asyncio.get_running_loop()
        self._tcp_server = await asyncio.start_server(
            self._handle_tcp_client,
            self.config.host,
            self.config.tcp_port,
        )
        tcp_sockets = self._tcp_server.sockets
        if tcp_sockets:
            self.tcp_port = tcp_sockets[0].getsockname()[1]

        transport, _ = await loop.create_datagram_endpoint(
            lambda: _UDPLogProtocol(self),
            local_addr=(self.config.host, self.config.udp_port),
        )
        self._udp_transport = transport
        sock = transport.get_extra_info("socket")
        if sock is not None:
            self.udp_port = sock.getsockname()[1]

        for idx in range(self.config.worker_count):
            self._tasks.append(
                asyncio.create_task(self._worker_loop(), name=f"log-worker-{idx}")
            )
        self._tasks.append(
            asyncio.create_task(self._evaluator_loop(), name="anomaly-evaluator")
        )
        logger.info(
            "IngestionEngine started (TCP:%s, UDP:%s)", self.tcp_port, self.udp_port
        )

    async def stop(self) -> None:
        """Gracefully drain pending logs and shut down listeners and workers."""
        self._running = False

        if self._tcp_server is not None:
            self._tcp_server.close()
            await self._tcp_server.wait_closed()
            self._tcp_server = None

        if self._udp_transport is not None:
            self._udp_transport.close()
            self._udp_transport = None

        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()

        # Drain any remaining buffered items on shutdown
        remaining = self.ring_buffer.pop_batch(self.config.ring_buffer_capacity)
        if remaining:
            for ev in remaining:
                self.detector.record(ev)
            await self.storage.insert_logs_batch(remaining)

        self.storage.close_sync()

    def handle_udp_datagram(self, data: bytes) -> None:
        """Parse one or more newline-separated JSON log lines from a UDP packet."""
        for line in data.splitlines():
            if not line.strip():
                continue
            event = parse_log_payload(line, protocol="UDP")
            if event is None:
                self.parse_errors += 1
            else:
                self.udp_received += 1
                self.ring_buffer.push(event)

    async def _handle_tcp_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        """Read arbitrary byte chunks from a TCP client using TCPStreamFramer."""
        framer = TCPStreamFramer(max_line_bytes=self.config.max_line_bytes)
        self.active_tcp_connections += 1
        try:
            while self._running:
                chunk = await reader.read(8192)
                if not chunk:
                    break
                parsed = framer.feed(chunk)
                self.parse_errors += parsed.parse_errors
                self.oversized_dropped += parsed.oversized_dropped
                for event in parsed.events:
                    self.tcp_received += 1
                    self.ring_buffer.push(event)
        except (ConnectionResetError, BrokenPipeError, asyncio.CancelledError):
            pass
        finally:
            self.active_tcp_connections = max(0, self.active_tcp_connections - 1)
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    async def _worker_loop(self) -> None:
        """Drain batches from the bounded ring buffer, update metrics, and flush to DB."""
        while self._running:
            try:
                batch = await self.ring_buffer.wait_and_pop_batch(
                    max_items=self.config.batch_size,
                    timeout=self.config.flush_interval_sec,
                )
                if not batch:
                    continue
                for event in batch:
                    self.detector.record(event)
                await self.storage.insert_logs_batch(batch)
                self.persisted_batches += 1
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Worker loop error")
                await asyncio.sleep(0.1)

    async def _evaluator_loop(self) -> None:
        """Evaluate 60-second sliding windows every second and push WebSocket updates."""
        tick_counter = 0
        while self._running:
            try:
                await asyncio.sleep(1.0)
                now = time.time()
                snapshots, incidents = self.detector.evaluate_all(now=now)
                tick_counter += 1

                # Persist metric snapshots every 5s or immediately on incident change
                if incidents or (tick_counter % 5 == 0 and snapshots):
                    await self.storage.insert_snapshots_and_incidents(
                        snapshots=snapshots,
                        incidents=incidents,
                        bucket_time=now,
                    )

                payload = await self.build_live_payload(snapshots=snapshots)
                self._broadcast_ws(payload)
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Evaluator loop error")

    async def build_live_payload(
        self,
        snapshots: list[Any] | None = None,
    ) -> dict[str, Any]:
        """Build JSON-serializable telemetry snapshot for REST and WebSocket clients."""
        if snapshots is None:
            snapshots, _ = self.detector.evaluate_all(now=time.time())
        buf = self.ring_buffer.stats()
        persisted_total = await self.storage.get_total_persisted_logs()
        incidents = await self.storage.get_incidents(limit=15)

        return {
            "timestamp": time.time(),
            "network": {
                "tcp_port": self.tcp_port,
                "udp_port": self.udp_port,
                "active_tcp_connections": self.active_tcp_connections,
                "tcp_received": self.tcp_received,
                "udp_received": self.udp_received,
                "parse_errors": self.parse_errors,
                "oversized_dropped": self.oversized_dropped,
            },
            "backpressure": asdict(buf),
            "storage": {
                "persisted_logs": persisted_total,
                "persisted_batches": self.persisted_batches,
            },
            "services": [asdict(s) for s in snapshots],
            "incidents": incidents,
        }

    def subscribe_ws(self) -> asyncio.Queue[dict[str, Any]]:
        """Register a bounded per-client queue for live WebSocket broadcasts."""
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=10)
        self._ws_subscribers.add(q)
        return q

    def unsubscribe_ws(self, q: asyncio.Queue[dict[str, Any]]) -> None:
        self._ws_subscribers.discard(q)

    def _broadcast_ws(self, payload: dict[str, Any]) -> None:
        for q in list(self._ws_subscribers):
            if q.full():
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                q.put_nowait(payload)
            except asyncio.QueueFull:
                pass
