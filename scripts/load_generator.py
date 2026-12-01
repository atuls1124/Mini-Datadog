"""Concurrent TCP/UDP load & anomaly simulator for benchmarking Mini-Datadog."""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import socket
import time
import urllib.request


async def send_tcp_burst(
    host: str,
    port: int,
    service: str,
    count: int,
    error_rate: float,
    base_latency: float,
    spike_latency: float,
) -> int:
    """Stream `count` newline-delimited JSON logs over a single persistent TCP socket."""
    reader, writer = await asyncio.open_connection(host, port)
    try:
        chunks: list[bytes] = []
        for idx in range(count):
            is_err = random.random() < error_rate
            payload = {
                "service": service,
                "level": "ERROR" if is_err else "INFO",
                "status_code": 503 if is_err else 200,
                "latency_ms": round(
                    spike_latency + random.uniform(0, 150)
                    if is_err
                    else base_latency + random.uniform(0, 35),
                    2,
                ),
                "message": f"load-gen tcp event #{idx}",
                "timestamp": time.time(),
            }
            chunks.append((json.dumps(payload) + "\n").encode("utf-8"))
            if len(chunks) >= 200:
                writer.write(b"".join(chunks))
                chunks.clear()
        if chunks:
            writer.write(b"".join(chunks))
        await writer.drain()
        return count
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


def send_udp_burst(
    host: str,
    port: int,
    service: str,
    count: int,
    error_rate: float,
) -> int:
    """Send `count` UDP log datagrams as fast as possible."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        for idx in range(count):
            is_err = random.random() < error_rate
            payload = {
                "service": service,
                "level": "ERROR" if is_err else "INFO",
                "status_code": 500 if is_err else 200,
                "latency_ms": round(random.uniform(10.0, 65.0), 2),
                "message": f"load-gen udp packet #{idx}",
                "timestamp": time.time(),
            }
            sock.sendto((json.dumps(payload) + "\n").encode("utf-8"), (host, port))
        return count
    finally:
        sock.close()


def fetch_stats(http_url: str) -> dict:
    with urllib.request.urlopen(f"{http_url}/api/stats", timeout=5) as resp:
        return json.loads(resp.read().decode("utf-8"))


async def run_benchmark(
    host: str,
    tcp_port: int,
    udp_port: int,
    http_url: str,
    total_tcp: int,
    total_udp: int,
    concurrency: int,
) -> None:
    print(f"=== Mini-Datadog Benchmark ({total_tcp} TCP + {total_udp} UDP) ===")
    per_worker = max(1, total_tcp // concurrency)

    t0 = time.perf_counter()
    tasks = [
        send_tcp_burst(
            host=host,
            port=tcp_port,
            service=f"worker-svc-{i % 3}",
            count=per_worker,
            error_rate=0.02,
            base_latency=22.0,
            spike_latency=180.0,
        )
        for i in range(concurrency)
    ]
    tcp_sent = sum(await asyncio.gather(*tasks))
    udp_sent = await asyncio.to_thread(
        send_udp_burst, host, udp_port, "edge-gateway", total_udp, 0.01
    )
    elapsed = time.perf_counter() - t0
    total_sent = tcp_sent + udp_sent
    rate = total_sent / max(elapsed, 0.001)
    print(f"Sent {total_sent} events in {elapsed:.3f}s ({rate:,.0f} events/sec)")

    # Wait briefly for async batch flusher to drain
    await asyncio.sleep(1.2)
    stats = fetch_stats(http_url)
    print("Engine stats:", json.dumps(stats["network"], indent=2))
    print("Backpressure:", json.dumps(stats["backpressure"], indent=2))
    print("Storage:", json.dumps(stats["storage"], indent=2))


def main() -> None:
    parser = argparse.ArgumentParser(description="Mini-Datadog Load & Anomaly Simulator")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--tcp-port", type=int, default=9000)
    parser.add_argument("--udp-port", type=int, default=9001)
    parser.add_argument("--http-url", default="http://127.0.0.1:8000")
    parser.add_argument("--tcp-count", type=int, default=6000)
    parser.add_argument("--udp-count", type=int, default=2000)
    parser.add_argument("--concurrency", type=int, default=6)
    args = parser.parse_args()

    asyncio.run(
        run_benchmark(
            host=args.host,
            tcp_port=args.tcp_port,
            udp_port=args.udp_port,
            http_url=args.http_url,
            total_tcp=args.tcp_count,
            total_udp=args.udp_count,
            concurrency=args.concurrency,
        )
    )


if __name__ == "__main__":
    main()
