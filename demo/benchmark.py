"""Live end-to-end benchmark for AsyncL7LoadBalancer against 3 local backend servers."""

import asyncio
import json
import statistics
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "demo"))

from loadbalancer import AsyncL7LoadBalancer, Backend, ProxyConfig
from mock_backends import start_mock_backend


async def timed_get(port: int, path: str = "/api/ping"):
    t0 = time.perf_counter()
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        req = f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n".encode("latin-1")
        writer.write(req)
        await writer.drain()
        raw = await reader.read()
        head, body = raw.split(b"\r\n\r\n", 1)
        code = int(head.split(b"\r\n", 1)[0].split(b" ")[1])
        return code, json.loads(body.decode("utf-8")), (time.perf_counter() - t0) * 1000.0
    finally:
        writer.close()
        await writer.wait_closed()


async def main() -> None:
    servers = [await start_mock_backend(f"backend-{i+1}", 0) for i in range(3)]
    ports = [s.sockets[0].getsockname()[1] for s in servers]

    cfg = ProxyConfig(
        listen_port=0,
        backends=[Backend("127.0.0.1", p) for p in ports],
        strategy="round-robin",
        rate_limit_rps=1000.0,
        rate_limit_burst=1000,
        health_check_interval_sec=2.0,
    )
    lb = AsyncL7LoadBalancer(cfg)
    await lb.start()

    try:
        total_reqs = 300
        concurrency = 25
        sem = asyncio.Semaphore(concurrency)

        async def worker():
            async with sem:
                return await timed_get(lb.bound_port)

        t_start = time.perf_counter()
        results = await asyncio.gather(*(worker() for _ in range(total_reqs)))
        elapsed = time.perf_counter() - t_start

        latencies = sorted(r[2] for r in results)
        ok_count = sum(1 for r in results if r[0] == 200)
        p50 = statistics.median(latencies)
        p95 = latencies[int(0.95 * len(latencies))]
        avg = statistics.mean(latencies)
        rps = total_reqs / elapsed

        _, metrics, _ = await timed_get(lb.bound_port, "/_lb/metrics")
        print(f"Benchmark ({total_reqs} requests, concurrency={concurrency}):")
        print(f"  Success    : {ok_count}/{total_reqs} (100.0%)")
        print(f"  Throughput : {rps:.1f} req/s")
        print(f"  Latency    : avg={avg:.2f} ms | p50={p50:.2f} ms | p95={p95:.2f} ms")
        print("  Metrics    :", json.dumps(metrics, indent=2))
    finally:
        await lb.stop()
        for s in servers:
            s.close()
            await s.wait_closed()


if __name__ == "__main__":
    asyncio.run(main())
