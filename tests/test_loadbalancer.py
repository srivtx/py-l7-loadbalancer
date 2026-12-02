import asyncio
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "demo"))

from loadbalancer import AsyncL7LoadBalancer, Backend, ProxyConfig
from mock_backends import start_mock_backend


async def http_get(host: str, port: int, path: str = "/api/test"):
    reader, writer = await asyncio.open_connection(host, port)
    try:
        req = f"GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\n\r\n".encode("latin-1")
        writer.write(req)
        await writer.drain()
        raw = await reader.read()
        head, body = raw.split(b"\r\n\r\n", 1)
        status_code = int(head.split(b"\r\n", 1)[0].split(b" ")[1])
        return status_code, json.loads(body.decode("utf-8"))
    finally:
        writer.close()
        await writer.wait_closed()


class TestAsyncL7LoadBalancer(unittest.IsolatedAsyncioTestCase):
    async def test_round_robin_distribution_and_xff(self):
        s1 = await start_mock_backend("backend-1", 0)
        s2 = await start_mock_backend("backend-2", 0)
        s3 = await start_mock_backend("backend-3", 0)
        p1, p2, p3 = [s.sockets[0].getsockname()[1] for s in (s1, s2, s3)]

        cfg = ProxyConfig(
            listen_port=0,
            backends=[Backend("127.0.0.1", p1), Backend("127.0.0.1", p2), Backend("127.0.0.1", p3)],
            strategy="round-robin",
            health_check_interval_sec=5.0,
        )
        lb = AsyncL7LoadBalancer(cfg)
        await lb.start()
        try:
            seen = []
            for _ in range(9):
                code, data = await http_get("127.0.0.1", lb.bound_port, "/api/items")
                self.assertEqual(code, 200)
                self.assertEqual(data["x_forwarded_for"], "127.0.0.1")
                seen.append(data["backend"])
            self.assertEqual(seen.count("backend-1"), 3)
            self.assertEqual(seen.count("backend-2"), 3)
            self.assertEqual(seen.count("backend-3"), 3)
        finally:
            await lb.stop()
            for s in (s1, s2, s3):
                s.close()
                await s.wait_closed()

    async def test_least_connections_prefers_fast_backend(self):
        slow = await start_mock_backend("slow-backend", 0, delay_sec=0.15)
        fast = await start_mock_backend("fast-backend", 0, delay_sec=0.0)
        p_slow = slow.sockets[0].getsockname()[1]
        p_fast = fast.sockets[0].getsockname()[1]

        cfg = ProxyConfig(
            listen_port=0,
            backends=[Backend("127.0.0.1", p_slow), Backend("127.0.0.1", p_fast)],
            strategy="least-conn",
            health_check_interval_sec=5.0,
        )
        lb = AsyncL7LoadBalancer(cfg)
        await lb.start()
        try:
            # First wave occupies slow-backend while fast-backend finishes immediately
            wave1 = [asyncio.create_task(http_get("127.0.0.1", lb.bound_port)) for _ in range(4)]
            await asyncio.sleep(0.04)
            # Second wave arrives while slow-backend still has active connections
            wave2 = [asyncio.create_task(http_get("127.0.0.1", lb.bound_port)) for _ in range(6)]
            results = await asyncio.gather(*wave1, *wave2)
            backends_hit = [data["backend"] for code, data in results if code == 200]
            self.assertEqual(len(backends_hit), 10)
            self.assertGreater(backends_hit.count("fast-backend"), backends_hit.count("slow-backend"))
        finally:
            await lb.stop()
            for s in (slow, fast):
                s.close()
                await s.wait_closed()

    async def test_failover_and_health_recovery(self):
        s1 = await start_mock_backend("backend-1", 0)
        s2 = await start_mock_backend("backend-2", 0)
        p1, p2 = s1.sockets[0].getsockname()[1], s2.sockets[0].getsockname()[1]

        cfg = ProxyConfig(
            listen_port=0,
            backends=[Backend("127.0.0.1", p1), Backend("127.0.0.1", p2)],
            strategy="round-robin",
            health_check_interval_sec=0.25,
            unhealthy_threshold=1,
        )
        lb = AsyncL7LoadBalancer(cfg)
        await lb.start()
        try:
            # Kill backend-1 mid-flight; requests should seamlessly fail over to backend-2
            s1.close()
            await s1.wait_closed()
            for _ in range(4):
                code, data = await http_get("127.0.0.1", lb.bound_port)
                self.assertEqual(code, 200)
                self.assertEqual(data["backend"], "backend-2")
            self.assertFalse(cfg.backends[0].healthy)

            # Restart backend-1 on same port and verify automatic health recovery
            s1_restarted = await start_mock_backend("backend-1", p1)
            try:
                await asyncio.sleep(0.6)
                self.assertTrue(cfg.backends[0].healthy)
            finally:
                s1_restarted.close()
                await s1_restarted.wait_closed()
        finally:
            await lb.stop()
            s2.close()
            await s2.wait_closed()

    async def test_rate_limiter_returns_429(self):
        s1 = await start_mock_backend("backend-1", 0)
        p1 = s1.sockets[0].getsockname()[1]
        cfg = ProxyConfig(
            listen_port=0,
            backends=[Backend("127.0.0.1", p1)],
            rate_limit_rps=1.0,
            rate_limit_burst=3,
            health_check_interval_sec=5.0,
        )
        lb = AsyncL7LoadBalancer(cfg)
        await lb.start()
        try:
            codes = []
            for _ in range(6):
                code, _ = await http_get("127.0.0.1", lb.bound_port)
                codes.append(code)
            self.assertEqual(codes[:3], [200, 200, 200])
            self.assertIn(429, codes[3:])
        finally:
            await lb.stop()
            s1.close()
            await s1.wait_closed()

    async def test_503_when_all_backends_down_and_metrics_endpoint(self):
        cfg = ProxyConfig(
            listen_port=0,
            backends=[Backend("127.0.0.1", 59999, healthy=False)],
            health_check_interval_sec=5.0,
        )
        lb = AsyncL7LoadBalancer(cfg)
        await lb.start()
        try:
            code, data = await http_get("127.0.0.1", lb.bound_port, "/api/test")
            self.assertEqual(code, 503)
            self.assertIn("No healthy backend", data["error"])

            m_code, metrics = await http_get("127.0.0.1", lb.bound_port, "/_lb/metrics")
            self.assertEqual(m_code, 200)
            self.assertEqual(metrics["total_requests"], 1)
            self.assertEqual(metrics["bad_gateway_errors"], 1)
        finally:
            await lb.stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)
