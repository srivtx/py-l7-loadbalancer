# py-l7-loadbalancer — Async Layer-7 HTTP/1.1 Reverse Proxy & Load Balancer

An asynchronous **Layer-7 (HTTP/1.1) Reverse Proxy and Load Balancer** built from scratch over raw TCP sockets using Python's `asyncio` standard library (**zero external runtime dependencies**).

---

## Architecture

```text
                        ┌──────────────────────────────────────────────┐
   HTTP/1.1 Clients ───▶│        AsyncL7LoadBalancer (asyncio)         │
                        │  • Raw TCP/HTTP Parser & X-Forwarded-For     │
                        │  • Per-IP Token-Bucket Rate Limiter (429)    │
                        │  • Strategy Router (Round-Robin / Least-Conn)│
                        │  • Active Background Health Checker          │
                        │  • Automatic Failover + /_lb/metrics JSON    │
                        └──────┬───────────────┬───────────────┬───────┘
                               │               │               │
                               ▼               ▼               ▼
                          Backend 1       Backend 2       Backend 3
                       (127.0.0.1:9001)(127.0.0.1:9002)(127.0.0.1:9003)
```

---

## Key Networking Features

- **Pure-Python HTTP/1.1 Framing (`http_parser.py`)**: Parses request lines, headers, and `Content-Length` bodies directly from `asyncio.StreamReader`; injects `X-Forwarded-For` and `X-Forwarded-Proto` headers and returns `400 Bad Request` on malformed payloads.
- **Pluggable Routing Strategies (`strategies.py`)**:
  - **Round-Robin**: Distributes incoming traffic evenly across healthy upstream servers.
  - **Least-Connections**: Tracks live in-flight TCP connections per backend and routes new requests to the least-loaded server.
- **Active Health Checking & Automatic Failover (`health.py`, `proxy.py`)**: Periodically sends `GET /health` probes over TCP; removes failing backends after configurable consecutive failures, seamlessly fails over mid-request with zero dropped responses, and automatically restores recovered backends.
- **Per-Client-IP Rate Limiting (`rate_limiter.py`)**: Token-bucket algorithm enforcing configurable requests/sec and burst limits, returning `429 Too Many Requests` with `Retry-After`.
- **Live Observability (`GET /_lb/metrics`)**: Exposes real-time JSON metrics including uptime, total requests, rate-limited count, failover count, backend health, active connections, and average per-backend latency.

---

## Verified Benchmark & Test Results

### Automated Integration Tests (`python3 -m unittest discover -s tests -v`)
All **5 end-to-end integration tests** pass against live local TCP/HTTP backend servers in **0.96s**:
- `test_round_robin_distribution_and_xff` — verifies even 3-way distribution and `X-Forwarded-For` propagation
- `test_least_connections_prefers_fast_backend` — verifies active-connection-aware routing under slow vs. fast backends
- `test_failover_and_health_recovery` — kills a backend mid-flight, verifies zero-downtime failover, restarts it, and verifies automatic health recovery
- `test_rate_limiter_returns_429` — verifies token-bucket enforcement and `429 Too Many Requests`
- `test_503_when_all_backends_down_and_metrics_endpoint` — verifies `503 Service Unavailable` and `/_lb/metrics` JSON counters

### Live Concurrency Benchmark (`python3 demo/benchmark.py`)
300 HTTP/1.1 requests at concurrency 25 across 3 live backend servers:

| Metric | Measured Value |
| :--- | :---: |
| **Success Rate** | **300 / 300 (100.0%)** |
| **Throughput** | **3,081.6 req/s** |
| **Average Latency** | **7.26 ms** |
| **p50 Latency** | **6.82 ms** |
| **p95 Latency** | **10.62 ms** |
| **Backend Distribution** | **100 / 100 / 100** (exact even split) |

---

## Quick Start

```bash
# 1. Start 3 local mock backend servers (Terminal 1)
PYTHONPATH=src python3 demo/mock_backends.py 9001 9002 9003

# 2. Start the Layer-7 Load Balancer (Terminal 2)
PYTHONPATH=src python3 -m loadbalancer \
  --port 8080 \
  --backends 127.0.0.1:9001,127.0.0.1:9002,127.0.0.1:9003 \
  --strategy least-conn \
  --rate-limit 50 \
  --burst 100

# 3. Test requests & inspect live metrics (Terminal 3)
curl http://127.0.0.1:8080/api/hello
curl http://127.0.0.1:8080/_lb/metrics
```

### Run Tests & Benchmark
```bash
python3 -m unittest discover -s tests -v
python3 demo/benchmark.py
```

---

## Project Structure

```text
py-l7-loadbalancer/
├── README.md
├── pyproject.toml
├── src/loadbalancer/
│   ├── __init__.py
│   ├── __main__.py
│   ├── cli.py             # CLI entrypoint
│   ├── config.py          # Typed Backend & ProxyConfig dataclasses
│   ├── health.py          # Active async TCP/HTTP health checker
│   ├── http_parser.py     # Raw HTTP/1.1 request/response parser & serializer
│   ├── proxy.py           # Core AsyncL7LoadBalancer server & failover logic
│   ├── rate_limiter.py    # Per-IP token-bucket rate limiter
│   └── strategies.py      # Round-Robin & Least-Connections algorithms
├── demo/
│   ├── mock_backends.py   # Lightweight async HTTP backend pool
│   └── benchmark.py       # Concurrency & latency benchmark script
└── tests/
    └── test_loadbalancer.py  # End-to-end integration test suite
```
