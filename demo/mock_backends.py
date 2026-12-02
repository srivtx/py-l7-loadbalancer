"""Lightweight async HTTP/1.1 mock backend pool for demonstrating the load balancer."""

import asyncio
import json
import sys
from loadbalancer.http_parser import build_http_response, read_http_request


async def start_mock_backend(name: str, port: int, delay_sec: float = 0.0) -> asyncio.AbstractServer:
    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            req = await read_http_request(reader, timeout=5.0)
            if delay_sec > 0 and req.target != "/health":
                await asyncio.sleep(delay_sec)
            if req.target == "/health":
                body = json.dumps({"status": "ok", "backend": name}).encode("utf-8")
            else:
                body = json.dumps({
                    "backend": name,
                    "port": port,
                    "path": req.target,
                    "x_forwarded_for": req.headers.get("X-Forwarded-For", ""),
                }).encode("utf-8")
            writer.write(build_http_response(200, "OK", body))
            await writer.drain()
        except Exception:
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    return await asyncio.start_server(handle, "127.0.0.1", port)


async def main() -> None:
    ports = [int(p) for p in sys.argv[1:]] or [9001, 9002, 9003]
    servers = [await start_mock_backend(f"backend-{i+1}", p) for i, p in enumerate(ports)]
    print(f"Started {len(servers)} mock backends on ports: {ports}")
    await asyncio.gather(*(s.serve_forever() for s in servers))


if __name__ == "__main__":
    asyncio.run(main())
