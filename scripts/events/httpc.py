"""Small asyncio HTTP/1.1 client for the load tools: keep-alive pool, hard timeouts, no automatic retries."""

from __future__ import annotations

import asyncio
import json
from urllib.parse import urlsplit


class NoAnswer(Exception):  # noqa: N818
    """Refused, reset or timed out: the caller cannot know whether the request took effect."""


class Client:
    def __init__(self, base: str, timeout: float = 5.0):
        u = urlsplit(base)
        self.host, self.port, self.timeout = u.hostname, u.port, timeout
        self._idle: list[tuple[asyncio.StreamReader, asyncio.StreamWriter]] = []

    async def request(self, method: str, path: str, body=None, headers: dict | None = None):
        """Returns (status, headers, parsed JSON or None)."""
        raw = b"" if body is None else (body if isinstance(body, bytes) else json.dumps(body).encode())
        head = [f"{method} {path} HTTP/1.1", f"host: {self.host}:{self.port}", f"content-length: {len(raw)}"]
        if raw:
            head.append("content-type: application/json")
        head += [f"{k}: {v}" for k, v in (headers or {}).items()]
        data = ("\r\n".join(head) + "\r\n\r\n").encode() + raw
        conn = None
        try:
            async with asyncio.timeout(self.timeout):
                while self._idle:
                    conn = self._idle.pop()
                    if not conn[0].at_eof() and not conn[1].is_closing():
                        break
                    conn[1].close()
                    conn = None
                if conn is None:
                    conn = await asyncio.open_connection(self.host, self.port)
                r, w = conn
                w.write(data)
                lines = (await r.readuntil(b"\r\n\r\n")).decode("latin-1").split("\r\n")
                status = int(lines[0].split(" ", 2)[1])
                hd = {k.lower(): v.strip() for k, v in (x.split(":", 1) for x in lines[1:] if x)}
                payload = await r.readexactly(int(hd.get("content-length", 0)))
        except (OSError, asyncio.IncompleteReadError, asyncio.TimeoutError, ValueError, IndexError) as e:
            if conn:
                conn[1].close()
            raise NoAnswer(type(e).__name__) from None
        except asyncio.CancelledError:
            if conn:
                conn[1].close()
            raise
        if hd.get("connection", "").lower() == "close":
            w.close()
        else:
            self._idle.append(conn)
        try:
            return status, hd, json.loads(payload) if payload else None
        except ValueError:
            raise RuntimeError(f"{method} {path}: {status} with a body that is not JSON: {payload[:200]!r}") from None

    def close(self) -> None:
        for _, w in self._idle:
            w.close()
        self._idle.clear()
