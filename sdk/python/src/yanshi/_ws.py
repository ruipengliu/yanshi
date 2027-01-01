"""Pure-stdlib asyncio RFC 6455 WebSocket client for Yanshi Python Node SDK."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import os
import ssl
import struct
from urllib.parse import urlsplit

_WS_GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
_MAX_FRAME_BYTES = 16 << 20


def _xor_mask(data: bytes, mask: bytes) -> bytes:
    """Apply RFC 6455 4-byte XOR mask without a slow per-byte Python loop."""
    n = len(data)
    if n == 0:
        return b""
    repeated = (mask * ((n + 3) // 4))[:n]
    return (int.from_bytes(data, "big") ^ int.from_bytes(repeated, "big")).to_bytes(n, "big")


class WebSocketError(Exception):
    """Raised on WebSocket handshake or framing failure."""


class WebSocketClosed(WebSocketError):
    """Raised when the peer closes the WebSocket connection."""


class AsyncWebSocket:
    """Minimal RFC 6455 binary WebSocket client over asyncio streams."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._reader = reader
        self._writer = writer
        self._write_lock = asyncio.Lock()
        self._closed = False

    @classmethod
    async def connect(
        cls,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        ssl_context: ssl.SSLContext | None = None,
        timeout: float = 15.0,
    ) -> AsyncWebSocket:
        parsed = urlsplit(url)
        if parsed.scheme not in ("ws", "wss"):
            raise WebSocketError(f"unsupported websocket scheme: {parsed.scheme}")
        host = parsed.hostname
        if not host:
            raise WebSocketError("websocket url missing hostname")
        is_tls = parsed.scheme == "wss"
        port = parsed.port or (443 if is_tls else 80)
        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"

        ctx = ssl_context or (ssl.create_default_context() if is_tls else None)
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port, ssl=ctx, limit=_MAX_FRAME_BYTES),
            timeout=timeout,
        )
        try:
            key = base64.b64encode(os.urandom(16)).decode("ascii")
            host_fmt = f"[{host}]" if ":" in host else host
            host_hdr = f"{host_fmt}:{port}" if parsed.port else host_fmt
            req_lines = [
                f"GET {path} HTTP/1.1",
                f"Host: {host_hdr}",
                "Upgrade: websocket",
                "Connection: Upgrade",
                f"Sec-WebSocket-Key: {key}",
                "Sec-WebSocket-Version: 13",
            ]
            for k, v in (headers or {}).items():
                req_lines.append(f"{k}: {v}")
            req_lines.append("")
            req_lines.append("")
            writer.write("\r\n".join(req_lines).encode("utf-8"))
            await asyncio.wait_for(writer.drain(), timeout=timeout)

            raw_status = await asyncio.wait_for(reader.readline(), timeout=timeout)
            if not raw_status:
                raise WebSocketError("eof during websocket handshake")
            status_parts = raw_status.decode("latin-1").strip().split(" ", 2)
            if len(status_parts) < 2 or status_parts[1] != "101":
                raise WebSocketError(f"websocket handshake rejected: {raw_status.decode('latin-1').strip()}")

            resp_headers: dict[str, str] = {}
            while True:
                line = await asyncio.wait_for(reader.readline(), timeout=timeout)
                if line in (b"\r\n", b"\n", b""):
                    break
                name, sep, val = line.decode("latin-1").partition(":")
                if sep:
                    resp_headers[name.strip().lower()] = val.strip()

            expected_accept = base64.b64encode(hashlib.sha1(key.encode("ascii") + _WS_GUID).digest()).decode("ascii")
            if resp_headers.get("sec-websocket-accept") != expected_accept:
                raise WebSocketError("invalid Sec-WebSocket-Accept header")
            return cls(reader, writer)
        except Exception:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
            raise

    async def send_binary(self, payload: bytes) -> None:
        await self._send_frame(0x2, payload)

    async def _send_frame(self, opcode: int, payload: bytes) -> None:
        if self._closed:
            raise WebSocketClosed("websocket is closed")
        mask = os.urandom(4)
        header = bytearray([0x80 | opcode])
        n = len(payload)
        if n < 126:
            header.append(0x80 | n)
        elif n < 65536:
            header.append(0x80 | 126)
            header += struct.pack("!H", n)
        else:
            header.append(0x80 | 127)
            header += struct.pack("!Q", n)
        header += mask
        masked = _xor_mask(payload, mask)
        async with self._write_lock:
            self._writer.write(bytes(header) + masked)
            await self._writer.drain()

    async def recv_binary(self) -> bytes:
        chunks: list[bytes] = []
        total = 0
        expecting_continuation = False
        while True:
            hdr = await self._read_exact(2)
            b0, b1 = hdr[0], hdr[1]
            if b0 & 0x70:
                raise WebSocketError("non-zero reserved WebSocket bits")
            fin = (b0 & 0x80) != 0
            opcode = b0 & 0x0F
            masked = (b1 & 0x80) != 0
            length = b1 & 0x7F
            if opcode >= 0x8 and (not fin or length > 125):
                raise WebSocketError("invalid fragmented or oversized control frame")
            if length == 126:
                (length,) = struct.unpack("!H", await self._read_exact(2))
            elif length == 127:
                (length,) = struct.unpack("!Q", await self._read_exact(8))
            if length > _MAX_FRAME_BYTES or total + length > _MAX_FRAME_BYTES:
                raise WebSocketError("websocket frame exceeds maximum size")
            mask_key = await self._read_exact(4) if masked else b""
            data = await self._read_exact(length) if length else b""
            if masked:
                data = _xor_mask(data, mask_key)

            if opcode == 0x8:  # Close
                await self.close()
                raise WebSocketClosed("peer closed websocket")
            if opcode == 0x9:  # Ping
                await self._send_frame(0xA, data)
                continue
            if opcode == 0xA:  # Pong
                continue
            if opcode == 0x0:  # Continuation
                if not expecting_continuation:
                    raise WebSocketError("unexpected continuation frame")
                chunks.append(data)
                total += len(data)
                if fin:
                    return b"".join(chunks)
                continue
            if opcode not in (0x1, 0x2):
                raise WebSocketError(f"unsupported websocket opcode {opcode}")
            if expecting_continuation:
                raise WebSocketError("interleaved data frame")
            chunks.append(data)
            total += len(data)
            if fin:
                return b"".join(chunks)
            expecting_continuation = True

    async def _read_exact(self, n: int) -> bytes:
        try:
            return await self._reader.readexactly(n)
        except asyncio.IncompleteReadError as exc:
            self._closed = True
            raise WebSocketClosed("websocket EOF") from exc

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            async with self._write_lock:
                # Best-effort masked Close frame (normal closure 1000).
                mask = os.urandom(4)
                payload = struct.pack("!H", 1000)
                masked = _xor_mask(payload, mask)
                self._writer.write(bytes([0x88, 0x82]) + mask + masked)
                await self._writer.drain()
        except Exception:
            pass
        self._writer.close()
        try:
            await self._writer.wait_closed()
        except Exception:
            pass
