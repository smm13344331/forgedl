"""Length-prefixed frames on the service's Unix socket.

The service's IPC socket carries one frame, for requests, replies and the
event stream alike:

    4 bytes   payload length, unsigned, big-endian
    4 bytes   message type, unsigned, little-endian
    N bytes   payload: one JSON object, UTF-8

This module is the one place that encodes and reads that frame. The IPC server
and clients (``ipc.py``, ``client.py``, ``async_client.py``) and the event
stream (``stream.py``) all use it.

Reading from a blocking socket waits with ``poll`` rather than the socket's own
timeout, so a thread that reads never changes the timeout another thread's
``sendall`` runs under.
"""

from __future__ import annotations

import asyncio
import json
import select
import socket
import struct
import time

FRAME_HEADER_SIZE = 8  # 4 bytes length + 4 bytes type

# Largest payload the IPC server accepts in a request (1 MB).
MAX_FRAME_SIZE = 1048576

# Once a frame has started to arrive, the rest of it must follow within this
# many seconds; a frame cut short leaves the stream out of step.
FRAME_REST_TIMEOUT = 5.0


class FrameError(Exception):
    """A frame that cannot be read: too long, cut short or not JSON."""


class FrameTimeout(TimeoutError):
    """No frame arrived within the time allowed.

    Nothing was consumed, so the stream is still in step and the caller may
    read again.
    """


class ConnectionClosed(ConnectionError):
    """The peer closed the connection (or the socket was closed locally)."""


def encode_frame(msg_type: int, message: dict, max_size: int | None = None) -> bytes:
    """Encode ``message`` as one frame of type ``msg_type``.

    :raises ValueError: when ``max_size`` is given and the payload exceeds it.
    """
    payload = json.dumps(message).encode("utf-8")
    if max_size is not None and len(payload) > max_size:
        raise ValueError(f"Payload too large: {len(payload)} bytes")
    return struct.pack(">I", len(payload)) + struct.pack("<I", msg_type) + payload


def decode_header(header: bytes) -> tuple[int, int]:
    """Return ``(payload_length, msg_type)`` from an 8-byte frame header."""
    length = struct.unpack(">I", header[:4])[0]
    msg_type = struct.unpack("<I", header[4:8])[0]
    return length, msg_type


def decode_payload(payload: bytes) -> dict:
    """Decode a frame's JSON payload; an empty payload is ``{}``.

    :raises FrameError: when the payload is not valid UTF-8 JSON.
    """
    if not payload:
        return {}
    try:
        return json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise FrameError(f"Invalid JSON: {exc}") from exc


def _wait_readable(sock: socket.socket, timeout: float) -> bool:
    """Wait up to ``timeout`` seconds for ``sock`` to have data or EOF."""
    poller = select.poll()
    try:
        poller.register(sock, select.POLLIN)
    except ValueError as exc:  # the socket was closed: its fileno is -1
        raise ConnectionClosed("socket closed") from exc
    return bool(poller.poll(max(0.0, timeout) * 1000))


def _fill(sock: socket.socket, buf: bytearray, size: int, deadline: float) -> None:
    """Receive into ``buf`` until it holds ``size`` bytes or ``deadline`` passes.

    :raises FrameTimeout: when the deadline passes first (``buf`` keeps what
        arrived).
    :raises ConnectionClosed: when the peer closes first.
    """
    while len(buf) < size:
        if not _wait_readable(sock, deadline - time.monotonic()):
            raise FrameTimeout(f"timed out with {len(buf)} of {size} bytes")
        chunk = sock.recv(size - len(buf))
        if not chunk:
            raise ConnectionClosed("connection closed by peer")
        buf += chunk


def read_exact(sock: socket.socket, size: int, timeout: float) -> bytes:
    """Read exactly ``size`` bytes from ``sock`` within ``timeout`` seconds.

    :raises FrameTimeout: when the bytes do not all arrive in time. What did
        arrive is lost, so use :func:`read_frame` to read whole frames.
    :raises ConnectionClosed: when the peer closes first.
    """
    buf = bytearray()
    _fill(sock, buf, size, time.monotonic() + timeout)
    return bytes(buf)


def read_frame(
    sock: socket.socket,
    timeout: float,
    *,
    rest_timeout: float = FRAME_REST_TIMEOUT,
    max_size: int | None = None,
) -> tuple[int, bytes]:
    """Read one whole frame from ``sock``; return ``(msg_type, payload)``.

    Waits up to ``timeout`` seconds for the frame to start. Once it has
    started, the rest of it must arrive within ``rest_timeout`` seconds.

    :raises FrameTimeout: when no frame started within ``timeout``; nothing
        was consumed and the caller may read again.
    :raises FrameError: when the frame was cut short or is longer than
        ``max_size``; the stream is out of step and the connection should go.
    :raises ConnectionClosed: when the peer closes.
    :raises OSError: when the socket fails.
    """
    header = bytearray()
    try:
        _fill(sock, header, FRAME_HEADER_SIZE, time.monotonic() + timeout)
    except FrameTimeout:
        if not header:
            raise
        # The frame has started: give the rest of it rest_timeout.

    rest_deadline = time.monotonic() + rest_timeout
    try:
        _fill(sock, header, FRAME_HEADER_SIZE, rest_deadline)
        length, msg_type = decode_header(header)
        if max_size is not None and length > max_size:
            raise FrameError(f"Length exceeds maximum: {length}")
        payload = bytearray()
        _fill(sock, payload, length, rest_deadline)
    except FrameTimeout as exc:
        raise FrameError(f"Frame cut short: {exc}") from exc
    return msg_type, bytes(payload)


async def read_frame_async(
    reader: asyncio.StreamReader, max_size: int | None = MAX_FRAME_SIZE
) -> tuple[int, bytes]:
    """Read one whole frame from an asyncio stream; return ``(msg_type, payload)``.

    :raises asyncio.IncompleteReadError: when the stream ends mid-frame.
    :raises FrameError: when the frame is longer than ``max_size``.
    """
    header = await reader.readexactly(FRAME_HEADER_SIZE)
    length, msg_type = decode_header(header)
    if max_size is not None and length > max_size:
        raise FrameError(f"Length exceeds maximum: {length}")
    payload = await reader.readexactly(length) if length else b""
    return msg_type, payload
