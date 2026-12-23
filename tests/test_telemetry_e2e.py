"""End-to-end live telemetry integration tests for the full pipeline.

These tests stand up an *isolated* DownloadService + IPC server pointed at a
temp DB, submit a download through the real IPC contract, and verify that live
progress, chunk telemetry, and lifecycle events flow all the way to the client
while a real transfer is in flight.
"""
import asyncio
import json
import os
import socket
import struct
import tempfile
import time
from pathlib import Path

import pytest
from aiohttp import web

from forgedl.service.lifecycle import ServiceLifecycle
from forgedl.service.download_handler import DownloadService
from forgedl.service.ipc import IPCServer, IPCProtocol


@pytest.fixture
async def slow_stream_server():
    payload = bytes((j) % 251 for j in range(6 * 1024 * 1024))

    async def handler(request):
        cl = len(payload)

        # Metadata probe (HEAD). Return headers only so the service can read
        # the total size without transferring the body.
        if request.method == "HEAD":
            resp = web.StreamResponse(
                status=200,
                headers={
                    "Content-Length": str(cl),
                    "ETag": "slow",
                },
            )
            await resp.prepare(request)
            return resp

        # Body transfer. A client that sends a ``Range`` header must receive
        # ``206 Partial Content`` with a matching ``Content-Range`` so the
        # downloader's range support is honoured and the file is split into
        # multiple parallel chunks. Without the ``206`` status the downloader
        # sees HTTP 200, concludes Range is unsupported, and falls back to the
        # serial single-file path -- which never plans chunks.
        start, end = 0, cl - 1
        if rng := request.headers.get("Range"):
            if rng.startswith("bytes="):
                spec = rng[len("bytes="):].split("-", 1)
                start = int(spec[0])
                end = int(spec[1]) if spec[1] else cl - 1

        body = payload[start:end + 1]
        status = 206 if request.headers.get("Range") else 200
        resp = web.StreamResponse(
            status=status,
            headers={
                "Content-Length": str(len(body)),
                "Content-Range": f"bytes {start}-{end}/{cl}",
                "ETag": "slow",
            },
        )
        await resp.prepare(request)
        bs = 64 * 1024
        for i in range(0, len(body), bs):
            await resp.write(body[i:i + bs])
            await asyncio.sleep(0.02)
        return resp

    app = web.Application()
    app.router.add_get("/{p:.*}", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    return f"http://127.0.0.1:{port}"


@pytest.fixture
async def isolated_service(tmp_path):
    runtime = tmp_path / "rt"
    runtime.mkdir(parents=True, exist_ok=True)
    lifecycle = ServiceLifecycle(str(runtime))
    assert lifecycle.acquire_singleton_lock()
    svc = DownloadService(lifecycle, runtime)
    await svc.initialize()
    shutdown = asyncio.Event()
    ipc = IPCServer(lifecycle.get_socket_path(), lambda: svc)
    svc.set_ipc_server(ipc)
    ipc.set_state_provider(svc.get_snapshot)
    await ipc.start()
    asyncio.ensure_future(ipc.run())
    await asyncio.sleep(0.3)  # let server settle
    yield lifecycle
    shutdown.set()
    try:
        await svc.shutdown()
    except Exception:
        pass
    lifecycle.release_singleton_lock()


def _read_reply(sock, expected_id):
    """Read IPC frames from ``sock`` until the response for ``expected_id``
    arrives, discarding any ``INITIAL_SYNC`` event the server pushes on
    connect (which is delivered before the request reply).
    """
    while True:
        buf = b""
        while len(buf) < 8:
            chunk = sock.recv(8 - len(buf))
            if not chunk:
                return None
            buf += chunk
        length = struct.unpack(">I", buf[:4])[0]

        body = b""
        while len(body) < length:
            chunk = sock.recv(length - len(body))
            if not chunk:
                return None
            body += chunk

        msg = json.loads(body if length else b"{}")
        if msg.get("id") == expected_id and "result" in msg:
            return msg


async def _add_download(lifecycle, url):
    """Send ADD_DOWNLOAD and return the download_id."""
    import threading

    loop = asyncio.get_running_loop()
    reply = loop.create_future()

    out_dir = Path(tempfile.mkdtemp(prefix="fde2e-"))
    out_file = out_dir / "f.bin"
    def worker():
        payload = json.dumps({
            "id": "s", "method": "ADD_DOWNLOAD",
            "params": {"url": url, "output_path": str(out_file)},
        }).encode()
        try:
            s = socket.socket(socket.AF_UNIX)
            s.settimeout(10)
            s.connect(str(lifecycle.get_socket_path()))
            s.sendall(
                struct.pack(">I", len(payload))
                + struct.pack("<I", 1)
                + payload
            )
            response = _read_reply(s, "s")
            s.close()
            if response is None:
                raise RuntimeError(
                    "IPC server closed the connection before replying"
                )
            download_id = response["result"]["download_id"]
            if not reply.done():
                loop.call_soon_threadsafe(reply.set_result, download_id)
        except BaseException as exc:
            if not reply.done():
                loop.call_soon_threadsafe(reply.set_exception, exc)

    thread = threading.Thread(target=worker, daemon=True)
    thread.start()
    return await reply


async def _read_one_event(reader, timeout=1.0):
    try:
        header = await asyncio.wait_for(reader.readexactly(8), timeout=timeout)
    except (asyncio.IncompleteReadError, asyncio.TimeoutError):
        return None
    length = struct.unpack(">I", header[:4])[0]
    mtype = struct.unpack("<I", header[4:8])[0]
    payload = await reader.readexactly(length) if length else b"{}"
    return mtype, json.loads(payload)


def _read_event_dict(sock, timeout=1.0):
    """Read a single event dictionary from socket."""
    sock.settimeout(timeout)
    try:
        header = sock.recv(8)
        if len(header) < 8:
            return None
        length = struct.unpack(">I", header[:4])[0]
        mtype = struct.unpack("<I", header[4:8])[0]
        if mtype != 3:  # IPC_TYPE_EVENT
            return None
        payload = b""
        while len(payload) < length:
            chunk = sock.recv(length - len(payload))
            if not chunk:
                break
            payload += chunk
        return json.loads(payload.decode("utf-8")) if payload else None
    except Exception:
        return None


async def test_cli_watch_flows(isolated_service, slow_stream_server):
    """Test that progress events flow to a client connected via raw socket."""
    lifecycle = isolated_service
    dl_id = await _add_download(lifecycle, f"{slow_stream_server}/f.bin")

    reader, writer = await asyncio.open_unix_connection(str(lifecycle.get_socket_path()))
    await _read_one_event(reader, timeout=1.0)  # INITIAL_SYNC

    seen_bytes = []
    status = None
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        ev = await _read_one_event(reader, timeout=1.0)
        if ev is None:
            continue
        mtype, msg = ev
        if mtype != 3:
            continue
        if (msg.get("event") == "DOWNLOAD_PROGRESS"
                and msg["data"].get("download_id") == dl_id):
            d = msg["data"]
            seen_bytes.append(d["downloaded_bytes"])
            status = d["status"]
            if status == "completed":
                break

    writer.close()
    try:
        await writer.wait_closed()
    except Exception:
        pass

    increases = sum(
        1 for a, b in zip(seen_bytes, seen_bytes[1:]) if b > a
    )
    assert len(seen_bytes) >= 2, f"too few progress events: {len(seen_bytes)}"
    assert increases >= 1, f"bytes never increased: {seen_bytes[:10]}"
    assert seen_bytes[-1] == 6 * 1024 * 1024, f"final bytes {seen_bytes[-1]} != 6MiB"


async def test_chunk_events_flows(isolated_service, slow_stream_server):
    """Test that chunk-level events are delivered."""
    lifecycle = isolated_service
    dl_id = await _add_download(lifecycle, f"{slow_stream_server}/g.bin")

    # Use async socket to connect and read events
    reader, writer = await asyncio.open_unix_connection(str(lifecycle.get_socket_path()))
    
    # Read INITIAL_SYNC
    await _read_one_event(reader, timeout=2.0)

    chunk_events = []
    progress_events = []
    start_time = time.monotonic()

    while time.monotonic() - start_time < 30:
        ev = await _read_one_event(reader, timeout=2.0)
        if ev is None:
            continue
        mtype, msg = ev
        if mtype != 3:  # IPC_TYPE_EVENT
            continue

        if msg.get("event") == "DOWNLOAD_PROGRESS":
            progress_events.append(msg)
        elif msg.get("event") == "CHUNK_PROGRESS":
            if msg.get("data", {}).get("download_id") == dl_id:
                chunk_events.append(msg["data"])
        elif msg.get("event") in ("DOWNLOAD_COMPLETE", "DOWNLOAD_ERROR"):
            break

    writer.close()
    try:
        await writer.wait_closed()
    except Exception:
        pass

    assert progress_events, f"no progress events received (got {len(progress_events)} events)"
    assert chunk_events, f"expected chunk events, got {len(chunk_events)}"


async def test_list_downloads_request(isolated_service):
    """Test LIST_DOWNLOADS request-response."""
    lifecycle = isolated_service

    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.connect(str(lifecycle.get_socket_path()))

    request = {
        "id": "test-list",
        "method": "LIST_DOWNLOADS",
        "params": {}
    }
    payload = json.dumps(request).encode()
    frame = (
        struct.pack(">I", len(payload))
        + struct.pack("<I", 1)  # IPC_TYPE_REQUEST
        + payload
    )
    sock.sendall(frame)

    # Read response
    header = sock.recv(8)
    length = struct.unpack(">I", header[:4])[0]
    response_data = b""
    while len(response_data) < length:
        chunk = sock.recv(length - len(response_data))
        response_data += chunk
    response = json.loads(response_data.decode())

    sock.close()

    assert "result" in response
    assert "downloads" in response["result"]


async def test_get_download_request(isolated_service, slow_stream_server):
    """Test GET_DOWNLOAD request-response."""
    lifecycle = isolated_service
    dl_id = await _add_download(lifecycle, f"{slow_stream_server}/test.bin")

    await asyncio.sleep(0.5)  # Let some progress happen

    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.connect(str(lifecycle.get_socket_path()))

    request = {
        "id": "test-get",
        "method": "GET_DOWNLOAD",
        "params": {"download_id": dl_id}
    }
    payload = json.dumps(request).encode()
    frame = (
        struct.pack(">I", len(payload))
        + struct.pack("<I", 1)  # IPC_TYPE_REQUEST
        + payload
    )
    sock.sendall(frame)

    # Read response
    header = sock.recv(8)
    length = struct.unpack(">I", header[:4])[0]
    response_data = b""
    while len(response_data) < length:
        chunk = sock.recv(length - len(response_data))
        response_data += chunk
    response = json.loads(response_data.decode())

    sock.close()

    assert "result" in response
    assert "download" in response["result"]
    dl = response["result"]["download"]
    assert dl["id"] == dl_id