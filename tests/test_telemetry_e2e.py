"""End-to-end tests of the service's event stream, the live telemetry path.

Most tests stand up an *isolated* DownloadService + IPC server pointed at a
temp DB, submit a download through the real IPC contract, subscribe to the
stream and check that the snapshot, live progress, chunk progress and
lifecycle events reach the client while a real transfer is in flight. Every
message is read with the decoder the app and the CLI use.

The last test runs the service as its own process, so it can be stopped and
started again under the app's producer.
"""
import asyncio
import io
import json
import os
import shutil
import socket
import struct
import tempfile
import time
from pathlib import Path

import pytest
from aiohttp import web
from rich.console import Console

from forgedl.cli import WatchProgressHandler
from forgedl.database import DownloadDatabase
from forgedl.interactive.app_state import AppState
from forgedl.interactive.producer import CONNECTION_LOST, ServiceProducer
from forgedl.models import Download, DownloadStatus
from forgedl.service.async_client import AsyncIPCClient
from forgedl.service.download_handler import DownloadService
from forgedl.service.events import (
    STREAM_VERSION,
    SUBSCRIBE,
    EventDecoder,
    EventType,
    Outcome,
    StreamState,
)
from forgedl.service.ipc import IPC_TYPE_EVENT, IPC_TYPE_REQUEST, IPCServer
from forgedl.service.lifecycle import ServiceLifecycle
from forgedl.utils import get_database_path

FILE_SIZE = 6 * 1024 * 1024


@pytest.fixture
async def slow_stream_server():
    payload = bytes((j) % 251 for j in range(FILE_SIZE))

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
    # A short shutdown timeout: a transfer still streaming at teardown is cut
    # off instead of holding the test for aiohttp's default 60 s.
    runner = web.AppRunner(app, shutdown_timeout=1.0)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    yield f"http://127.0.0.1:{port}"
    await runner.cleanup()


@pytest.fixture
async def isolated_service(tmp_path):
    runtime = tmp_path / "rt"
    runtime.mkdir(parents=True, exist_ok=True)
    lifecycle = ServiceLifecycle(str(runtime))
    assert lifecycle.acquire_singleton_lock()
    svc = DownloadService(lifecycle, runtime)
    await svc.initialize()
    ipc = IPCServer(lifecycle.get_socket_path(), lambda: svc, stream=svc.stream)
    await ipc.start()
    asyncio.ensure_future(ipc.run())
    await asyncio.sleep(0.3)  # let server settle
    yield lifecycle
    try:
        await svc.shutdown()
    finally:
        ipc.stop()
        lifecycle.release_singleton_lock()


# Every blocking socket read in these tests is bounded by this many seconds.
SOCKET_TIMEOUT = 10.0


def _read_reply(sock, expected_id):
    """Read IPC frames from ``sock`` until the response for ``expected_id``.

    The caller sets a timeout on ``sock``, so a silent server raises
    ``TimeoutError`` instead of blocking forever.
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
        if msg.get("id") == expected_id and ("result" in msg or "error" in msg):
            return msg


def _request_sync(socket_path, request_id, method, params):
    """Send one IPC request over a fresh blocking socket and return its reply."""
    payload = json.dumps(
        {"id": request_id, "method": method, "params": params}
    ).encode()
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.settimeout(SOCKET_TIMEOUT)
        sock.connect(str(socket_path))
        sock.sendall(
            struct.pack(">I", len(payload))
            + struct.pack("<I", IPC_TYPE_REQUEST)
            + payload
        )
        response = _read_reply(sock, request_id)
    if response is None:
        raise RuntimeError("IPC server closed the connection before replying")
    return response


async def _request(lifecycle, request_id, method, params):
    """Send one IPC request from a worker thread.

    The IPC server runs on this test's event loop, so a blocking socket read on
    the loop itself would starve the server and never get a reply.
    """
    return await asyncio.to_thread(
        _request_sync, lifecycle.get_socket_path(), request_id, method, params
    )


async def _add_download(lifecycle, url, out_dir, name="f.bin"):
    """Send ADD_DOWNLOAD and return the download_id."""
    response = await _request(
        lifecycle,
        "s",
        "ADD_DOWNLOAD",
        {"url": url, "output_path": str(out_dir / name)},
    )
    return response["result"]["download_id"]


class Subscriber:
    """A raw subscriber on the IPC socket: it sends SUBSCRIBE and reads the
    stream's messages, as the app does, without the app."""

    def __init__(self, reader, writer):
        self.reader = reader
        self.writer = writer
        self.messages: list[dict] = []

    @classmethod
    async def open(cls, lifecycle) -> "Subscriber":
        reader, writer = await asyncio.open_unix_connection(
            str(lifecycle.get_socket_path())
        )
        subscriber = cls(reader, writer)
        await subscriber.subscribe()
        return subscriber

    async def subscribe(self) -> None:
        payload = json.dumps(
            {"id": "sub", "method": SUBSCRIBE, "params": {"version": STREAM_VERSION}}
        ).encode()
        self.writer.write(
            struct.pack(">I", len(payload)) + struct.pack("<I", IPC_TYPE_REQUEST) + payload
        )
        await self.writer.drain()

    async def next(self, timeout=1.0) -> dict | None:
        """The next stream message (replies are skipped), or None."""
        while True:
            try:
                header = await asyncio.wait_for(self.reader.readexactly(8), timeout)
            except (asyncio.IncompleteReadError, asyncio.TimeoutError):
                return None
            length = struct.unpack(">I", header[:4])[0]
            mtype = struct.unpack("<I", header[4:8])[0]
            payload = (
                await asyncio.wait_for(self.reader.readexactly(length), SOCKET_TIMEOUT)
                if length
                else b"{}"
            )
            if mtype == IPC_TYPE_EVENT:
                message = json.loads(payload)
                self.messages.append(message)
                return message

    async def until(self, predicate, timeout=40.0) -> dict:
        """Read until a message satisfies ``predicate``; return it."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            message = await self.next(timeout=1.0)
            if message is not None and predicate(message):
                return message
        raise AssertionError(
            f"no such message in {timeout} s; saw {[m.get('type') for m in self.messages]}"
        )

    async def close(self) -> None:
        self.writer.close()
        try:
            await self.writer.wait_closed()
        except OSError:
            pass  # the service closed it first


def _of(download_id, *types):
    names = {t.value for t in types}

    def match(message):
        if message.get("type") not in names:
            return False
        data = message["data"]
        found = data.get("download_id", data.get("download", {}).get("id"))
        return found == download_id

    return match


async def test_progress_flows_to_a_subscriber(isolated_service, slow_stream_server, tmp_path):
    """Typed progress events carry the moving bytes and percentage, then
    ``completed``; every message has the version and the next number."""
    lifecycle = isolated_service
    sub = await Subscriber.open(lifecycle)
    first = await sub.next(timeout=5.0)
    assert first["type"] == EventType.SNAPSHOT.value

    dl_id = await _add_download(lifecycle, f"{slow_stream_server}/f.bin", tmp_path)
    await sub.until(_of(dl_id, EventType.COMPLETED))
    await sub.close()

    decoder = EventDecoder(log=pytest.fail)
    events = [decoder.decode(m) for m in sub.messages]
    assert all(e is not None for e in events)
    assert {m["v"] for m in sub.messages} == {STREAM_VERSION}
    seqs = [e.seq for e in events]
    assert seqs == list(range(seqs[0], seqs[0] + len(seqs)))

    types = [e.type for e in events]
    assert EventType.ADDED in types
    progress = [
        e.body for e in events
        if e.type is EventType.PROGRESS and e.body.download_id == dl_id
    ]
    assert len(progress) >= 2, f"too few progress events: {len(progress)}"
    shown = [p.progress for p in progress]
    assert any(b > a for a, b in zip(shown, shown[1:], strict=False)), shown[:10]
    # A change still waiting for its update when the download completes rides
    # in the ``completed`` record instead (#5): that carries the end.
    completed = [
        e.body.download for e in events
        if e.type is EventType.COMPLETED and e.body.download.id == dl_id
    ]
    assert completed[-1].downloaded_bytes == FILE_SIZE
    assert completed[-1].progress == 100.0
    assert types.index(EventType.COMPLETED) > max(
        i for i, e in enumerate(events) if e.type is EventType.PROGRESS
    ), "no progress update after the download completed"

    state = StreamState(decoder)
    for message in sub.messages:
        assert state.receive(message) is Outcome.APPLIED
    assert state.downloads[dl_id].status == "completed"
    assert state.downloads[dl_id].downloaded_bytes == FILE_SIZE


async def test_chunk_changes_ride_in_progress_updates(
    isolated_service, slow_stream_server, tmp_path
):
    """A chunk's changes reach the client inside its download's ``progress``
    updates (#5: no ``chunk_progress`` event), each with the sample's time,
    and fold into the download's chunks."""
    lifecycle = isolated_service
    sub = await Subscriber.open(lifecycle)
    dl_id = await _add_download(lifecycle, f"{slow_stream_server}/g.bin", tmp_path)
    await sub.until(_of(dl_id, EventType.COMPLETED, EventType.ERROR))
    await sub.close()

    assert "chunk_progress" not in {m["type"] for m in sub.messages}
    decoder = EventDecoder(log=pytest.fail)
    updates = [
        decoder.decode(m).body for m in sub.messages
        if m["type"] == EventType.PROGRESS.value and m["data"]["download_id"] == dl_id
    ]
    with_chunks = [u for u in updates if u.chunks]
    assert with_chunks, "expected progress updates carrying chunks"
    times = [u.sampled_at for u in updates]
    assert times == sorted(times) and len(set(times)) == len(times)
    state = StreamState(decoder)
    for message in sub.messages:
        state.receive(message)
    chunks = state.downloads[dl_id].chunks
    assert len(chunks) > 1
    assert sum(c.end_byte - c.start_byte for c in chunks) == FILE_SIZE


async def test_snapshot_holds_every_download_with_its_chunks(
    isolated_service, slow_stream_server, tmp_path
):
    """A subscriber that joins mid-download gets the running download in its
    snapshot, with its chunks and its live bytes."""
    lifecycle = isolated_service
    first = await Subscriber.open(lifecycle)
    done_id = await _add_download(lifecycle, f"{slow_stream_server}/a.bin", tmp_path, "a.bin")
    await first.until(_of(done_id, EventType.COMPLETED))
    running_id = await _add_download(lifecycle, f"{slow_stream_server}/b.bin", tmp_path, "b.bin")
    await first.until(
        lambda m: m["type"] == "progress"
        and m["data"]["download_id"] == running_id
        and m["data"]["downloaded_bytes"] > 0
    )
    await first.close()

    late = await Subscriber.open(lifecycle)
    snapshot = await late.next(timeout=5.0)
    await late.close()
    event = EventDecoder(log=pytest.fail).decode(snapshot)
    assert event.type is EventType.SNAPSHOT
    by_id = {d.id: d for d in event.body.downloads}
    assert set(by_id) == {done_id, running_id}
    assert by_id[done_id].status == "completed"
    assert by_id[done_id].chunks
    running = by_id[running_id]
    assert running.downloaded_bytes > 0
    assert running.chunks
    assert sum(c.end_byte - c.start_byte for c in running.chunks) == FILE_SIZE


async def test_removing_the_last_download_empties_the_list(
    isolated_service, slow_stream_server, tmp_path
):
    """Deleting the last record (as ``flush`` does) sends ``removed``, and the
    subscriber's list is empty."""
    lifecycle = isolated_service
    sub = await Subscriber.open(lifecycle)
    dl_id = await _add_download(lifecycle, f"{slow_stream_server}/r.bin", tmp_path)
    await sub.until(_of(dl_id, EventType.COMPLETED))

    response = await _request(lifecycle, "d", "DELETE_HISTORY", {"download_ids": [dl_id]})
    assert response["result"] == {"deleted": 1}
    removed = await sub.until(lambda m: m["type"] == EventType.REMOVED.value)
    assert removed["data"] == {"download_ids": [dl_id]}
    await sub.close()

    state = StreamState(EventDecoder(log=pytest.fail))
    for message in sub.messages:
        state.receive(message)
    assert state.downloads == {}


async def test_subscribing_again_sends_a_fresh_snapshot(isolated_service, tmp_path):
    """What a client does after a gap: SUBSCRIBE again on the same connection;
    the snapshot comes first, numbered after what was sent before."""
    lifecycle = isolated_service
    sub = await Subscriber.open(lifecycle)
    first = await sub.next(timeout=5.0)
    await sub.subscribe()
    second = await sub.next(timeout=5.0)
    await sub.close()
    assert first["type"] == second["type"] == EventType.SNAPSHOT.value
    assert second["seq"] > first["seq"]


async def test_watch_reports_progress_and_completion(
    isolated_service, slow_stream_server, tmp_path
):
    """``download --watch`` reads the stream: its bar moves, then completes."""
    lifecycle = isolated_service
    dl_id = await _add_download(lifecycle, f"{slow_stream_server}/w.bin", tmp_path)
    handler = WatchProgressHandler(Console(file=io.StringIO()), lifecycle.get_socket_path())
    handler.EVENT_WAIT = 0.2
    seen: list[int] = []
    handle = handler.handle_message

    def handle_and_record(message, download_ids):
        handle(message, download_ids)
        info = handler.download_info.get(dl_id)
        if info is not None:
            seen.append(info["downloaded_bytes"])

    handler.handle_message = handle_and_record

    def watch() -> None:
        # The handler reads with blocking calls, as the CLI's own loop does;
        # this thread keeps them off the loop the service runs on.
        assert handler.connect()
        handler.start()
        try:
            deadline = time.monotonic() + 40
            while dl_id not in handler.completed_downloads and time.monotonic() < deadline:
                asyncio.run(handler.read_events({dl_id}))
        finally:
            handler.stop()

    await asyncio.to_thread(watch)

    assert dl_id in handler.completed_downloads
    assert dl_id not in handler.error_downloads
    assert handler.download_info[dl_id]["downloaded_bytes"] == FILE_SIZE
    assert len(set(seen)) >= 2, f"the bar never moved: {seen[:10]}"
    task = handler.progress.tasks[0]
    assert task.completed == task.total == FILE_SIZE


async def test_list_downloads_request(isolated_service):
    """Test LIST_DOWNLOADS request-response."""
    lifecycle = isolated_service

    response = await _request(lifecycle, "test-list", "LIST_DOWNLOADS", {})

    assert "result" in response
    assert "downloads" in response["result"]


async def test_get_download_request(isolated_service, slow_stream_server, tmp_path):
    """Test GET_DOWNLOAD request-response."""
    lifecycle = isolated_service
    dl_id = await _add_download(
        lifecycle, f"{slow_stream_server}/test.bin", tmp_path
    )

    await asyncio.sleep(0.5)  # Let some progress happen

    response = await _request(
        lifecycle, "test-get", "GET_DOWNLOAD", {"download_id": dl_id}
    )

    assert "result" in response
    assert "download" in response["result"]
    dl = response["result"]["download"]
    assert dl["id"] == dl_id


@pytest.fixture
def no_retries():
    """The service's config: a failed download is not retried. It is written
    before the service starts, so list it before ``isolated_service``."""
    config = Path(os.environ["XDG_CONFIG_HOME"]) / "forgedl" / "config.toml"
    config.parent.mkdir(parents=True, exist_ok=True)
    config.write_text("retry_attempts = 0\n")


async def test_a_refused_connection_names_no_tls_setting(
    no_retries, isolated_service, tmp_path
):
    """The error `forgedl info` shows for a plain http URL whose host refuses
    the connection says so, without aiohttp's 'ssl:default'."""
    lifecycle = isolated_service
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    dl_id = await _add_download(
        lifecycle, f"http://127.0.0.1:{port}/x.bin", tmp_path
    )

    for _ in range(100):
        response = await _request(
            lifecycle, "get", "GET_DOWNLOAD", {"download_id": dl_id}
        )
        dl = response["result"]["download"]
        if dl["status"] == "failed":
            break
        await asyncio.sleep(0.1)

    assert dl["status"] == "failed"
    assert dl["error"] == (
        "Download failed after 1 attempts: "
        f"Cannot connect to host 127.0.0.1:{port}: Connection refused"
    )


# ---------------------------------------------------------------------------
# Reconnect: the service as its own process, stopped and started again
# ---------------------------------------------------------------------------
@pytest.fixture
def short_runtime_dir(monkeypatch):
    """A short runtime folder for the service's socket (a socket path is
    limited to about 108 bytes), which the service process inherits."""
    path = Path(tempfile.mkdtemp(prefix="fdl-"))
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(path))
    yield path
    shutil.rmtree(path, ignore_errors=True)


def _add_record(download_id: int) -> None:
    """Write a finished download's record straight into the service's database."""
    database = DownloadDatabase(get_database_path())
    database.connect()
    try:
        database.add_download(
            Download(
                id=download_id,
                url=f"http://127.0.0.1:9/{download_id}.bin",
                output_path=get_database_path().parent / f"{download_id}.bin",
                status=DownloadStatus.FAILED,
                error="test record",
            )
        )
    finally:
        database.close()


def _wait_for(predicate, timeout=15.0, what="condition") -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        time.sleep(0.05)


def _start(lifecycle: ServiceLifecycle) -> None:
    ok, error = lifecycle.start_detached_service()
    assert ok, error
    _wait_for(lifecycle.is_service_running, what="the service to listen")


def _stop(lifecycle: ServiceLifecycle) -> None:
    assert lifecycle.send_shutdown(timeout=5.0)
    _wait_for(lambda: not lifecycle.is_service_running(), what="the service to stop")


async def _until(predicate, timeout=15.0, what="condition") -> None:
    """:func:`_wait_for` on the loop, so the app's tasks run meanwhile."""
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        await asyncio.sleep(0.05)


async def test_app_reconnects_when_the_service_restarts(short_runtime_dir) -> None:
    """The service stops: the app shows it is disconnected. It starts again:
    the app reconnects, subscribes again and rebuilds its list from the new
    snapshot (which holds a record written while the service was down). The
    app's producer runs on this test's loop, as on prompt_toolkit's."""
    lifecycle = ServiceLifecycle(str(short_runtime_dir))
    _add_record(1)
    _start(lifecycle)
    state = AppState()
    producer = ServiceProducer(
        state,
        lifecycle,
        AsyncIPCClient(lifecycle.get_socket_path()),
        reconnect_first=0.1,
        reconnect_cap=0.5,
    )
    try:
        assert await producer.connect()
        producer.start()
        assert state.snapshot.connection.service_connected
        assert [d.id for d in state.snapshot.downloads] == [1]

        _stop(lifecycle)
        await _until(
            lambda: not state.snapshot.connection.service_connected,
            what="the app to show it is disconnected",
        )
        assert state.snapshot.connection.last_error == CONNECTION_LOST

        _add_record(2)
        await asyncio.sleep(0.6)  # reconnect attempts fail while the service is down
        assert not state.snapshot.connection.service_connected
        _start(lifecycle)

        await _until(
            lambda: state.snapshot.connection.service_connected,
            what="the app to reconnect",
        )
        await _until(
            lambda: [d.id for d in state.snapshot.downloads] == [1, 2],
            what="the list to come back from the new snapshot",
        )
    finally:
        await producer.stop()
        try:
            lifecycle.send_shutdown(timeout=5.0)
        except OSError:
            pass  # gone already: the conftest stops what is left
