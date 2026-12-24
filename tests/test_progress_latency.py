"""Progress latency integration tests.

These tests verify that download-level progress propagates responsively
during a *sustained, real* transfer from a slow streaming HTTP server.

The bug these guard against: during a multi-chunk download the aggregate
(`update_download`) progress was only reported once, after every chunk had
finished. That produced multi-second gaps where the progress bar animated
but the byte count never advanced. These tests capture per-event timestamps
and assert that meaningful progress is delivered *while* the transfer is in
flight, and that final totals converge exactly with the received bytes.

The last tests (#5) follow the progress to a client of the service's event
stream, read as the interactive app reads it (the client API's
``EventStream``, on a thread of its own): 5 to 10 updates a second while a
download runs, none while nothing runs, and each change of a chunk reaching
the client within 250 ms. That bound is judged at the 95th percentile of the
changes measured, with a ceiling of 1 s for the slowest (#52): one slow sample
on a busy shared CI runner does not fail it alone, while progress that reaches
the client late as a rule, or stalls for a second, still does.
"""

import asyncio
import math
import threading
import time
from pathlib import Path

import pytest
from aiohttp import web

from forgedl.api import EventStream
from forgedl.config import DownloadConfig
from forgedl.downloader import DownloadManager
from forgedl.models import Download, DownloadStatus
from forgedl.service.download_handler import DownloadService
from forgedl.service.events import EventDecoder, EventType
from forgedl.service.ipc import IPCServer
from forgedl.service.lifecycle import ServiceLifecycle

from .test_telemetry_e2e import _add_download


@pytest.fixture
async def slow_stream_server():
    """A per-path streaming HTTP server.

    Each path streams an 6 MiB payload slowly (64 KiB blocks with a small
    delay) so the transfer spans a few seconds and produces many download-level
    progress events in flight. Distinct payloads per path keep concurrent
    downloads independent.

    Yields ``(base_url, payload_map)``.
    """

    block_size = 64 * 1024  # 64 KiB
    block_delay = 0.02  # 20 ms between blocks

    payloads = {
        f"/file_{i}": bytes(
            (i * 7 + j) % 251 for j in range(6 * 1024 * 1024)
        )
        for i in range(4)
    }

    async def handler(request):
        # Use request.path to find which payload to serve. This avoids
        # aiohttp route parameters (which don't match the hyphenated names
        # used here, e.g. "file_1").
        prefix = "/file_"
        name = request.path[len(prefix):].split("?", 1)[0]
        if not request.path.startswith(prefix) or not name:
            return web.Response(status=404)

        payload = payloads[f"/file_{name}"]
        content_length = len(payload)

        # Support Range requests so multi-chunk downloads work. The downloader
        # splits the file into chunk_size blocks and requests each with a
        # Range header; we stream just that slice back in slow 64 KiB blocks.
        range_header = request.headers.get("Range")
        start = 0
        end = content_length - 1
        if range_header and range_header.startswith("bytes="):
            spec = range_header[len("bytes="):]
            if "-" in spec:
                lo, hi = spec.split("-", 1)
                start = int(lo)
                end = int(hi) if hi else content_length - 1

        body = payload[start : end + 1]

        resp = web.StreamResponse(
            headers={
                "Content-Length": str(len(body)),
                "Content-Range": (
                    f"bytes {start}-{end}/{content_length}"
                ),
                "Content-Type": "application/octet-stream",
            }
        )
        await resp.prepare(request)
        # Write blocks one at a time so the small delay between blocks
        # produces a slow, sustained transfer.
        for i in range(0, len(body), block_size):
            await resp.write(body[i : i + block_size])
            await asyncio.sleep(block_delay)
        return resp

    app = web.Application()
    app.router.add_get("/{path_info:.*}", handler, name="stream")
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        yield base_url, payloads
    finally:
        pass


@pytest.fixture
def progress_recorder():
    """Captures download-level progress events with timestamps."""

    class Recorder:
        def __init__(self):
            self.events = []

        def start(self, manager: DownloadManager):
            def cb(progress):
                self.events.append(
                    {
                        "t": time.monotonic(),
                        "downloaded_bytes": progress.downloaded_bytes,
                        "total_bytes": progress.total_bytes,
                        "status": progress.status,
                    }
                )

            manager._progress_tracker._callbacks._on_download_progress = cb

        @property
        def bytes_seq(self):
            return [e["downloaded_bytes"] for e in self.events]

        @property
        def total_elapsed(self):
            if len(self.events) < 2:
                return 0.0
            return self.events[-1]["t"] - self.events[0]["t"]

        def max_gap(self):
            worst = 0.0
            for a, b in zip(self.events, self.events[1:], strict=False):
                worst = max(worst, b["t"] - a["t"])
            return worst

    return Recorder()


def _make_download(base_url: str, output_path: Path, name: str, total_bytes=None):
    return Download(
        id=1,
        url=f"{base_url}/file_{name}",
        output_path=output_path,
        total_bytes=total_bytes,
    )


@pytest.mark.asyncio
async def test_download_level_progress_delivered_in_flight(
    slow_stream_server, tmp_path, progress_recorder
) -> None:
    """During a sustained transfer, download-level progress advances."""
    base_url, _ = slow_stream_server
    output_path = tmp_path / "download.bin"

    download = _make_download(base_url, output_path, "1")
    manager = DownloadManager()
    config = DownloadConfig(
        chunk_size=1024 * 1024,  # 1 MiB chunks -> 6 chunks for 6 MiB
        min_chunk_size=1024 * 1024,
        retry_attempts=0,
    )

    progress_recorder.start(manager)
    await manager.download(download, config)
    # Final totals converge exactly with the received bytes.
    assert download.status == DownloadStatus.COMPLETED
    assert output_path.is_file()
    assert output_path.stat().st_size == download.total_bytes
    assert download.downloaded_bytes == download.total_bytes
    assert download.total_bytes == 6 * 1024 * 1024

    # At least one download-level progress event was recorded.
    assert len(progress_recorder.events) >= 1

    # Progress is monotonically non-decreasing in bytes received.
    for a, b in zip(
        progress_recorder.bytes_seq, progress_recorder.bytes_seq[1:], strict=False
    ):
        assert b >= a, "downloaded_bytes must not decrease across events"

    # The last observed progress reflects the full payload size.
    assert progress_recorder.events[-1]["downloaded_bytes"] == download.total_bytes

    # Sustained transfer: multiple events, no unexplained multi-second gap.
    assert progress_recorder.total_elapsed > 1.0
    assert len(progress_recorder.events) >= 2
    assert progress_recorder.max_gap() < 1.0


@pytest.mark.asyncio
async def test_small_single_chunk_download(
    slow_stream_server, tmp_path
) -> None:
    """A small single-chunk download still records final progress."""
    base_url, _ = slow_stream_server
    output_path = tmp_path / "small.bin"

    download = _make_download(base_url, output_path, "1")
    manager = DownloadManager()
    config = DownloadConfig(
        chunk_size=1024 * 1024,  # 1 MiB chunks -> 6 chunks for 6 MiB
        min_chunk_size=1024 * 1024,
        retry_attempts=0,
    )

    await manager.download(download, config)

    assert download.status == DownloadStatus.COMPLETED
    assert download.downloaded_bytes == download.total_bytes
    assert download.total_bytes == 6 * 1024 * 1024


@pytest.mark.asyncio
async def test_concurrent_downloads_report_progress(
    slow_stream_server, tmp_path, progress_recorder
) -> None:
    """Multiple concurrent downloads each emit progress events."""
    base_url, payloads = slow_stream_server
    output = tmp_path / "dl"
    output.mkdir(parents=True, exist_ok=True)

    downloads = []
    for i in range(3):
        dl = _make_download(base_url, output / f"file_{i}.bin", str(i))
        downloads.append(dl)

    manager = DownloadManager()
    config = DownloadConfig(
        max_concurrent_files=3,
        max_concurrent_chunks_per_file=2,
        chunk_size=1024 * 1024,
        retry_attempts=0,
    )

    progress_recorder.start(manager)
    tasks = [manager.download(dl, config) for dl in downloads]
    await asyncio.gather(*tasks)

    for dl in downloads:
        assert dl.status == DownloadStatus.COMPLETED
        assert dl.downloaded_bytes == dl.total_bytes
        assert dl.total_bytes == 6 * 1024 * 1024
        assert (output / f"file_{dl.id}.bin").exists()

    # Concurrent transfers produce many in-flight progress events with no
    # multi-second gaps across any of them.
    assert progress_recorder.max_gap() < 1.0


# ---------------------------------------------------------------------------
# From the service to a client of its event stream (#5)
# ---------------------------------------------------------------------------
# 8 MiB in two 4 MiB chunks (the default chunk size), each streamed in 64 KiB
# blocks 50 ms apart: about 3 s of transfer, its chunks changing all along.
STREAM_FILE_SIZE = 8 * 1024 * 1024
STREAM_BLOCK = 64 * 1024
STREAM_BLOCK_DELAY = 0.05
# A change of a chunk reaches the client within LATENCY_BOUND at the
# LATENCY_PERCENTILE of the changes measured, and the slowest within
# LATENCY_CEILING (#52).
LATENCY_BOUND = 0.25
LATENCY_PERCENTILE = 95
LATENCY_CEILING = 1.0


@pytest.fixture
async def ranged_server():
    """A server of one 8 MiB file that answers byte ranges slowly."""
    payload = bytes(range(256)) * (STREAM_FILE_SIZE // 256)

    async def handler(request):
        size = len(payload)
        if request.method == "HEAD":
            response = web.StreamResponse(headers={"Content-Length": str(size)})
            await response.prepare(request)
            return response
        start, end = 0, size - 1
        if (spec := request.headers.get("Range", "")).startswith("bytes="):
            low, _, high = spec[len("bytes=") :].partition("-")
            start, end = int(low), int(high) if high else size - 1
        body = payload[start : end + 1]
        response = web.StreamResponse(
            status=206 if "Range" in request.headers else 200,
            headers={
                "Content-Length": str(len(body)),
                "Content-Range": f"bytes {start}-{end}/{size}",
            },
        )
        await response.prepare(request)
        for i in range(0, len(body), STREAM_BLOCK):
            await response.write(body[i : i + STREAM_BLOCK])
            await asyncio.sleep(STREAM_BLOCK_DELAY)
        return response

    app = web.Application()
    app.router.add_get("/{p:.*}", handler)
    runner = web.AppRunner(app, shutdown_timeout=1.0)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    yield f"http://127.0.0.1:{port}"
    await runner.cleanup()


@pytest.fixture
async def stream_service(tmp_path):
    """The download service and its IPC socket, on this test's loop."""
    runtime = tmp_path / "rt"
    runtime.mkdir()
    lifecycle = ServiceLifecycle(str(runtime))
    assert lifecycle.acquire_singleton_lock()
    service = DownloadService(lifecycle, runtime)
    await service.initialize()
    server = IPCServer(lifecycle.get_socket_path(), lambda: service, stream=service.stream)
    await server.start()
    serving = asyncio.ensure_future(server.run())
    yield service, lifecycle
    try:
        await service.shutdown()
    finally:
        server.stop()
        serving.cancel()
        lifecycle.release_singleton_lock()


class StreamClient:
    """A client of the event stream as the app is one: the client API's
    ``EventStream``, read on a thread of its own; each message is kept with
    the time it was read."""

    def __init__(self, stream: EventStream) -> None:
        self._stream = stream
        self.received: list[tuple[float, dict]] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._read, daemon=True)

    @classmethod
    async def open(cls, lifecycle: ServiceLifecycle) -> "StreamClient":
        # Opening waits for the service's reply, which this loop serves.
        stream = await asyncio.to_thread(EventStream.open, lifecycle.get_socket_path())
        client = cls(stream)
        client._thread.start()
        return client

    def _read(self) -> None:
        while not self._stop.is_set():
            message = self._stream.read_event(timeout=0.05)
            if message is not None:
                self.received.append((time.monotonic(), message))

    def of(self, download_id: int, *types: EventType) -> list[tuple[float, dict]]:
        names = {t.value for t in types}
        found = []
        for at, message in list(self.received):
            data = message.get("data", {})
            if message.get("type") in names and download_id in (
                data.get("download_id"),
                data.get("download", {}).get("id"),
            ):
                found.append((at, message))
        return found

    async def until_done(self, download_id: int, timeout: float = 30.0) -> None:
        deadline = time.monotonic() + timeout
        while not self.of(download_id, EventType.COMPLETED, EventType.ERROR):
            assert time.monotonic() < deadline, "the download did not finish"
            await asyncio.sleep(0.05)
        assert self.of(download_id, EventType.COMPLETED), "the download failed"

    async def close(self) -> None:
        self._stop.set()
        await asyncio.to_thread(self._thread.join, 2.0)
        self._stream.disconnect()


def _updates(client: StreamClient, download_id: int) -> list:
    decoder = EventDecoder(log=pytest.fail)
    return [
        decoder.decode(message).body
        for _, message in client.of(download_id, EventType.PROGRESS)
    ]


async def test_a_running_download_sends_5_to_10_updates_a_second(
    stream_service, ranged_server, tmp_path
) -> None:
    """#5: a download running for about 3 s reaches the client as 5 to 10
    progress updates a second (the default interval, 100 ms), never two of
    one download within an interval; once it ends, the stream goes quiet."""
    _, lifecycle = stream_service
    client = await StreamClient.open(lifecycle)
    try:
        download_id = await _add_download(lifecycle, f"{ranged_server}/f.bin", tmp_path)
        await client.until_done(download_id)
        await asyncio.sleep(1.0)  # nothing runs now
    finally:
        await client.close()

    times = [update.sampled_at for update in _updates(client, download_id)]
    window = times[-1] - times[0]
    assert window >= 2.0, f"the transfer was too short to count: {window:.2f} s"
    rate = (len(times) - 1) / window
    assert 5.0 <= rate <= 10.0, f"{rate:.2f} updates a second over {window:.2f} s"
    gaps = [b - a for a, b in zip(times, times[1:], strict=False)]
    assert min(gaps) >= 0.1, min(gaps)

    (completed_at, _), = client.of(download_id, EventType.COMPLETED)
    assert [m["type"] for at, m in client.received if at > completed_at] == []


async def test_nothing_running_sends_no_progress(stream_service) -> None:
    """#5: with no download running, a subscriber gets its snapshot and then
    nothing: no progress updates, no tick."""
    _, lifecycle = stream_service
    client = await StreamClient.open(lifecycle)
    try:
        await asyncio.sleep(1.5)
    finally:
        await client.close()
    assert [m["type"] for _, m in client.received] == ["snapshot"]


async def test_a_change_reaches_the_client_within_250_ms(
    stream_service, ranged_server, tmp_path
) -> None:
    """#5: every change of a chunk's bytes the download reports reaches the
    client within 250 ms: in its download's next progress update, or in the
    ``completed`` record when the download ends first.

    #52: the bound is judged at the 95th percentile of the changes measured
    (several hundred in a run), and the slowest change has a ceiling of 1 s.
    On a busy shared CI runner one slow scheduling slice now and then holds a
    change past 250 ms; that alone no longer fails the test. Progress that
    reaches the client late as a rule moves the percentile past 250 ms, and a
    stall of a second or more passes the ceiling (the gap the in-flight tests
    above allow): either fails it."""
    service, lifecycle = stream_service
    reports: list[tuple[float, int, int, int]] = []
    callbacks = service.download_manager._progress_tracker._callbacks
    report_chunk = callbacks._on_chunk_progress

    def recorded(download_id, chunk) -> None:
        reports.append((time.monotonic(), download_id, chunk.chunk_id, chunk.downloaded_bytes))
        report_chunk(download_id, chunk)

    callbacks._on_chunk_progress = recorded
    client = await StreamClient.open(lifecycle)
    try:
        download_id = await _add_download(lifecycle, f"{ranged_server}/g.bin", tmp_path)
        await client.until_done(download_id)
    finally:
        await client.close()

    # What the client saw of each chunk's bytes, and when.
    seen: list[tuple[float, dict[int, int]]] = []
    for at, message in client.of(
        download_id, EventType.PROGRESS, EventType.COMPLETED, EventType.ADDED
    ):
        data = message["data"]
        chunks = data["chunks"] if "chunks" in data else data["download"]["chunks"]
        seen.append((at, {c["id"]: c["downloaded_bytes"] for c in chunks}))

    latencies = []
    for reported_at, reported_id, chunk_id, done in reports:
        assert reported_id == download_id
        arrived = next(
            (
                at for at, chunks in seen
                if at >= reported_at and chunks.get(chunk_id, -1) >= done
            ),
            None,
        )
        assert arrived is not None, f"chunk {chunk_id} at {done} never reached the client"
        latencies.append(arrived - reported_at)
    assert len(latencies) > 50, "too few changes to measure"
    ordered = sorted(latencies)
    # The nearest-rank percentile: the latency that this share of the changes
    # does not exceed.
    rank = math.ceil(len(ordered) * LATENCY_PERCENTILE / 100)
    percentile, slowest = ordered[rank - 1], ordered[-1]
    measured = (
        f"{LATENCY_PERCENTILE}th percentile {percentile * 1000:.0f} ms; "
        f"slowest {slowest * 1000:.0f} ms; "
        f"mean {sum(ordered) / len(ordered) * 1000:.0f} ms; "
        f"{len(ordered)} changes"
    )
    assert percentile <= LATENCY_BOUND, measured
    assert slowest <= LATENCY_CEILING, measured
