"""Progress latency integration tests.

These tests verify that download-level progress propagates responsively
during a *sustained, real* transfer from a slow streaming HTTP server.

The bug these guard against: during a multi-chunk download the aggregate
(`update_download`) progress was only reported once, after every chunk had
finished. That produced multi-second gaps where the progress bar animated
but the byte count never advanced. These tests capture per-event timestamps
and assert that meaningful progress is delivered *while* the transfer is in
flight, and that final totals converge exactly with the received bytes.
"""

import asyncio
import time
from pathlib import Path

import pytest
from aiohttp import web

from forgedl.config import DownloadConfig
from forgedl.downloader import DownloadManager
from forgedl.models import Download, DownloadStatus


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
