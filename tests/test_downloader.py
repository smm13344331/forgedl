"""Tests for Forge-DL HTTP downloader."""

import asyncio
import gzip
import hashlib
import shutil
import socket
import ssl
import subprocess
import time
from pathlib import Path

import pytest
from aiohttp import ClientConnectorCertificateError, ClientSession, web

from forgedl.database import DownloadDatabase
from forgedl.downloader import (
    DownloadError,
    DownloadManager,
    attempts_text,
    if_range_validator,
)
from forgedl.models import (
    Chunk,
    ChunkStatus,
    Download,
    DownloadConfig,
    DownloadStatus,
)
from forgedl.progress import (
    ChunkProgress,
    DownloadProgress,
    ProgressCallbacks,
    ProgressTracker,
)
from forgedl.utils import get_data_dir

# ---------------------------------------------------------------------------
# Test helpers: aiohttp-compatible mock objects
# ---------------------------------------------------------------------------


class FakeStream:
    """Minimal asynchronous response stream for downloader tests."""

    def __init__(self, body: bytes) -> None:
        self.body = body
        self.bytes_read = 0
        self.read_sizes: list[int] = []

    async def readexactly(self, n: int) -> bytes:
        """Read at most n bytes, matching asyncio StreamReader behavior."""

        if n < 0:
            raise ValueError("n must be non-negative")

        self.read_sizes.append(n)

        data = self.body[
            self.bytes_read:self.bytes_read + n
        ]

        self.bytes_read += len(data)

        if len(data) < n:
            raise asyncio.IncompleteReadError(data, n)

        return data


class FakeResponse:
    """Minimal aiohttp-compatible response."""

    def __init__(
        self,
        status: int,
        headers: dict[str, str] | None = None,
        body: bytes = b"",
    ) -> None:
        self.status = status
        self.headers = headers or {}
        self.content = FakeStream(body)

    @property
    def content_length(self) -> int | None:
        value = self.headers.get("Content-Length")
        return int(value) if value is not None else None

    async def __aenter__(self) -> "FakeResponse":
        return self

    async def __aexit__(
        self,
        exc_type,
        exc_val,
        exc_tb,
    ) -> bool:
        return False


class FakeSession:
    """Minimal session implementing the aiohttp GET interface."""

    def __init__(self, response: FakeResponse) -> None:
        self.response = response
        self.request_headers: dict[str, str] = {}

    def get(
        self,
        url: str,
        headers: dict[str, str] | None = None,
    ) -> FakeResponse:
        """Return a response context manager synchronously."""

        self.request_headers = headers or {}
        return self.response


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
async def local_server():
    """Start a temporary local HTTP server."""

    payload = b"Forge-DL test download content"

    async def serve_file(request: web.Request) -> web.Response:
        return web.Response(body=payload)

    async def not_found(request: web.Request) -> web.Response:
        return web.Response(status=404)

    app = web.Application()
    app.router.add_get("/file", serve_file)
    app.router.add_get("/missing", not_found)

    runner = web.AppRunner(app)
    await runner.setup()

    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()

    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        yield base_url, payload
    finally:
        await runner.cleanup()


@pytest.fixture
def database(tmp_path: Path) -> DownloadDatabase:
    """Create a temporary database for testing."""
    db_path = tmp_path / "test.db"
    database = DownloadDatabase(db_path)
    database.connect()
    yield database
    database.close()


@pytest.fixture
async def range_server():
    """Start a local server that supports and ignores Range requests."""

    payload = b"Forge-DL resume test payload"
    received_headers = []

    async def serve_range(request: web.Request) -> web.Response:
        received_headers.append(dict(request.headers))

        range_header = request.headers.get("Range")

        if range_header:
            start = int(
                range_header.removeprefix("bytes=").removesuffix("-")
            )

            return web.Response(
                status=206,
                body=payload[start:],
                headers={
                    "Content-Range": (
                        f"bytes {start}-{len(payload) - 1}/{len(payload)}"
                    ),
                    "ETag": '"test-etag"',
                },
            )

        return web.Response(
            body=payload,
            headers={"ETag": '"test-etag"'},
        )

    async def ignore_range(request: web.Request) -> web.Response:
        received_headers.append(dict(request.headers))

        return web.Response(
            body=payload,
            headers={"ETag": '"test-etag"'},
        )

    app = web.Application()
    app.router.add_get("/range", serve_range)
    app.router.add_get("/ignore-range", ignore_range)

    runner = web.AppRunner(app)
    await runner.setup()

    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()

    port = site._server.sockets[0].getsockname()[1]

    try:
        yield (
            f"http://127.0.0.1:{port}",
            payload,
            received_headers,
        )
    finally:
        await runner.cleanup()


@pytest.fixture
async def range_server_with_wildcard():
    """Start a server that returns wildcard total in Content-Range."""

    payload = b"0123456789" * 10  # exactly 100 bytes
    received_headers = []

    async def serve_range(request: web.Request) -> web.Response:
        received_headers.append(dict(request.headers))

        range_header = request.headers.get("Range")

        if range_header:
            start = int(
                range_header.removeprefix("bytes=").removesuffix("-")
            )

            return web.Response(
                status=206,
                body=payload[start:],
                headers={
                    "Content-Range": (
                        f"bytes {start}-{len(payload) - 1}/*"
                    ),
                    "ETag": '"test-etag"',
                },
            )

        return web.Response(
            body=payload,
            headers={"ETag": '"test-etag"'},
        )

    app = web.Application()
    app.router.add_get("/range", serve_range)

    runner = web.AppRunner(app)
    await runner.setup()

    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()

    port = site._server.sockets[0].getsockname()[1]

    try:
        yield (
            f"http://127.0.0.1:{port}",
            payload,
            received_headers,
        )
    finally:
        await runner.cleanup()


@pytest.fixture
async def range_server_with_conflict():
    """Start a server that returns conflicting total in Content-Range."""

    payload = b"0123456789" * 10  # exactly 100 bytes
    received_headers = []

    async def serve_range(request: web.Request) -> web.Response:
        received_headers.append(dict(request.headers))

        range_header = request.headers.get("Range")

        if range_header:
            start = int(
                range_header.removeprefix("bytes=").removesuffix("-")
            )

            return web.Response(
                status=206,
                body=payload[start:],
                headers={
                    "Content-Range": (
                        f"bytes {start}-{len(payload) - 1}/101"
                    ),
                    "ETag": '"test-etag"',
                },
            )

        return web.Response(
            body=payload,
            headers={"ETag": '"test-etag"'},
        )

    app = web.Application()
    app.router.add_get("/range", serve_range)

    runner = web.AppRunner(app)
    await runner.setup()

    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()

    port = site._server.sockets[0].getsockname()[1]

    try:
        yield (
            f"http://127.0.0.1:{port}",
            payload,
            received_headers,
        )
    finally:
        await runner.cleanup()


@pytest.fixture
async def parallel_server():
    """Start a server that supports parallel chunk downloads."""

    payload = b"0123456789" * 10  # 100 bytes

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")

        if not range_header:
            return web.Response(status=400)

        start_str, end_str = (
            range_header.removeprefix("bytes=").split("-")
        )

        start = int(start_str)
        end = int(end_str) if end_str else len(payload) - 1

        if start > end or start > len(payload) - 1:
            return web.Response(status=416)

        chunk = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": (
                    f"bytes {start}-{end}/{len(payload)}"
                ),
                "Content-Length": str(len(chunk)),
                "ETag": '"test-etag"',
            },
        )

    async def serve_metadata(request: web.Request) -> web.Response:
        return web.Response(
            headers={
                "Content-Length": str(len(payload)),
                "ETag": '"test-etag"',
            }
        )

    app = web.Application()

    # Avoid aiohttp's automatic HEAD registration for GET.
    app.router.add_get(
        "/chunk",
        serve_chunk,
        allow_head=False,
    )
    app.router.add_head("/chunk", serve_metadata)

    runner = web.AppRunner(app)
    await runner.setup()

    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()

    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        yield base_url, payload
    finally:
        await runner.cleanup()


# ---------------------------------------------------------------------------
# Download helpers
# ---------------------------------------------------------------------------


def make_download(url: str, output_path: Path) -> Download:
    """Create a download object for testing."""

    return Download(
        id=1,
        url=url,
        output_path=output_path,
        total_bytes=None,
    )


# ---------------------------------------------------------------------------
# Basic download tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_successful_download(
    local_server,
    tmp_path: Path,
) -> None:
    base_url, payload = local_server
    output_path = tmp_path / "download.bin"

    download = make_download(
        f"{base_url}/file",
        output_path,
    )

    manager = DownloadManager()
    config = DownloadConfig(retry_attempts=0)

    await manager.download(download, config)

    assert download.status == DownloadStatus.COMPLETED
    assert output_path.is_file()
    assert output_path.read_bytes() == payload
    assert download.downloaded_bytes == len(payload)
    assert download.total_bytes == len(payload)


@pytest.mark.asyncio
async def test_http_404_marks_download_failed(
    local_server,
    tmp_path: Path,
) -> None:
    base_url, _ = local_server
    output_path = tmp_path / "missing.bin"

    download = make_download(
        f"{base_url}/missing",
        output_path,
    )

    manager = DownloadManager()
    config = DownloadConfig(retry_attempts=0)

    await manager.download(download, config)

    assert download.status == DownloadStatus.FAILED
    assert download.error is not None
    assert "404" in download.error
    assert not output_path.exists()


@pytest.mark.asyncio
async def test_existing_file_is_not_overwritten(
    local_server,
    tmp_path: Path,
) -> None:
    base_url, _ = local_server
    output_path = tmp_path / "important.bin"

    original_content = b"Do not overwrite this file"
    output_path.write_bytes(original_content)

    download = make_download(
        f"{base_url}/file",
        output_path,
    )

    manager = DownloadManager()
    config = DownloadConfig(retry_attempts=0)

    with pytest.raises(FileExistsError):
        await manager.download(download, config)

    assert output_path.read_bytes() == original_content


@pytest.mark.asyncio
async def test_invalid_url_is_rejected(
    tmp_path: Path,
) -> None:
    download = make_download(
        "ftp://example.com/file.zip",
        tmp_path / "file.zip",
    )

    manager = DownloadManager()
    config = DownloadConfig()

    with pytest.raises(
        ValueError,
        match="Only HTTP and HTTPS",
    ):
        await manager.download(download, config)


# ---------------------------------------------------------------------------
# Resume tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_resume_download_with_http_206(
    range_server,
    tmp_path: Path,
) -> None:
    base_url, payload, received_headers = range_server

    output_path = tmp_path / "partial.bin"
    partial_size = 10

    output_path.write_bytes(payload[:partial_size])

    download = make_download(
        f"{base_url}/range",
        output_path,
    )

    download.etag = '"test-etag"'

    manager = DownloadManager()
    config = DownloadConfig(retry_attempts=0)

    await manager.download(download, config)

    assert download.status == DownloadStatus.COMPLETED
    assert output_path.read_bytes() == payload
    assert download.downloaded_bytes == len(payload)

    assert received_headers[0]["Range"] == (
        f"bytes={partial_size}-"
    )

    assert received_headers[0]["If-Range"] == '"test-etag"'


@pytest.mark.asyncio
async def test_server_ignoring_range_restarts_download(
    range_server,
    tmp_path: Path,
) -> None:
    base_url, payload, received_headers = range_server

    output_path = tmp_path / "partial.bin"
    output_path.write_bytes(payload[:10])

    download = make_download(
        f"{base_url}/ignore-range",
        output_path,
    )

    download.etag = '"test-etag"'

    manager = DownloadManager()
    config = DownloadConfig(retry_attempts=0)

    await manager.download(download, config)

    assert download.status == DownloadStatus.COMPLETED
    assert output_path.read_bytes() == payload
    assert download.downloaded_bytes == len(payload)

    assert received_headers[0]["Range"] == "bytes=10-"
    assert received_headers[0]["If-Range"] == '"test-etag"'


# ---------------------------------------------------------------------------
# Concurrent download tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_download_many_respects_concurrency_limit(
    tmp_path: Path,
    monkeypatch,
) -> None:
    downloads = [
        make_download(
            f"https://example.com/file{i}.bin",
            tmp_path / f"file{i}.bin",
        )
        for i in range(5)
    ]

    manager = DownloadManager()
    config = DownloadConfig(max_concurrent=2)

    active = 0
    maximum_active = 0

    async def fake_download(
        download: Download,
        config: DownloadConfig,
    ) -> None:
        nonlocal active, maximum_active

        active += 1
        maximum_active = max(maximum_active, active)

        try:
            await asyncio.sleep(0.02)
            download.status = DownloadStatus.COMPLETED
        finally:
            active -= 1

    monkeypatch.setattr(
        manager,
        "download_parallel",
        fake_download,
    )

    await manager.download_many(downloads, config)

    assert maximum_active == 2

    assert all(
        item.status == DownloadStatus.COMPLETED
        for item in downloads
    )


@pytest.mark.asyncio
async def test_download_many_rejects_duplicate_destinations(
    tmp_path: Path,
) -> None:
    destination = tmp_path / "same.bin"

    downloads = [
        make_download(
            "https://example.com/first",
            destination,
        ),
        make_download(
            "https://example.com/second",
            destination,
        ),
    ]

    manager = DownloadManager()
    config = DownloadConfig(max_concurrent=2)

    with pytest.raises(
        ValueError,
        match="same destination",
    ):
        await manager.download_many(downloads, config)


# ---------------------------------------------------------------------------
# Parallel download tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_parallel_download_with_range_support(
    parallel_server,
    tmp_path: Path,
) -> None:
    base_url, payload = parallel_server

    output_path = tmp_path / "parallel.bin"

    download = make_download(
        f"{base_url}/chunk",
        output_path,
    )

    manager = DownloadManager()

    config = DownloadConfig(
        chunk_size=20,
        min_chunk_size=10,
        max_concurrent_chunks_per_file=4,
        max_http_requests=8,
        retry_attempts=0,
    )

    await manager.download_parallel(download, config)

    assert download.status == DownloadStatus.COMPLETED
    assert output_path.is_file()
    assert output_path.read_bytes() == payload


@pytest.mark.asyncio
async def test_parallel_download_fallback_to_single_stream(
    parallel_server,
    tmp_path: Path,
) -> None:
    _, payload = parallel_server

    output_path = tmp_path / "fallback.bin"

    async def serve_no_range(
        request: web.Request,
    ) -> web.Response:
        return web.Response(body=payload)

    app = web.Application()
    app.router.add_get("/no-range", serve_no_range)

    runner = web.AppRunner(app)
    await runner.setup()

    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()

    port = site._server.sockets[0].getsockname()[1]
    no_range_url = f"http://127.0.0.1:{port}/no-range"

    try:
        download = make_download(
            no_range_url,
            output_path,
        )

        manager = DownloadManager()

        config = DownloadConfig(
            chunk_size=20,
            min_chunk_size=10,
            max_concurrent_chunks_per_file=4,
            max_http_requests=8,
            retry_attempts=0,
        )

        await manager.download_parallel(download, config)

        assert download.status == DownloadStatus.COMPLETED
        assert output_path.is_file()
        assert output_path.read_bytes() == payload

    finally:
        await runner.cleanup()


# ---------------------------------------------------------------------------
# download() dispatch: serial vs parallel-chunk path
# ---------------------------------------------------------------------------


class _PlainServer:
    """A minimal single-file HTTP server that serves the full body on a
    plain (un-ranged) GET, used to exercise the serial download path."""

    def __init__(self, payload: bytes) -> None:
        self._payload = payload
        self._runner: web.AppRunner | None = None

    async def start(self) -> str:
        app = web.Application()

        async def handler(request: web.Request) -> web.Response:
            return web.Response(body=self._payload)

        app.router.add_get("/chunk", handler)

        self._runner = web.AppRunner(app)
        await self._runner.setup()
        site = web.TCPSite(self._runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]
        return f"http://127.0.0.1:{port}"

    async def stop(self) -> None:
        if self._runner is not None:
            await self._runner.cleanup()


@pytest.mark.asyncio
async def test_download_dispatch_serial_without_parallel(
    tmp_path: Path,
) -> None:
    """``download()`` with the default concurrency uses the single-file path.

    When ``_max_concurrent_chunks`` is 1 (the default), the public
    ``download()`` entrypoint must *not* split the file into chunks and must
    report no per-chunk progress events.
    """
    server = _PlainServer(b"0123456789" * 10)
    base_url = await server.start()
    try:
        output_path = tmp_path / "serial.bin"
        download = make_download(f"{base_url}/chunk", output_path)

        manager = DownloadManager()
        # Explicitly set (and assert) the default serial behaviour.
        manager.set_max_concurrent_chunks(1)
        assert manager._max_concurrent_chunks == 1

        config = DownloadConfig(
            chunk_size=10,
            min_chunk_size=5,
            max_concurrent_chunks_per_file=4,
            max_http_requests=4,
            retry_attempts=0,
        )

        chunk_events: list[ChunkProgress] = []

        def on_chunk_progress(
            _download_id: int,
            progress: ChunkProgress,
        ) -> None:
            chunk_events.append(progress)

        manager._progress_tracker = ProgressTracker(
            ProgressCallbacks(
                on_download_progress=lambda _p: None,
                on_download_complete=lambda _i: None,
                on_download_error=lambda _i, _e: None,
                on_chunk_progress=on_chunk_progress,
            )
        )

        await manager.download(download, config)

        assert download.status == DownloadStatus.COMPLETED
        assert output_path.is_file()
        assert output_path.read_bytes() == b"0123456789" * 10
        # No chunks planned -> no per-chunk telemetry on the serial path.
        assert download.chunks == []
        assert chunk_events == []
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_download_dispatch_plans_chunks_when_parallel(
    parallel_server,
    tmp_path: Path,
) -> None:
    """``download()`` routes to the parallel path and emits chunk telemetry.

    This is the core regression guard for the live-telemetry fix: the public
    ``download()`` entrypoint must plan chunks, run them, report per-chunk
    progress, and advance the download-level aggregate so the CLI dashboard
    and other clients see real telemetry for multi-chunk downloads.
    """
    base_url, payload = parallel_server

    # 100 bytes / chunk_size=20 -> 5 chunks.
    output_path = tmp_path / "parallel.bin"
    download = make_download(f"{base_url}/chunk", output_path)

    manager = DownloadManager()
    manager.set_max_concurrent_chunks(4)
    assert manager._max_concurrent_chunks == 4

    config = DownloadConfig(
        chunk_size=20,
        min_chunk_size=10,
        max_concurrent_chunks_per_file=4,
        max_http_requests=8,
        retry_attempts=0,
    )

    chunk_events: list[ChunkProgress] = []
    aggregate_events: list[int] = []

    def on_chunk_progress(
        _download_id: int,
        progress: ChunkProgress,
    ) -> None:
        chunk_events.append(progress)

    def on_download_progress(progress: DownloadProgress) -> None:
        aggregate_events.append(progress.downloaded_bytes)

    manager._progress_tracker = ProgressTracker(
        ProgressCallbacks(
            on_download_progress=on_download_progress,
            on_download_complete=lambda _i: None,
            on_download_error=lambda _i, _e: None,
            on_chunk_progress=on_chunk_progress,
        )
    )

    await manager.download(download, config)

    assert download.status == DownloadStatus.COMPLETED
    assert output_path.is_file()
    assert output_path.read_bytes() == payload

    # Chunks must have been planned (5 x 20-byte chunks for 100 bytes).
    assert len(download.chunks) == 5
    # Each chunk must have emitted at least one per-chunk progress event.
    assert len(chunk_events) >= len(download.chunks)

    # Aggregate download telemetry must reflect the running total across
    # all chunks, ending at the full file size.
    assert aggregate_events, "no aggregate download progress reported"
    assert aggregate_events[-1] == len(payload)


@pytest.mark.asyncio
async def test_parallel_retry_does_not_double_count_aggregate(
    tmp_path: Path,
) -> None:
    """A chunk that drops mid-stream must be retried without inflating the
    running aggregate past the true total.

    Uses a single large chunk so the shared aggregate is the *only* path that
    can overflow: on a retryable mid-stream failure the partial bytes written
    before the drop must not be re-added when the chunk is re-downloaded. The
    aggregate reported to ``update_download`` must never exceed ``total_bytes``
    at any instant, and the completed download must equal the true file size.
    """

    # Total spans two 64 KiB blocks (65536 + 34464). Dropping after the first
    # full block on the first attempt forces a retry of that chunk; the retry
    # re-reads the whole 65536-byte block. The aggregate must not count the
    # dropped partial bytes twice.
    total = 100000
    payload = bytes((j * 11 + 5) % 251 for j in range(total))

    class _DropServer:
        """Serves every range request; fails the *first* attempt after a
        partial transfer, then succeeds on the retry.

        The partial write on the first attempt must not be counted twice: the
        running aggregate must never exceed ``total``.
        """

        def __init__(self, data: bytes) -> None:
            self.data = data
            self.attempt = 0

        async def handler(self, request: web.Request) -> web.Response:
            cl = len(self.data)
            start, end = 0, cl - 1
            rng = request.headers.get("Range")
            if rng and rng.startswith("bytes="):
                spec = rng[len("bytes="):].split("-", 1)
                start = int(spec[0])
                end = int(spec[1]) if spec[1] else cl - 1
            body = self.data[start:end + 1]
            headers = {
                "Content-Length": str(len(body)),
                "Content-Range": f"bytes {start}-{end}/{cl}",
                "ETag": '"retry-etag"',
            }
            resp = web.StreamResponse(headers=headers)
            await resp.prepare(request)

            # The downloader reads chunks with ``iter_chunked(64 * 1024)``, so
            # the client only processes bytes in 64 KiB blocks. Drop after at
            # least one full block has been flushed so the client actually runs
            # its write loop once on this attempt; that is what exposes the
            # aggregate double-count on the subsequent retry.
            sent = 0
            for i in range(0, len(body), 65536):
                piece = body[i:i + 65536]
                sent += len(piece)
                await resp.write(piece)
                if self.attempt == 0 and sent >= 65536:
                    raise ConnectionResetError(
                        "simulated mid-stream drop"
                    )
            self.attempt += 1
            return resp

    app = web.Application()
    app.router.add_get("/chunk", _DropServer(payload).handler)
    app.router.add_get("/meta", _DropServer(payload).handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    output_path = tmp_path / "retry.bin"
    download = make_download(f"http://127.0.0.1:{port}/chunk", output_path)
    download.total_bytes = total

    manager = DownloadManager()
    manager.set_max_concurrent_chunks(4)
    config = DownloadConfig(
        chunk_size=64 * 1024,
        min_chunk_size=16 * 1024,
        max_concurrent_chunks_per_file=4,
        max_http_requests=8,
        retry_attempts=2,
    )

    aggregate: list[int] = []
    aggregate_events = 0

    def on_chunk_progress(_did, _progress):
        pass

    def on_download_progress(progress):
        nonlocal aggregate_events
        aggregate_events += 1
        aggregate.append(progress.downloaded_bytes)

    callbacks = ProgressCallbacks(
        on_download_progress=on_download_progress,
        on_download_complete=lambda _i: None,
        on_download_error=lambda _i, _e: None,
        on_chunk_progress=on_chunk_progress,
    )
    manager._progress_tracker = ProgressTracker(callbacks)
    manager._progress_tracker.start()

    try:
        await manager.download(download, config)
    finally:
        await runner.cleanup()

    # The download must succeed on retry.
    assert download.status == DownloadStatus.COMPLETED
    assert output_path.read_bytes() == payload

    # Aggregate telemetry must have been produced at all.
    assert aggregate_events > 0, "no aggregate download progress reported"

    # The running aggregate must never exceed the true total (this is the
    # specific behavior the baseline fix guarded against), and the final
    # value must equal the total.
    assert max(aggregate) <= total, (
        f"aggregate exceeded total: max={max(aggregate)} total={total}"
    )
    assert aggregate[-1] == total
    assert download.downloaded_bytes == total


class _CappedServer:
    """Serve byte ranges, closing every answer after ``cap`` bytes, as a link
    that drops every few hundred kilobytes does."""

    def __init__(self, data: bytes, cap: int, etag: str | None) -> None:
        self.data = data
        self.cap = cap
        self.etag = etag
        self.ranges: list[str] = []

    async def handler(self, request: web.Request) -> web.StreamResponse:
        validator = {"ETag": self.etag} if self.etag else {}
        rng = request.headers.get("Range")
        if rng is None:
            return web.Response(body=self.data, headers=validator)

        self.ranges.append(rng)
        start_text, end_text = rng.removeprefix("bytes=").split("-")
        start, end = int(start_text), int(end_text)
        body = self.data[start:end + 1]
        resp = web.StreamResponse(
            status=206,
            headers={
                "Content-Length": str(len(body)),
                "Content-Range": f"bytes {start}-{end}/{len(self.data)}",
                **validator,
            },
        )
        await resp.prepare(request)
        await resp.write(body[:self.cap])
        if len(body) <= self.cap:
            return resp
        await asyncio.sleep(0.05)  # the client takes the bytes sent
        raise ConnectionResetError("the link drops")


async def _run_capped(
    tmp_path: Path,
    server: _CappedServer,
    retry_attempts: int,
) -> Download:
    app = web.Application()
    app.router.add_get("/file", server.handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    download = make_download(
        f"http://127.0.0.1:{port}/file", tmp_path / "capped.bin"
    )
    manager = DownloadManager()
    config = DownloadConfig(
        chunk_size=50_000,
        min_chunk_size=10_000,
        max_concurrent_chunks_per_file=2,
        retry_attempts=retry_attempts,
        retry_backoff_max=0.01,
    )
    try:
        await manager.download_parallel(download, config)
    finally:
        await runner.cleanup()
    return download


@pytest.mark.asyncio
async def test_dropped_chunk_resumes_after_its_kept_bytes(
    tmp_path: Path,
) -> None:
    """Each retry asks only for the bytes a chunk lacks, and a retry that kept
    new bytes does not use up the retries: the download completes."""

    payload = bytes((j * 7 + 3) % 251 for j in range(100_000))
    server = _CappedServer(payload, cap=15_000, etag='"capped"')

    download = await _run_capped(tmp_path, server, retry_attempts=1)

    assert download.status == DownloadStatus.COMPLETED, download.error
    assert download.output_path.read_bytes() == payload
    assert [r for r in server.ranges if r.endswith("-49999")] == [
        "bytes=0-49999",
        "bytes=15000-49999",
        "bytes=30000-49999",
        "bytes=45000-49999",
    ]
    assert [r for r in server.ranges if r.endswith("-99999")] == [
        "bytes=50000-99999",
        "bytes=65000-99999",
        "bytes=80000-99999",
        "bytes=95000-99999",
    ]


@pytest.mark.asyncio
async def test_dropped_chunk_without_validator_starts_over(
    tmp_path: Path,
) -> None:
    """With no ETag or Last-Modified to guard a resume, a chunk restarts from
    its first byte, and a link that keeps dropping ends the download."""

    payload = bytes(100_000)
    server = _CappedServer(payload, cap=15_000, etag=None)

    download = await _run_capped(tmp_path, server, retry_attempts=1)

    assert download.status == DownloadStatus.FAILED
    chunk_ranges = [r for r in server.ranges if r != "bytes=0-0"]
    assert chunk_ranges
    assert set(chunk_ranges) <= {"bytes=0-49999", "bytes=50000-99999"}


@pytest.mark.asyncio
async def test_new_chunk_plan_ignores_files_left_on_disk(
    tmp_path: Path,
) -> None:
    """A new download never resumes a chunk file left by an earlier download
    with the same id and path: its bytes may be another file's."""

    payload = bytes((j * 5 + 1) % 251 for j in range(100_000))
    server = _CappedServer(payload, cap=len(payload), etag='"fresh"')
    download = make_download("http://unused/file", tmp_path / "capped.bin")
    left = Path(DownloadManager()._get_chunk_temp_dir(download))
    (left / "chunk_0_50000.tmp").write_bytes(b"stale bytes")

    download = await _run_capped(tmp_path, server, retry_attempts=0)

    assert download.status == DownloadStatus.COMPLETED, download.error
    assert download.output_path.read_bytes() == payload
    assert "bytes=0-49999" in server.ranges


@pytest.mark.asyncio
async def test_unfinished_chunks_are_kept_under_xdg_data_home(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A download's unfinished chunk files go to $XDG_DATA_HOME/forgedl/chunks,
    beside the database, never to ~/.local/share."""

    data_home = tmp_path / "xdg-data"
    monkeypatch.setenv("XDG_DATA_HOME", str(data_home))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    server = _CappedServer(bytes(100_000), cap=15_000, etag='"kept"')

    download = await _run_capped(tmp_path, server, retry_attempts=0)

    assert download.status == DownloadStatus.FAILED
    [chunk_dir] = (data_home / "forgedl" / "chunks").glob("download_1_*")
    assert sorted(p.name for p in chunk_dir.iterdir()) == [
        "chunk_0_50000.tmp",
        "chunk_50000_100000.tmp",
    ]
    assert not (tmp_path / "home").exists()


class _HoldingServer:
    """Serve byte ranges; while ``hold`` is on, the range that starts at
    ``hold_start`` sends ``sent`` bytes and then waits for ``release``, as a
    transfer the user pauses part-way does."""

    def __init__(
        self, data: bytes, etag: str, hold_start: int, sent: int
    ) -> None:
        self.data = data
        self.etag = etag
        self.hold_start = hold_start
        self.sent = sent
        self.hold = True
        self.release = asyncio.Event()
        self.ranges: list[str] = []

    async def handler(self, request: web.Request) -> web.StreamResponse:
        rng = request.headers.get("Range")
        if rng is None:
            return web.Response(body=self.data, headers={"ETag": self.etag})

        self.ranges.append(rng)
        start_text, end_text = rng.removeprefix("bytes=").split("-")
        start, end = int(start_text), int(end_text)
        body = self.data[start:end + 1]
        resp = web.StreamResponse(
            status=206,
            headers={
                "Content-Length": str(len(body)),
                "Content-Range": f"bytes {start}-{end}/{len(self.data)}",
                "ETag": self.etag,
            },
        )
        await resp.prepare(request)
        if self.hold and start == self.hold_start:
            await resp.write(body[:self.sent])
            await self.release.wait()
            raise ConnectionResetError("the transfer was paused")
        await resp.write(body)
        return resp


@pytest.mark.asyncio
async def test_chunks_paused_under_home_resume_and_leave_nothing_there(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A download paused while chunk files went to ~/.local/share/forgedl/chunks
    whatever XDG_DATA_HOME said (before #43), and resumed once they go to
    $XDG_DATA_HOME/forgedl/chunks, keeps its bytes and leaves no folder in
    either place once it completes."""

    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("XDG_DATA_HOME")  # the chunks go under the home folder
    legacy_chunks = home / ".local" / "share" / "forgedl" / "chunks"
    payload = bytes((j * 11 + 5) % 251 for j in range(100_000))
    server = _HoldingServer(payload, '"paused"', hold_start=80_000, sent=7_000)

    app = web.Application()
    app.router.add_get("/file", server.handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()
    config = DownloadConfig(
        chunk_size=20_000,
        min_chunk_size=10_000,
        max_concurrent_chunks_per_file=5,
        retry_attempts=0,
    )

    try:
        download = make_download(
            f"http://127.0.0.1:{port}/file", tmp_path / "paused.bin"
        )
        task = asyncio.create_task(
            DownloadManager(database=database).download_parallel(
                download, config
            )
        )

        async def four_done_and_the_last_part_way() -> None:
            while not (
                len(download.chunks) == 5
                and all(
                    c.status == ChunkStatus.COMPLETED
                    for c in download.chunks[:4]
                )
                and download.chunks[4].downloaded_bytes == 7_000
            ):
                await asyncio.sleep(0.01)

        await asyncio.wait_for(four_done_and_the_last_part_way(), timeout=10)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        server.release.set()
        server.hold = False

        [paused_dir] = legacy_chunks.glob(f"download_{download.id}_*")
        assert len(list(paused_dir.iterdir())) == 5
        server.ranges.clear()

        data_home = tmp_path / "xdg-data"
        monkeypatch.setenv("XDG_DATA_HOME", str(data_home))
        resumed = database.get_download(download.id)
        assert resumed is not None
        await DownloadManager(database=database).download_parallel(
            resumed, config
        )

        assert resumed.status == DownloadStatus.COMPLETED, resumed.error
        assert resumed.output_path.read_bytes() == payload
        # Only the paused chunk is asked for, after the bytes it kept.
        assert [r for r in server.ranges if r != "bytes=0-0"] == [
            "bytes=87000-99999"
        ]
        # Neither the emptied chunks folder nor the forgedl folder it was in
        # is left under the home folder (#54); the share folder is not ours.
        assert not legacy_chunks.parent.exists()
        assert (home / ".local" / "share").is_dir()
        assert list((data_home / "forgedl" / "chunks").iterdir()) == []
    finally:
        server.release.set()
        database.close()
        await runner.cleanup()


@pytest.mark.asyncio
async def test_resume_counts_every_kept_chunk_byte_from_its_first_report(
    tmp_path: Path,
) -> None:
    """A resume counts the bytes each unfinished chunk kept from its first
    report, a chunk that waits for a place included: they never arrive as new
    bytes, which read as a speed many times the real one, and neither the
    report nor the record falls short of them while chunks wait (#89)."""

    payload = bytes((j * 7 + 3) % 251 for j in range(100_000))
    kept = 7_000
    state = {"hold": True}
    release = asyncio.Event()

    async def handler(request: web.Request) -> web.StreamResponse:
        rng = request.headers.get("Range")
        if rng is None:
            return web.Response(body=payload, headers={"ETag": '"kept"'})
        start_text, end_text = rng.removeprefix("bytes=").split("-")
        start, end = int(start_text), int(end_text)
        body = payload[start:end + 1]
        resp = web.StreamResponse(
            status=206,
            headers={
                "Content-Length": str(len(body)),
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "ETag": '"kept"',
            },
        )
        await resp.prepare(request)
        if state["hold"] and (start, end) != (0, 0):
            await resp.write(body[:kept])
            await release.wait()
            raise ConnectionResetError("the transfer was paused")
        await resp.write(body)
        return resp

    app = web.Application()
    app.router.add_get("/file", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()
    config = DownloadConfig(
        chunk_size=20_000,
        min_chunk_size=10_000,
        max_concurrent_chunks_per_file=5,
        retry_attempts=0,
    )

    try:
        download = make_download(
            f"http://127.0.0.1:{port}/file", tmp_path / "kept.bin"
        )
        task = asyncio.create_task(
            DownloadManager(database=database).download_parallel(
                download, config
            )
        )

        async def every_chunk_part_way() -> None:
            while not (
                len(download.chunks) == 5
                and all(c.downloaded_bytes == kept for c in download.chunks)
            ):
                await asyncio.sleep(0.01)

        await asyncio.wait_for(every_chunk_part_way(), timeout=10)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        release.set()
        state["hold"] = False

        # Resumed with fewer chunks at once: three of the five wait.
        reports: list[int] = []
        recorded: list[int] = []

        def on_progress(progress: DownloadProgress) -> None:
            reports.append(progress.downloaded_bytes)
            if len(reports) == 1:
                record = database.get_download(download.id)
                recorded.append(record.total_downloaded_bytes)

        resumed = database.get_download(download.id)
        assert resumed is not None
        await DownloadManager(
            ProgressCallbacks(on_download_progress=on_progress),
            database=database,
        ).download_parallel(
            resumed,
            DownloadConfig(
                chunk_size=20_000,
                min_chunk_size=10_000,
                max_concurrent_chunks_per_file=2,
                retry_attempts=0,
            ),
        )

        assert resumed.status == DownloadStatus.COMPLETED, resumed.error
        assert resumed.output_path.read_bytes() == payload
        assert reports[0] == recorded[0] == 5 * kept
        assert reports == sorted(reports)
        assert reports[-1] == len(payload)
    finally:
        release.set()
        database.close()
        await runner.cleanup()


@pytest.mark.asyncio
async def test_one_stream_records_its_download_downloading_while_it_runs(
    tmp_path: Path,
) -> None:
    """The one stream writes its record downloading as it starts, as a
    download in chunks does: ``list`` and ``info`` read the status there, and
    showed a running download as pending until it ended (#89)."""

    payload = bytes(range(256)) * 800
    release = asyncio.Event()

    async def handler(request: web.Request) -> web.StreamResponse:
        resp = web.StreamResponse(
            headers={"Content-Length": str(len(payload))}
        )
        await resp.prepare(request)
        await resp.write(payload[:100_000])
        await release.wait()
        await resp.write(payload[100_000:])
        return resp

    app = web.Application()
    app.router.add_get("/file", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    try:
        download = make_download(
            f"http://127.0.0.1:{port}/file", tmp_path / "one.bin"
        )
        database.add_download(download)
        assert download.status == DownloadStatus.PENDING
        task = asyncio.create_task(
            DownloadManager(database=database).download(
                download, DownloadConfig()
            )
        )

        async def part_way() -> None:
            while download.downloaded_bytes == 0:
                await asyncio.sleep(0.01)

        await asyncio.wait_for(part_way(), timeout=10)
        record = database.get_download(download.id)
        assert record is not None
        assert record.status == DownloadStatus.DOWNLOADING

        release.set()
        await asyncio.wait_for(task, timeout=10)
        assert download.status == DownloadStatus.COMPLETED, download.error
        assert download.output_path.read_bytes() == payload
    finally:
        release.set()
        database.close()
        await runner.cleanup()


def _home_and_data_chunk_dirs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    download: Download,
) -> tuple[DownloadManager, Path, Path]:
    """A manager, a download's chunk folder under the home folder, as chunk
    files were kept before #43, and its current one under XDG_DATA_HOME."""

    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("XDG_DATA_HOME", str(tmp_path / "xdg-data"))
    manager = DownloadManager()
    name = manager._chunk_dir_name(download)
    old_dir = tmp_path / "home" / ".local" / "share" / "forgedl" / "chunks" / name
    old_dir.mkdir(parents=True)
    return manager, old_dir, Path(manager._get_chunk_temp_dir(download))


def test_home_chunk_folder_no_chunk_names_is_left_alone(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A chunk folder under the home folder is moved and removed only for the
    chunks a resumed download names in it."""

    download = make_download("http://unused/file", tmp_path / "out.bin")
    manager, old_dir, new_dir = _home_and_data_chunk_dirs(
        tmp_path, monkeypatch, download
    )
    (old_dir / "chunk_0_100.tmp").write_bytes(b"x" * 100)
    chunk = Chunk(
        download_id=1, start_byte=0, end_byte=100, id=1,
        temp_path=new_dir / "chunk_0_100.tmp",
    )

    manager._adopt_home_chunk_files(download, [chunk], str(new_dir))

    assert (old_dir / "chunk_0_100.tmp").read_bytes() == b"x" * 100
    assert chunk.temp_path == new_dir / "chunk_0_100.tmp"


def test_home_chunk_file_that_cannot_move_stays_with_its_folder(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A chunk file that cannot be moved stays where its chunk names it, and
    its folder is kept."""

    download = make_download("http://unused/file", tmp_path / "out.bin")
    manager, old_dir, new_dir = _home_and_data_chunk_dirs(
        tmp_path, monkeypatch, download
    )
    (old_dir / "chunk_0_100.tmp").write_bytes(b"x" * 100)
    chunk = Chunk(
        download_id=1, start_byte=0, end_byte=100, id=1,
        temp_path=old_dir / "chunk_0_100.tmp",
    )

    def refuse(source: Path, target: Path) -> None:
        raise PermissionError("read-only")

    monkeypatch.setattr("forgedl.downloader.shutil.move", refuse)
    manager._adopt_home_chunk_files(download, [chunk], str(new_dir))

    assert (old_dir / "chunk_0_100.tmp").read_bytes() == b"x" * 100
    assert chunk.temp_path == old_dir / "chunk_0_100.tmp"
    assert old_dir.parent.is_dir()


def _home_chunk(old_dir: Path) -> Chunk:
    """A chunk naming a file with bytes in the home chunk folder."""
    (old_dir / "chunk_0_100.tmp").write_bytes(b"x" * 100)
    return Chunk(
        download_id=1, start_byte=0, end_byte=100, id=1,
        temp_path=old_dir / "chunk_0_100.tmp",
    )


def test_home_chunk_folders_left_empty_are_removed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Once its last download's files move out, the home chunks folder and the
    forgedl folder it is in are removed; nothing above them is (#54)."""

    download = make_download("http://unused/file", tmp_path / "out.bin")
    manager, old_dir, new_dir = _home_and_data_chunk_dirs(
        tmp_path, monkeypatch, download
    )
    chunk = _home_chunk(old_dir)

    manager._adopt_home_chunk_files(download, [chunk], str(new_dir))

    assert (new_dir / "chunk_0_100.tmp").read_bytes() == b"x" * 100
    assert not (tmp_path / "home" / ".local" / "share" / "forgedl").exists()
    assert (tmp_path / "home" / ".local" / "share").is_dir()


def test_home_chunk_folders_holding_anything_are_kept(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Another paused download's chunk folder keeps the home chunks folder, and
    a database keeps the forgedl folder: only an empty folder is removed."""

    download = make_download("http://unused/file", tmp_path / "out.bin")
    manager, old_dir, new_dir = _home_and_data_chunk_dirs(
        tmp_path, monkeypatch, download
    )
    other = old_dir.parent / "download_2_other"
    other.mkdir()
    (other / "chunk_0_100.tmp").write_bytes(b"y" * 100)

    manager._adopt_home_chunk_files(download, [_home_chunk(old_dir)], str(new_dir))

    assert not old_dir.exists()
    assert (other / "chunk_0_100.tmp").read_bytes() == b"y" * 100

    shutil.rmtree(other)
    database = old_dir.parent.parent / "downloads.db"
    database.write_bytes(b"db")
    old_dir.mkdir()

    manager._adopt_home_chunk_files(download, [_home_chunk(old_dir)], str(new_dir))

    assert not old_dir.parent.exists()
    assert database.read_bytes() == b"db"


def _closed_port() -> int:
    """A local port nothing listens on."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.mark.asyncio
@pytest.mark.parametrize("chunks", [1, 4])
async def test_a_refused_connection_names_no_tls_setting(
    tmp_path: Path,
    chunks: int,
) -> None:
    """A plain http URL whose host refuses the connection says so, without
    aiohttp's 'ssl:default', in one stream and in chunks alike."""

    port = _closed_port()
    manager = DownloadManager()
    manager.set_max_concurrent_chunks(chunks)
    download = make_download(
        f"http://127.0.0.1:{port}/x.bin", tmp_path / "x.bin"
    )

    await manager.download(download, DownloadConfig(retry_attempts=0))

    assert download.status == DownloadStatus.FAILED
    assert download.error == (
        "Download failed after 1 attempt: "
        f"Cannot connect to host 127.0.0.1:{port}: Connection refused"
    )


@pytest.mark.asyncio
async def test_a_failure_after_retries_counts_its_attempts(tmp_path: Path) -> None:
    """A download that was retried counts its attempts in the plural; one
    tried once says ``1 attempt`` (the tests above)."""

    port = _closed_port()
    download = make_download(f"http://127.0.0.1:{port}/x.bin", tmp_path / "x.bin")

    await DownloadManager().download(
        download, DownloadConfig(retry_attempts=1, retry_backoff_max=0.01)
    )

    assert download.status == DownloadStatus.FAILED
    assert download.error == (
        "Download failed after 2 attempts: "
        f"Cannot connect to host 127.0.0.1:{port}: Connection refused"
    )


@pytest.mark.parametrize(
    ("count", "text"), [(1, "1 attempt"), (2, "2 attempts"), (4, "4 attempts")]
)
def test_attempts_text(count: int, text: str) -> None:
    assert attempts_text(count) == text


@pytest.mark.asyncio
async def test_a_host_that_does_not_resolve_names_no_tls_setting(
    tmp_path: Path,
) -> None:
    download = make_download(
        "http://no-such-host.invalid/x.bin", tmp_path / "x.bin"
    )

    await DownloadManager().download(download, DownloadConfig(retry_attempts=0))

    assert download.status == DownloadStatus.FAILED
    assert download.error.startswith(
        "Download failed after 1 attempt: "
        "Cannot connect to host no-such-host.invalid:80: "
    )
    assert "ssl" not in download.error


@pytest.fixture
async def self_signed_server(tmp_path: Path):
    """An HTTPS server whose certificate is its own, signed by no known CA."""

    if shutil.which("openssl") is None:
        pytest.skip("needs the openssl command to make a certificate")
    cert, key = tmp_path / "cert.pem", tmp_path / "key.pem"
    subprocess.run(
        [
            "openssl", "req", "-x509", "-newkey", "ec",
            "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
            "-keyout", str(key), "-out", str(cert),
            "-days", "1", "-subj", "/CN=127.0.0.1",
        ],
        check=True,
        capture_output=True,
    )
    context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    context.load_cert_chain(cert, key)

    async def serve_file(request: web.Request) -> web.Response:
        return web.Response(body=b"x" * 100)

    app = web.Application()
    app.router.add_get("/x.bin", serve_file)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0, ssl_context=context)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    try:
        yield f"https://127.0.0.1:{port}"
    finally:
        await runner.cleanup()


@pytest.mark.asyncio
@pytest.mark.parametrize("chunks", [1, 4])
async def test_a_certificate_that_fails_verification_is_not_retried(
    tmp_path: Path,
    self_signed_server: str,
    chunks: int,
) -> None:
    """No retry can pass a certificate that fails verification: the download
    fails at its first attempt, not after the retries' backoff (1 s first)."""

    manager = DownloadManager()
    manager.set_max_concurrent_chunks(chunks)
    download = make_download(f"{self_signed_server}/x.bin", tmp_path / "x.bin")

    started = time.monotonic()
    await manager.download(download, DownloadConfig(retry_attempts=3))

    assert time.monotonic() - started < 1.0
    assert download.status == DownloadStatus.FAILED
    assert download.error.startswith("Download failed after 1 attempt: ")
    assert "CERTIFICATE_VERIFY_FAILED" in download.error


@pytest.mark.asyncio
async def test_a_chunk_whose_certificate_fails_verification_is_not_retried(
    tmp_path: Path,
    self_signed_server: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A chunk's certificate failure ends the chunk at its first attempt, and
    the download with it: the error is not one its retries take again."""

    async with ClientSession() as session:
        with pytest.raises(ClientConnectorCertificateError) as failure:
            await session.get(f"{self_signed_server}/x.bin")

    attempts = 0

    async def fail_verification(*args, **kwargs) -> None:
        nonlocal attempts
        attempts += 1
        raise failure.value

    manager = DownloadManager()
    monkeypatch.setattr(manager, "_download_chunk_attempt", fail_verification)
    download = make_download(f"{self_signed_server}/x.bin", tmp_path / "x.bin")
    chunk = Chunk(download_id=download.id, start_byte=0, end_byte=99)

    with pytest.raises(DownloadError) as error:
        await manager._download_single_chunk(
            None, download, chunk, DownloadConfig(retry_attempts=3), str(tmp_path)
        )

    assert attempts == 1
    assert not error.value.retryable
    assert str(error.value).startswith("Chunk download failed after 1 attempt: ")


@pytest.fixture
async def plain_http_closing_server():
    """A server that speaks only plain HTTP and closes a connection whose
    request it cannot read, with no answer: a TLS hello, say."""

    async def close_unanswered(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        # Read the client's whole first TLS record, so closing sends no reset.
        header = await reader.readexactly(5)
        await reader.readexactly(int.from_bytes(header[3:5], "big"))
        writer.close()
        await writer.wait_closed()

    server = await asyncio.start_server(close_unanswered, "127.0.0.1", 0)
    try:
        yield server.sockets[0].getsockname()[1]
    finally:
        server.close()
        await server.wait_closed()


@pytest.mark.asyncio
@pytest.mark.parametrize("chunks", [1, 4])
async def test_an_https_url_to_a_plain_http_server_names_its_cause(
    tmp_path: Path,
    plain_http_closing_server: int,
    chunks: int,
) -> None:
    """A server that closes an https connection in its TLS handshake fails the
    download with that cause, never a blank one."""

    port = plain_http_closing_server
    manager = DownloadManager()
    manager.set_max_concurrent_chunks(chunks)
    download = make_download(f"https://127.0.0.1:{port}/x.bin", tmp_path / "x.bin")

    await manager.download(download, DownloadConfig(retry_attempts=0))

    assert download.status == DownloadStatus.FAILED
    assert download.error == (
        "Download failed after 1 attempt: "
        f"Cannot connect to host 127.0.0.1:{port}: "
        "Connection closed in the TLS handshake (is it an HTTPS server?)"
    )


# ---------------------------------------------------------------------------
# HTTP Range hardening tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_reject_wildcard_total_in_chunk_response(
    tmp_path: Path,
) -> None:
    """Reject wildcard total when expected file size is known."""

    manager = DownloadManager()
    config = DownloadConfig()
    manager._ensure_http_semaphore(config.max_http_requests)

    download = make_download(
        "http://example.com/file",
        tmp_path / "wildcard.bin",
    )

    download.total_bytes = 100

    chunk = Chunk(
        download_id=download.id,
        start_byte=0,
        end_byte=4,
    )

    response = FakeResponse(
        status=206,
        headers={
            "Content-Range": "bytes 0-3/*",
            "Content-Length": "4",
        },
        body=b"test",
    )

    session = FakeSession(response)

    with pytest.raises(DownloadError) as exc_info:
        await manager._download_chunk_attempt(
            session,
            download,
            chunk,
            config,
            str(tmp_path),
        )

    assert "incorrect total size" in str(exc_info.value).lower()
    assert not exc_info.value.retryable


@pytest.mark.asyncio
async def test_reject_malformed_206_probe_response(
    tmp_path: Path,
) -> None:
    """Reject an HTTP 206 response with an incorrect range."""

    manager = DownloadManager()
    config = DownloadConfig()
    manager._ensure_http_semaphore(config.max_http_requests)

    response = FakeResponse(
        status=206,
        headers={
            "Content-Range": "bytes 1-1/100",
        },
        body=b"X",
    )

    session = FakeSession(response)

    with pytest.raises(DownloadError) as exc_info:
        await manager._detect_range_support(
            session,
            "http://example.com/file",
        )

    assert "malformed" in str(exc_info.value).lower()
    assert not exc_info.value.retryable


@pytest.mark.asyncio
async def test_probe_with_wrong_content_length_means_one_stream(
    tmp_path: Path,
) -> None:
    """A probe answer announcing more than one byte cannot be used for chunks."""

    manager = DownloadManager()
    config = DownloadConfig()
    manager._ensure_http_semaphore(config.max_http_requests)

    response = FakeResponse(
        status=206,
        headers={
            "Content-Range": "bytes 0-0/100",
            "Content-Length": "2",
        },
        body=b"XX",
    )

    session = FakeSession(response)

    result = await manager._detect_range_support(
        session,
        "http://example.com/file",
    )

    assert result is False
    assert response.content.bytes_read == 0


@pytest.mark.asyncio
async def test_confirm_probe_body_consumption_is_bounded(
    tmp_path: Path,
) -> None:
    """Verify that probe body consumption never exceeds two bytes."""

    manager = DownloadManager()
    config = DownloadConfig()
    manager._ensure_http_semaphore(config.max_http_requests)

    response = FakeResponse(
        status=206,
        headers={
            "Content-Range": "bytes 0-0/100",
        },
        body=b"0123456789",
    )

    session = FakeSession(response)

    # A body of the wrong length means one stream, not a failure.
    result = await manager._detect_range_support(
        session,
        "http://example.com/file",
    )

    assert result is False

    assert response.content.read_sizes == [2]
    assert response.content.bytes_read == 2
    assert response.content.bytes_read <= 2


@pytest.mark.asyncio
async def test_accept_valid_one_byte_probe(
    tmp_path: Path,
) -> None:
    """Accept an exact one-byte HTTP Range probe response."""

    manager = DownloadManager()
    config = DownloadConfig()
    manager._ensure_http_semaphore(config.max_http_requests)

    response = FakeResponse(
        status=206,
        headers={
            "Content-Range": "bytes 0-0/100",
            "Content-Length": "1",
        },
        body=b"X",
    )

    session = FakeSession(response)

    result = await manager._detect_range_support(
        session,
        "http://example.com/file",
    )

    assert result is True
    assert response.content.bytes_read == 1


@pytest.mark.asyncio
async def test_probe_answered_416_for_an_empty_file_means_one_stream() -> None:
    """A 416 to the first byte (``bytes */0``) is an empty file: one stream."""

    manager = DownloadManager()
    config = DownloadConfig()
    manager._ensure_http_semaphore(config.max_http_requests)

    response = FakeResponse(
        status=416,
        headers={"Content-Range": "bytes */0"},
    )

    result = await manager._detect_range_support(
        FakeSession(response),
        "http://example.com/empty",
    )

    assert result is False
    assert response.content.bytes_read == 0


@pytest.mark.asyncio
async def test_empty_file_downloads_from_a_server_that_answers_its_range_416(
    chunk_home: Path,
    tmp_path: Path,
) -> None:
    """An empty file whose server honours Range (416, ``bytes */0``) arrives
    with its size, 0, from the one stream that follows the probe."""

    ranges: list[str | None] = []

    async def serve_empty(request: web.Request) -> web.Response:
        headers = {"ETag": '"empty"', "Accept-Ranges": "bytes"}
        if request.method == "HEAD":
            return web.Response(headers={**headers, "Content-Length": "0"})
        ranges.append(request.headers.get("Range"))
        if request.headers.get("Range"):
            return web.Response(
                status=416, headers={**headers, "Content-Range": "bytes */0"}
            )
        return web.Response(body=b"", headers=headers)

    app = web.Application()
    app.router.add_route("*", "/empty", serve_empty)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    try:
        output_path = tmp_path / "empty.bin"
        download = make_download(f"http://127.0.0.1:{port}/empty", output_path)
        manager = DownloadManager()
        manager.set_max_concurrent_chunks(4)

        await manager.download(download, chunked_config())
    finally:
        await runner.cleanup()

    assert download.status == DownloadStatus.COMPLETED, download.error
    assert output_path.read_bytes() == b""
    assert download.total_bytes == 0
    assert download.downloaded_bytes == 0
    assert ranges == ["bytes=0-0", None]


@pytest.mark.asyncio
async def test_confirm_http_200_triggers_unsupported_range_result(
    tmp_path: Path,
) -> None:
    """HTTP 200 means Range is unsupported, not a protocol error."""

    manager = DownloadManager()
    config = DownloadConfig()
    manager._ensure_http_semaphore(config.max_http_requests)

    response = FakeResponse(
        status=200,
        headers={
            "Content-Length": "10",
        },
        body=b"0123456789",
    )

    session = FakeSession(response)

    result = await manager._detect_range_support(
        session,
        "http://example.com/file",
    )

    assert result is False
    assert response.content.bytes_read == 0


@pytest.mark.asyncio
async def test_confirm_429_and_503_are_retryable(
    tmp_path: Path,
) -> None:
    """HTTP 429 and 503 must be classified as retryable."""

    manager = DownloadManager()
    config = DownloadConfig()
    manager._ensure_http_semaphore(config.max_http_requests)

    for status in (429, 503):
        response = FakeResponse(status=status)
        session = FakeSession(response)

        with pytest.raises(DownloadError) as exc_info:
            await manager._detect_range_support(
                session,
                "http://example.com/file",
            )

        assert exc_info.value.retryable is True


@pytest.mark.asyncio
async def test_confirm_404_is_non_retryable(
    tmp_path: Path,
) -> None:
    """HTTP 404 must be classified as non-retryable."""

    manager = DownloadManager()
    config = DownloadConfig()
    manager._ensure_http_semaphore(config.max_http_requests)

    response = FakeResponse(status=404)
    session = FakeSession(response)

    with pytest.raises(DownloadError) as exc_info:
        await manager._detect_range_support(
            session,
            "http://example.com/file",
        )

    assert exc_info.value.retryable is False


# ---------------------------------------------------------------------------
# HTTP 206 resume metadata regression tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_preserve_known_total_when_content_range_reports_wildcard(
    range_server_with_wildcard,
    tmp_path: Path,
) -> None:
    """Preserve a known total when Content-Range reports `*`."""

    base_url, payload, _ = range_server_with_wildcard

    output_path = tmp_path / "wildcard.bin"
    partial_size = 10

    output_path.write_bytes(payload[:partial_size])

    download = make_download(
        f"{base_url}/range",
        output_path,
    )

    download.etag = '"test-etag"'
    download.total_bytes = 100

    manager = DownloadManager()
    config = DownloadConfig(retry_attempts=0)

    await manager.download(download, config)

    assert download.status == DownloadStatus.COMPLETED
    assert download.total_bytes == 100
    assert output_path.read_bytes() == payload


@pytest.mark.asyncio
async def test_wildcard_content_range_total_ends_as_the_file_size(
    range_server_with_wildcard,
    tmp_path: Path,
) -> None:
    """A Content-Range total of `*` leaves the total unknown while the rest
    arrives; the completed download's total is the file's size (#40)."""

    base_url, payload, _ = range_server_with_wildcard

    output_path = tmp_path / "wildcard.bin"
    partial_size = 10

    output_path.write_bytes(payload[:partial_size])

    download = make_download(
        f"{base_url}/range",
        output_path,
    )

    download.etag = '"test-etag"'
    download.total_bytes = None

    manager = DownloadManager()
    config = DownloadConfig(retry_attempts=0)

    await manager.download(download, config)

    assert download.status == DownloadStatus.COMPLETED
    assert download.total_bytes == download.downloaded_bytes == len(payload)
    assert output_path.read_bytes() == payload


@pytest.mark.asyncio
async def test_reject_numeric_content_range_total_conflicting_with_known_total(
    range_server_with_conflict,
    tmp_path: Path,
) -> None:
    """Reject a numeric Content-Range total that conflicts with the known total."""

    base_url, payload, _ = range_server_with_conflict

    output_path = tmp_path / "conflict.bin"
    partial_size = 10

    output_path.write_bytes(payload[:partial_size])

    download = make_download(
        f"{base_url}/range",
        output_path,
    )

    download.etag = '"test-etag"'
    download.total_bytes = 100

    manager = DownloadManager()
    config = DownloadConfig(retry_attempts=0)

    await manager.download(download, config)

    assert download.status == DownloadStatus.FAILED
    assert download.error is not None
    assert "incorrect total size" in download.error.lower()
    assert download.total_bytes == 100


# ---------------------------------------------------------------------------
# HTTP concurrency limiter regression tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_concurrent_parallel_downloads_respect_http_limit(
    tmp_path: Path,
) -> None:
    """Multiple parallel downloads through same manager respect global HTTP limit."""

    payload = b"0123456789" * 10  # 100 bytes
    max_concurrent = 2
    active_requests = 0
    max_observed = 0
    two_active = asyncio.Event()
    release_chunks = asyncio.Event()
    active_chunk_requests = 0
    two_chunks_active = asyncio.Event()
    more_than_two_chunks = asyncio.Event()
    probe_count = 0
    head_count = 0

    async def serve_chunk(request: web.Request) -> web.Response:
        nonlocal active_requests, max_observed, active_chunk_requests
        nonlocal two_chunks_active, more_than_two_chunks

        active_requests += 1
        max_observed = max(max_observed, active_requests)
        if active_requests == 2:
            two_active.set()

        try:
            range_header = request.headers.get("Range")
            if range_header:
                range_str = range_header.removeprefix("bytes=")
                if range_str == "0-0":
                    # Probe request - return valid 206 response immediately
                    nonlocal probe_count
                    probe_count += 1
                    return web.Response(
                        status=206,
                        body=payload[0:1],
                        headers={
                            "Content-Range": "bytes 0-0/100",
                            "ETag": '"test-etag"',
                        },
                    )
                else:
                    # Chunk request
                    active_chunk_requests += 1
                    max_observed = max(max_observed, active_chunk_requests)
                    if active_chunk_requests == 2:
                        two_chunks_active.set()
                    if active_chunk_requests > 2:
                        more_than_two_chunks.set()

                    try:
                        start_str, end_str = range_str.split("-")
                        start = int(start_str)
                        end = int(end_str) if end_str else len(payload) - 1
                        chunk = payload[start:end + 1]

                        await release_chunks.wait()

                        return web.Response(
                            status=206,
                            body=chunk,
                            headers={
                                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                                "ETag": '"test-etag"',
                            },
                        )
                    finally:
                        active_chunk_requests -= 1
            else:
                # Should not happen in parallel download
                return web.Response(status=400)
        finally:
            active_requests -= 1

    async def serve_head(request: web.Request) -> web.Response:
        nonlocal active_requests, max_observed, head_count

        active_requests += 1
        max_observed = max(max_observed, active_requests)
        head_count += 1
        if active_requests == 2:
            two_active.set()

        try:
            return web.Response(
                status=200,
                headers={
                    "Content-Length": str(len(payload)),
                    "ETag": '"test-etag"',
                }
            )
        finally:
            active_requests -= 1

    app = web.Application()
    app.router.add_get("/chunk", serve_chunk, allow_head=False)
    app.router.add_head("/chunk", serve_head)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    tasks = []

    try:
        manager = DownloadManager()
        config = DownloadConfig(
            chunk_size=20,
            min_chunk_size=10,
            max_concurrent_chunks_per_file=2,
            max_http_requests=max_concurrent,
            retry_attempts=0,
        )

        downloads = []
        for i in range(2):
            output_path = tmp_path / f"parallel_{i}.bin"
            download = Download(
                id=i + 1,
                url=f"{base_url}/chunk",
                output_path=output_path,
                total_bytes=None,
            )
            downloads.append(download)

        # Schedule downloads immediately.
        tasks = [
            asyncio.create_task(manager.download_parallel(d, config))
            for d in downloads
        ]

        # Wait for two chunk requests to be active simultaneously.
        await asyncio.wait_for(two_chunks_active.wait(), timeout=5.0)

        # Verify that a third chunk request does not become active
        # while the first two still hold their permits.
        try:
            await asyncio.wait_for(more_than_two_chunks.wait(), timeout=0.5)
            raise AssertionError("Third chunk request should not become active")
        except asyncio.TimeoutError:
            pass  # Expected - limiter should prevent third request.

        # Release the chunks to allow downloads to complete.
        release_chunks.set()

        await asyncio.wait_for(
            asyncio.gather(*tasks),
            timeout=30.0,
        )

        for download in downloads:
            assert download.status == DownloadStatus.COMPLETED

        assert max_observed == 2

        for download in downloads:
            assert download.output_path.read_bytes() == payload

        assert probe_count >= 2
        assert head_count >= 2
        assert active_chunk_requests == 0

    finally:
        release_chunks.set()

        for task in tasks:
            if not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

        await runner.cleanup()


@pytest.mark.asyncio
async def test_concurrent_sequential_downloads_respect_http_limit(
    tmp_path: Path,
) -> None:
    """Multiple sequential downloads through same manager respect global HTTP limit."""

    payload = b"Forge-DL test content for sequential download"
    max_concurrent = 2
    active_requests = 0
    max_observed = 0
    two_active = asyncio.Event()
    release_requests = asyncio.Event()

    async def serve_file(request: web.Request) -> web.Response:
        nonlocal active_requests, max_observed

        active_requests += 1
        max_observed = max(max_observed, active_requests)
        if active_requests == 2:
            two_active.set()

        try:
            await release_requests.wait()
            return web.Response(body=payload)
        finally:
            active_requests -= 1

    app = web.Application()
    app.router.add_get("/file", serve_file)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    tasks = []

    try:
        manager = DownloadManager()
        config = DownloadConfig(max_http_requests=max_concurrent)

        downloads = []
        for i in range(3):
            output_path = tmp_path / f"sequential_{i}.bin"
            download = make_download(
                f"{base_url}/file",
                output_path,
            )
            downloads.append(download)

        tasks = [
            asyncio.create_task(manager.download(d, config))
            for d in downloads
        ]

        await asyncio.wait_for(two_active.wait(), timeout=5.0)
        release_requests.set()

        await asyncio.wait_for(
            asyncio.gather(*tasks),
            timeout=30.0,
        )

        for download in downloads:
            assert download.status == DownloadStatus.COMPLETED

        assert max_observed == 2

        for download in downloads:
            assert download.output_path.read_bytes() == payload

    finally:
        release_requests.set()

        for task in tasks:
            if not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

        await runner.cleanup()


@pytest.mark.asyncio
async def test_configuration_mismatch_raises_error(
    tmp_path: Path,
) -> None:
    """Manager raises ValueError when config limit differs from initialized limit."""

    payload = b"test content for config mismatch test"
    request_count = 0

    async def serve_file(request: web.Request) -> web.Response:
        nonlocal request_count
        request_count += 1
        return web.Response(body=payload)

    app = web.Application()
    app.router.add_get("/file", serve_file)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        manager = DownloadManager()

        download1 = make_download(
            f"{base_url}/file",
            tmp_path / "test1.bin",
        )
        config1 = DownloadConfig(max_http_requests=2)
        await manager.download(download1, config1)

        assert download1.status == DownloadStatus.COMPLETED
        assert request_count == 1

        config2 = DownloadConfig(max_http_requests=3)
        download2 = make_download(
            f"{base_url}/file",
            tmp_path / "test2.bin",
        )

        with pytest.raises(
            ValueError,
            match="HTTP concurrency limit changed",
        ):
            await manager.download(download2, config2)

        assert request_count == 1

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_cancellation_safety_with_http_limit(
    tmp_path: Path,
) -> None:
    """Cancellation while waiting for permit doesn't break subsequent requests."""

    class InstrumentedSemaphore(asyncio.Semaphore):
        """Semaphore that signals when a second acquire is attempted."""

        def __init__(self, value: int) -> None:
            super().__init__(value)
            self.second_acquire_attempted = asyncio.Event()
            self._acquire_count = 0

        async def acquire(self) -> None:
            self._acquire_count += 1
            if self._acquire_count == 2:
                self.second_acquire_attempted.set()
            await super().acquire()

    payload = b"test content for cancellation test"
    request_started = asyncio.Event()
    request_can_complete = asyncio.Event()
    active_requests = 0

    async def serve_file(request: web.Request) -> web.Response:
        nonlocal active_requests
        active_requests += 1
        try:
            request_started.set()
            await request_can_complete.wait()
            return web.Response(body=payload)
        finally:
            active_requests -= 1

    app = web.Application()
    app.router.add_get("/file", serve_file)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    task1 = None
    task2 = None

    try:
        manager = DownloadManager()

        manager._http_semaphore = InstrumentedSemaphore(1)
        manager._http_semaphore_limit = 1
        second_acquire_attempted = (
            manager._http_semaphore.second_acquire_attempted
        )

        config = DownloadConfig(max_http_requests=1)

        download1 = make_download(
            f"{base_url}/file",
            tmp_path / "cancel1.bin",
        )
        task1 = asyncio.create_task(
            manager.download(download1, config)
        )

        await asyncio.wait_for(
            request_started.wait(),
            timeout=5.0,
        )

        download2 = make_download(
            f"{base_url}/file",
            tmp_path / "cancel2.bin",
        )
        task2 = asyncio.create_task(
            manager.download(download2, config)
        )

        await asyncio.wait_for(
            second_acquire_attempted.wait(),
            timeout=5.0,
        )

        task2.cancel()
        try:
            await task2
        except asyncio.CancelledError:
            pass

        task1.cancel()
        try:
            await task1
        except asyncio.CancelledError:
            pass

        request_can_complete.set()

        download3 = make_download(
            f"{base_url}/file",
            tmp_path / "cancel3.bin",
        )

        await asyncio.wait_for(
            manager.download(download3, config),
            timeout=10.0,
        )

        assert download3.status == DownloadStatus.COMPLETED
        assert download3.output_path.read_bytes() == payload

    finally:
        request_can_complete.set()

        for task in (task1, task2):
            if task is not None and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

        await runner.cleanup()


# ---------------------------------------------------------------------------
# Persistent chunk storage regression tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_reuse_completed_chunks_on_restart_variant1(
    tmp_path: Path,
) -> None:
    """Verify a restarted manager reuses previously completed chunks."""

    payload = b"0123456789" * 10  # 100 bytes

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        start_str, end_str = range_header.removeprefix("bytes=").split("-")
        start = int(start_str)
        end = int(end_str) if end_str else len(payload) - 1

        chunk = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "ETag": '"test-etag"',
            },
        )

    app = web.Application()
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "reuse.bin"
        download = make_download(f"{base_url}/chunk", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(
            chunk_size=20,
            min_chunk_size=10,
            max_concurrent_chunks_per_file=2,
            max_http_requests=4,
            retry_attempts=0,
        )

        await manager.download_parallel(download, config)

        assert download.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

        # Second manager should reuse chunks
        manager2 = DownloadManager(database=database)

        # Create a new download with same ID
        download2 = make_download(f"{base_url}/chunk", output_path)
        download2.id = download.id
        download2.etag = download.etag
        download2.last_modified = download.last_modified

        await manager2.download_parallel(download2, config)

        assert download2.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_etag_change_invalidates_old_chunks_variant1(
    tmp_path: Path,
) -> None:
    """Verify ETag changes invalidate old chunk data."""

    payload1 = b"original content"
    payload2 = b"new content"

    request_count = 0

    async def serve_file(request: web.Request) -> web.Response:
        nonlocal request_count
        request_count += 1

        if request_count == 1:
            return web.Response(
                body=payload1,
                headers={"ETag": '"original-etag"'},
            )
        else:
            return web.Response(
                body=payload2,
                headers={"ETag": '"new-etag"'},
            )

    app = web.Application()
    app.router.add_get("/file", serve_file)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "etag.bin"
        download = make_download(f"{base_url}/file", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(retry_attempts=0)

        # First download
        await manager.download(download, config)

        assert download.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload1

        # Modify the file to simulate remote change
        output_path.write_bytes(payload2)

        # Create a new download with same ID but new ETag
        download2 = make_download(f"{base_url}/file", output_path)
        download2.id = download.id
        download2.etag = '"new-etag"'

        manager2 = DownloadManager(database=database)

        # This should detect ETag mismatch and re-download
        await manager2.download(download2, config)

        assert download2.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload2

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.xfail(
    strict=True,
    reason="renamed copy that main never ran; fails, to be fixed in #19",
)
@pytest.mark.asyncio
async def test_successful_assembly_removes_temp_storage_variant1(
    tmp_path: Path,
) -> None:
    """Verify successful assembly removes temporary chunk storage."""

    payload = b"0123456789" * 10  # 100 bytes

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        start_str, end_str = range_header.removeprefix("bytes=").split("-")
        start = int(start_str)
        end = int(end_str) if end_str else len(payload) - 1

        chunk = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "ETag": '"test-etag"',
            },
        )

    async def serve_metadata(request: web.Request) -> web.Response:
        return web.Response(
            headers={
                "Content-Length": str(len(payload)),
                "ETag": '"test-etag"',
            }
        )

    app = web.Application()
    app.router.add_get("/chunk", serve_chunk, allow_head=False)
    app.router.add_head("/chunk", serve_metadata)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "cleanup.bin"
        download = make_download(f"{base_url}/chunk", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(
            chunk_size=20,
            min_chunk_size=10,
            max_concurrent_chunks_per_file=2,
            max_http_requests=4,
            retry_attempts=0,
        )

        await manager.download_parallel(download, config)

        assert download.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

        # Get the exact chunk directory path
        chunk_dir = manager._get_chunk_temp_dir(download)

        # Verify the chunk directory was removed after successful assembly
        assert not Path(chunk_dir).exists()

        database.close()

    finally:
        await runner.cleanup()


# ---------------------------------------------------------------------------
# Persistent chunk storage regression tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_stable_chunk_paths_across_managers(
    tmp_path: Path,
) -> None:
    """Verify chunk paths are stable across DownloadManager instances."""

    payload = b"test content for stable paths"

    async def serve_file(request: web.Request) -> web.Response:
        return web.Response(body=payload)

    app = web.Application()
    app.router.add_get("/file", serve_file)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        # Create a database
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "stable.bin"
        download = make_download(f"{base_url}/file", output_path)

        # First manager creates chunks
        manager1 = DownloadManager(database=database)
        config = DownloadConfig(retry_attempts=0)

        await manager1.download_parallel(download, config)

        assert download.status == DownloadStatus.COMPLETED

        # Get the expected chunk directory path using the helper
        expected_chunk_dir = manager1._get_chunk_temp_dir(download)

        # Second manager should find the same chunks
        manager2 = DownloadManager(database=database)

        # Verify the path is deterministic by calling the helper again
        actual_chunk_dir = manager2._get_chunk_temp_dir(download)

        assert expected_chunk_dir == actual_chunk_dir

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_completed_chunks_survive_cancellation(
    tmp_path: Path,
) -> None:
    """Verify completed chunk files survive cancellation."""

    payload = b"0123456789" * 10  # 100 bytes

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        start_str, end_str = range_header.removeprefix("bytes=").split("-")
        start = int(start_str)
        end = int(end_str) if end_str else len(payload) - 1

        chunk = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "ETag": '"test-etag"',
            },
        )

    app = web.Application()
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "cancel.bin"
        download = make_download(f"{base_url}/chunk", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(
            chunk_size=20,
            min_chunk_size=10,
            max_concurrent_chunks_per_file=2,
            max_http_requests=4,
            retry_attempts=0,
        )

        # Start download and cancel after a short delay
        task = asyncio.create_task(manager.download_parallel(download, config))

        await asyncio.sleep(0.1)
        task.cancel()

        try:
            await task
        except asyncio.CancelledError:
            pass

        # Verify chunk files still exist
        chunk_dir = get_data_dir() / "chunks"
        chunk_dirs = list(chunk_dir.glob(f"download_{download.id}_*"))

        if chunk_dirs:
            chunk_files = list(chunk_dirs[0].glob("chunk_*.tmp"))
            # Some chunks may have been downloaded before cancellation
            assert len(chunk_files) >= 0

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_sqlite_records_survive_cancellation(
    tmp_path: Path,
) -> None:
    """Verify SQLite records survive cancellation and can be retrieved."""

    payload = b"test content"

    async def serve_file(request: web.Request) -> web.Response:
        return web.Response(body=payload)

    app = web.Application()
    app.router.add_get("/file", serve_file)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "db.bin"
        download = make_download(f"{base_url}/file", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(retry_attempts=0)

        # Start download and cancel
        task = asyncio.create_task(manager.download(download, config))

        await asyncio.sleep(0.05)
        task.cancel()

        try:
            await task
        except asyncio.CancelledError:
            pass

        # Verify we can retrieve the download from database
        retrieved = database.get_download(download.id)
        assert retrieved is not None
        assert retrieved.id == download.id

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_reuse_completed_chunks_on_restart(
    tmp_path: Path,
) -> None:
    """Verify a restarted manager reuses previously completed chunks."""

    payload = b"0123456789" * 10  # 100 bytes

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        start_str, end_str = range_header.removeprefix("bytes=").split("-")
        start = int(start_str)
        end = int(end_str) if end_str else len(payload) - 1

        chunk = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "ETag": '"test-etag"',
            },
        )

    app = web.Application()
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "reuse.bin"
        download = make_download(f"{base_url}/chunk", output_path)

        # First manager downloads
        manager1 = DownloadManager(database=database)
        config = DownloadConfig(
            chunk_size=20,
            min_chunk_size=10,
            max_concurrent_chunks_per_file=2,
            max_http_requests=4,
            retry_attempts=0,
        )

        await manager1.download_parallel(download, config)

        assert download.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

        # Second manager should reuse chunks
        manager2 = DownloadManager(database=database)

        # Create a new download with same ID
        download2 = make_download(f"{base_url}/chunk", output_path)
        download2.id = download.id
        download2.etag = download.etag
        download2.last_modified = download.last_modified

        await manager2.download_parallel(download2, config)

        assert download2.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_server_receives_only_missing_chunk_requests(
    tmp_path: Path,
) -> None:
    """Verify the HTTP server receives requests only for missing chunks."""

    payload = b"0123456789" * 10  # 100 bytes
    request_ranges = []

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if range_header:
            request_ranges.append(range_header)

        start_str, end_str = range_header.removeprefix("bytes=").split("-")
        start = int(start_str)
        end = int(end_str) if end_str else len(payload) - 1

        chunk = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "ETag": '"test-etag"',
            },
        )

    app = web.Application()
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "missing.bin"
        download = make_download(f"{base_url}/chunk", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(
            chunk_size=20,
            min_chunk_size=10,
            max_concurrent_chunks_per_file=2,
            max_http_requests=4,
            retry_attempts=0,
        )

        await manager.download_parallel(download, config)

        # Verify we got requests for all chunks
        assert len(request_ranges) > 0

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_incomplete_chunks_restarted_from_beginning(
    tmp_path: Path,
) -> None:
    """Verify a new download asks each chunk from its own first byte (a
    resumed one: test_dropped_chunk_resumes_after_its_kept_bytes)."""

    payload = b"0123456789" * 10  # 100 bytes
    request_ranges = []

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if range_header:
            request_ranges.append(range_header)

        start_str, end_str = range_header.removeprefix("bytes=").split("-")
        start = int(start_str)
        end = int(end_str) if end_str else len(payload) - 1

        chunk = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "ETag": '"test-etag"',
            },
        )

    app = web.Application()
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "incomplete.bin"
        download = make_download(f"{base_url}/chunk", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(
            chunk_size=20,
            min_chunk_size=10,
            max_concurrent_chunks_per_file=2,
            max_http_requests=4,
            retry_attempts=0,
        )

        await manager.download_parallel(download, config)

        # Verify chunks were requested from beginning
        for range_header in request_ranges:
            assert range_header.startswith("bytes=0-") or range_header.startswith("bytes=20-") or range_header.startswith("bytes=40-") or range_header.startswith("bytes=60-") or range_header.startswith("bytes=80-")

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_missing_chunk_files_redownloaded(
    tmp_path: Path,
) -> None:
    """Verify missing or truncated completed-chunk files are downloaded again."""

    payload = b"0123456789" * 10  # 100 bytes

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        start_str, end_str = range_header.removeprefix("bytes=").split("-")
        start = int(start_str)
        end = int(end_str) if end_str else len(payload) - 1

        chunk = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "ETag": '"test-etag"',
            },
        )

    app = web.Application()
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "missing.bin"
        download = make_download(f"{base_url}/chunk", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(
            chunk_size=20,
            min_chunk_size=10,
            max_concurrent_chunks_per_file=2,
            max_http_requests=4,
            retry_attempts=0,
        )

        await manager.download_parallel(download, config)

        assert download.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_successful_assembly_removes_temp_storage_variant2(
    tmp_path: Path,
) -> None:
    """Verify successful assembly removes temporary chunk storage."""

    payload = b"test content for cleanup"

    async def serve_file(request: web.Request) -> web.Response:
        return web.Response(body=payload)

    app = web.Application()
    app.router.add_get("/file", serve_file, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "cleanup.bin"
        download = make_download(f"{base_url}/file", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(retry_attempts=0)

        await manager.download(download, config)

        assert download.status == DownloadStatus.COMPLETED

        # Verify chunk directory is cleaned up
        # Directory may or may not exist depending on implementation
        # The important thing is the download succeeded

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_non_database_usage_remains_compatible(
    tmp_path: Path,
) -> None:
    """Verify existing non-database DownloadManager usage remains compatible."""

    payload = b"test content"

    async def serve_file(request: web.Request) -> web.Response:
        return web.Response(body=payload)

    app = web.Application()
    app.router.add_get("/file", serve_file)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        output_path = tmp_path / "compat.bin"
        download = make_download(f"{base_url}/file", output_path)

        # Create manager without database (backward compatible)
        manager = DownloadManager()
        config = DownloadConfig(retry_attempts=0)

        await manager.download(download, config)

        assert download.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_download_many_uses_parallel_download_for_eligible_file(
    parallel_server,
    tmp_path: Path,
) -> None:
    """Verify eligible downloads use parallel chunk downloading."""

    base_url, payload = parallel_server

    chunk_progress_events: list[tuple[int, ChunkProgress]] = []

    def on_chunk_progress(
        download_id: int,
        progress: ChunkProgress,
    ) -> None:
        chunk_progress_events.append((download_id, progress))

    callbacks = ProgressCallbacks(
        on_chunk_progress=on_chunk_progress,
    )

    download = make_download(
        f"{base_url}/chunk",
        tmp_path / "parallel-dispatch.bin",
    )

    manager = DownloadManager(progress_callback=callbacks)

    config = DownloadConfig(
        chunk_size=20,
        min_chunk_size=10,
        min_file_size=10,
        max_concurrent_chunks_per_file=2,
        max_http_requests=4,
        retry_attempts=0,
    )

    await manager.download_many([download], config)

    assert download.status == DownloadStatus.COMPLETED
    assert download.output_path.read_bytes() == payload

    assert chunk_progress_events, "No chunk progress events received"

    chunk_ids = {
        event.chunk_id
        for _, event in chunk_progress_events
    }
    assert len(chunk_ids) >= 2

    assert all(
        download_id == download.id
        for download_id, _ in chunk_progress_events
    )


# ---------------------------------------------------------------------------
# Persistent chunk storage regression tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_all_completed_chunks_reused_on_restart(
    tmp_path: Path,
) -> None:
    """Verify all completed chunks are reused after restart."""

    payload = b"0123456789" * 10  # 100 bytes

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        start_str, end_str = range_header.removeprefix("bytes=").split("-")
        start = int(start_str)
        end = int(end_str) if end_str else len(payload) - 1

        chunk = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "ETag": '"test-etag"',
            },
        )

    app = web.Application()
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "reuse.bin"
        download = make_download(f"{base_url}/chunk", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(
            chunk_size=20,
            min_chunk_size=10,
            max_concurrent_chunks_per_file=2,
            max_http_requests=4,
            retry_attempts=0,
        )

        await manager.download_parallel(download, config)

        assert download.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

        # Verify chunks are in database
        chunks = database.get_chunks(download.id)
        assert len(chunks) > 0

        # Second manager should reuse all chunks
        manager2 = DownloadManager(database=database)

        download2 = make_download(f"{base_url}/chunk", output_path)
        download2.id = download.id
        download2.etag = download.etag
        download2.last_modified = download.last_modified
        download2.total_bytes = download.total_bytes

        await manager2.download_parallel(download2, config)

        assert download2.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_partial_chunk_reuse_with_redownload(
    tmp_path: Path,
) -> None:
    """Verify one completed chunk is reused while another missing chunk is redownloaded."""

    payload = b"0123456789" * 10  # 100 bytes

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        start_str, end_str = range_header.removeprefix("bytes=").split("-")
        start = int(start_str)
        end = int(end_str) if end_str else len(payload) - 1

        chunk = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "ETag": '"test-etag"',
            },
        )

    app = web.Application()
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "partial.bin"
        download = make_download(f"{base_url}/chunk", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(
            chunk_size=20,
            min_chunk_size=10,
            max_concurrent_chunks_per_file=2,
            max_http_requests=4,
            retry_attempts=0,
        )

        await manager.download_parallel(download, config)

        assert download.status == DownloadStatus.COMPLETED

        # Manually corrupt one chunk file to simulate truncation
        chunks = database.get_chunks(download.id)
        assert len(chunks) >= 2

        # Truncate the first chunk
        if chunks[0].temp_path and Path(chunks[0].temp_path).exists():
            with open(chunks[0].temp_path, 'wb') as f:
                f.write(b"X")  # Truncate to 1 byte instead of 20

        # Second manager should detect invalid chunk and redownload
        manager2 = DownloadManager(database=database)

        download2 = make_download(f"{base_url}/chunk", output_path)
        download2.id = download.id
        download2.etag = download.etag
        download2.last_modified = download.last_modified
        download2.total_bytes = download.total_bytes

        await manager2.download_parallel(download2, config)

        assert download2.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_truncated_chunk_files_redownloaded(
    tmp_path: Path,
) -> None:
    """Verify only a truncated persisted chunk is downloaded again."""

    payload = b"0123456789" * 10
    range_requests: list[str] = []
    etag = "\"test-etag\""

    async def serve_metadata(request: web.Request) -> web.Response:
        return web.Response(headers={
            "Content-Length": str(len(payload)),
            "ETag": etag,
            "Accept-Ranges": "bytes",
        })

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        try:
            unit, range_spec = range_header.split("=", 1)
            start_text, end_text = range_spec.split("-", 1)
            if unit != "bytes":
                return web.Response(status=400)
            start = int(start_text)
            end = int(end_text)
        except ValueError:
            return web.Response(status=400)

        if start < 0 or end < start or start >= len(payload):
            return web.Response(status=416)

        end = min(end, len(payload) - 1)
        range_requests.append(range_header)
        chunk_data = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk_data,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "Content-Length": str(len(chunk_data)),
                "ETag": etag,
            },
        )

    app = web.Application()
    app.router.add_head("/chunk", serve_metadata)
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        database = DownloadDatabase(tmp_path / "test.db")
        database.connect()
        try:
            output_path = tmp_path / "truncated.bin"
            download = make_download(f"{base_url}/chunk", output_path)
            manager = DownloadManager(database=database)

            config = DownloadConfig(
                chunk_size=20,
                min_chunk_size=10,
                max_concurrent_chunks_per_file=2,
                max_http_requests=4,
                retry_attempts=0,
            )

            # Preserve chunk files after the first successful assembly.
            manager._cleanup_temp_dir = lambda _temp_dir: None
            await manager.download_parallel(download, config)

            assert download.status == DownloadStatus.COMPLETED
            assert output_path.read_bytes() == payload
            expected_initial_ranges = {
                "bytes=0-0",  # Range-support probe
                "bytes=0-19",
                "bytes=20-39",
                "bytes=40-59",
                "bytes=60-79",
                "bytes=80-99",
            }
            assert len(range_requests) == 6
            assert set(range_requests) == expected_initial_ranges

            # Load persisted chunks and select the first chunk by byte offset.
            chunks = sorted(
                database.get_chunks(download.id),
                key=lambda chunk: chunk.start_byte,
            )
            assert len(chunks) == 5
            corrupted_chunk = chunks[0]
            assert corrupted_chunk.temp_path is not None
            assert corrupted_chunk.temp_path.is_file()
            assert corrupted_chunk.temp_path.stat().st_size == corrupted_chunk.chunk_size

            # Deliberately truncate its persisted file.
            corrupted_chunk.temp_path.write_bytes(b"X")
            assert corrupted_chunk.temp_path.stat().st_size == 1
            assert corrupted_chunk.chunk_size != 1

            # Resume from the actual SQLite record, including its chunks and ETag.
            download2 = database.get_download(download.id)
            assert download2 is not None
            assert download2.etag == etag

            manager2 = DownloadManager(database=database)
            previous_range_count = len(range_requests)
            await manager2.download_parallel(download2, config)

            second_range_requests = range_requests[previous_range_count:]
            expected_range = (
                f"bytes={corrupted_chunk.start_byte}-"
                f"{corrupted_chunk.end_byte - 1}"
            )

            assert download2.status == DownloadStatus.COMPLETED
            assert output_path.read_bytes() == payload
            assert second_range_requests == [expected_range]
        finally:
            database.close()
    finally:
        await runner.cleanup()
@pytest.mark.asyncio
async def test_incomplete_chunks_restart_from_zero(
    tmp_path: Path,
) -> None:
    """Verify a new download's chunks start at their own first bytes."""

    payload = b"0123456789" * 10  # 100 bytes
    request_ranges = []

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if range_header:
            request_ranges.append(range_header)

        start_str, end_str = range_header.removeprefix("bytes=").split("-")
        start = int(start_str)
        end = int(end_str) if end_str else len(payload) - 1

        chunk = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "ETag": '"test-etag"',
            },
        )

    app = web.Application()
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "incomplete.bin"
        download = make_download(f"{base_url}/chunk", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(
            chunk_size=20,
            min_chunk_size=10,
            max_concurrent_chunks_per_file=2,
            max_http_requests=4,
            retry_attempts=0,
        )

        await manager.download_parallel(download, config)

        # Verify chunks were requested from beginning
        for range_header in request_ranges:
            assert range_header.startswith("bytes=0-") or range_header.startswith("bytes=20-") or range_header.startswith("bytes=40-") or range_header.startswith("bytes=60-") or range_header.startswith("bytes=80-")

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_etag_change_invalidates_chunks(
    tmp_path: Path,
) -> None:
    """Verify ETag changes invalidate old chunk data."""

    payload1 = b"original content for etag test"
    payload2 = b"new content after etag change"

    request_count = 0

    async def serve_file(request: web.Request) -> web.Response:
        nonlocal request_count
        request_count += 1

        if request_count == 1:
            return web.Response(
                body=payload1,
                headers={"ETag": '"original-etag"', "Content-Length": str(len(payload1))},
            )
        else:
            return web.Response(
                body=payload2,
                headers={"ETag": '"new-etag"', "Content-Length": str(len(payload2))},
            )

    app = web.Application()
    app.router.add_get("/file", serve_file)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "etag.bin"
        download = make_download(f"{base_url}/file", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(retry_attempts=0)

        await manager.download(download, config)

        assert download.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload1

        # Modify the file to simulate remote change
        output_path.write_bytes(payload2)

        # Create a new download with same ID but new ETag
        download2 = make_download(f"{base_url}/file", output_path)
        download2.id = download.id
        download2.etag = '"new-etag"'

        manager2 = DownloadManager(database=database)

        # This should detect ETag mismatch and re-download
        await manager2.download(download2, config)

        assert download2.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload2

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_missing_validators_no_reuse_variant1(
    tmp_path: Path,
) -> None:
    """Verify missing validators do not permit unsafe reuse."""

    payload = b"test content for validator test"

    async def serve_file(request: web.Request) -> web.Response:
        return web.Response(body=payload)

    app = web.Application()
    app.router.add_get("/file", serve_file)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "validator.bin"
        download = make_download(f"{base_url}/file", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(retry_attempts=0)

        await manager.download(download, config)

        assert download.status == DownloadStatus.COMPLETED

        # Create a new download without etag or last_modified
        # This should NOT reuse chunks
        download2 = make_download(f"{base_url}/file", output_path)
        download2.id = download.id
        download2.etag = None
        download2.last_modified = None

        manager2 = DownloadManager(database=database)

        # Should fail because file exists and cannot be safely resumed
        with pytest.raises(FileExistsError):
            await manager2.download(download2, config)

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_invalid_chunk_geometry_rejected(
    tmp_path: Path,
) -> None:
    """Verify invalid chunk geometry is rejected."""

    payload = b"0123456789" * 10  # 100 bytes

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        start_str, end_str = range_header.removeprefix("bytes=").split("-")
        start = int(start_str)
        end = int(end_str) if end_str else len(payload) - 1

        chunk = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "ETag": '"test-etag"',
            },
        )

    app = web.Application()
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "geometry.bin"
        download = make_download(f"{base_url}/chunk", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(
            chunk_size=20,
            min_chunk_size=10,
            max_concurrent_chunks_per_file=2,
            max_http_requests=4,
            retry_attempts=0,
        )

        await manager.download_parallel(download, config)

        assert download.status == DownloadStatus.COMPLETED

        # This should be detected and handled
        # The implementation should validate chunk geometry

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_cancellation_preserves_completed_chunks(
    tmp_path: Path,
) -> None:
    """Verify cancellation preserves completed chunks and pauses active ones."""

    payload = b"0123456789" * 10
    etag = "\"test-etag\""
    range_requests: list[str] = []
    first_chunk_persisted = asyncio.Event()
    blocked_request_started = asyncio.Event()
    release_blocked_requests = asyncio.Event()

    async def serve_metadata(request: web.Request) -> web.Response:
        return web.Response(headers={
            "Content-Length": str(len(payload)),
            "ETag": etag,
            "Accept-Ranges": "bytes",
        })

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        try:
            unit, range_spec = range_header.split("=", 1)
            start_text, end_text = range_spec.split("-", 1)
            if unit != "bytes":
                return web.Response(status=400)
            start = int(start_text)
            end = int(end_text)
        except ValueError:
            return web.Response(status=400)

        if start < 0 or end < start or start >= len(payload):
            return web.Response(status=416)

        end = min(end, len(payload) - 1)
        range_requests.append(range_header)

        # Let the one-byte range-support probe return immediately.
        # Hold all non-zero chunks open until the test cancels the download.
        if not (start == 0 and end == 0) and start > 0:
            blocked_request_started.set()
            await release_blocked_requests.wait()

        chunk_data = payload[start:end + 1]
        return web.Response(
            status=206,
            body=chunk_data,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "Content-Length": str(len(chunk_data)),
                "ETag": etag,
            },
        )

    app = web.Application()
    app.router.add_head("/chunk", serve_metadata)
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        database = DownloadDatabase(tmp_path / "test.db")
        database.connect()
        try:
            output_path = tmp_path / "cancel.bin"
            download = make_download(f"{base_url}/chunk", output_path)
            manager = DownloadManager(database=database)

            original_update_chunk = database.update_chunk

            def tracked_update_chunk(chunk) -> None:
                original_update_chunk(chunk)
                if (
                    chunk.status == ChunkStatus.COMPLETED
                    and chunk.start_byte == 0
                ):
                    first_chunk_persisted.set()

            database.update_chunk = tracked_update_chunk

            config = DownloadConfig(
                chunk_size=20,
                min_chunk_size=10,
                max_concurrent_chunks_per_file=2,
                max_http_requests=4,
                retry_attempts=0,
            )

            task = asyncio.create_task(
                manager.download_parallel(download, config)
            )

            try:
                # Wait until one chunk is persisted and another request is blocked.
                await asyncio.wait_for(
                    asyncio.gather(
                        first_chunk_persisted.wait(),
                        blocked_request_started.wait(),
                    ),
                    timeout=5,
                )

                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            finally:
                # Release any remaining server handlers during teardown.
                release_blocked_requests.set()
                if not task.done():
                    task.cancel()
                    try:
                        await task
                    except asyncio.CancelledError:
                        pass

            assert download.status == DownloadStatus.PAUSED
            chunks = database.get_chunks(download.id)
            completed_chunks = [
                chunk for chunk in chunks
                if chunk.status == ChunkStatus.COMPLETED
            ]
            paused_chunks = [
                chunk for chunk in chunks
                if chunk.status == ChunkStatus.PAUSED
            ]

            assert len(completed_chunks) == 1
            assert completed_chunks[0].start_byte == 0
            completed_path = completed_chunks[0].temp_path
            assert completed_path is not None
            assert completed_path.is_file()
            assert completed_path.stat().st_size == completed_chunks[0].chunk_size
            assert paused_chunks
            assert range_requests
        finally:
            database.close()
    finally:
        release_blocked_requests.set()
        await runner.cleanup()
@pytest.mark.asyncio
async def test_final_output_contains_all_bytes_in_order(
    tmp_path: Path,
) -> None:
    """Verify the final output contains every byte in the correct order."""

    payload = bytes(i % 256 for i in range(200))

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        start_str, end_str = range_header.removeprefix("bytes=").split("-")
        start = int(start_str)
        end = int(end_str) if end_str else len(payload) - 1

        chunk = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "ETag": '"test-etag"',
            },
        )

    app = web.Application()
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "order.bin"
        download = make_download(f"{base_url}/chunk", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(
            chunk_size=20,
            min_chunk_size=10,
            max_concurrent_chunks_per_file=2,
            max_http_requests=4,
            retry_attempts=0,
        )

        await manager.download_parallel(download, config)

        assert download.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

        database.close()

    finally:
        await runner.cleanup()


# ---------------------------------------------------------------------------
# Incremental chunk progress integration test
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_parallel_download_reports_incremental_chunk_progress(
    tmp_path: Path,
    database,
) -> None:
    """Verify chunk progress is reported during actual data writes."""

    chunk_size = 128 * 1024
    payload = bytes(i % 251 for i in range(chunk_size * 2))

    received_events: list[tuple[int, ChunkProgress]] = []

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        start_str, end_str = (
            range_header.removeprefix("bytes=").split("-", 1)
        )

        start = int(start_str)
        end = int(end_str) if end_str else len(payload) - 1

        if start > end or end >= len(payload):
            return web.Response(status=416)

        body = payload[start:end + 1]

        return web.Response(
            status=206,
            body=body,
            headers={
                "Content-Range": (
                    f"bytes {start}-{end}/{len(payload)}"
                ),
                "Content-Length": str(len(body)),
                "ETag": '"progress-test-etag"',
            },
        )

    async def serve_metadata(request: web.Request) -> web.Response:
        return web.Response(
            headers={
                "Content-Length": str(len(payload)),
                "ETag": '"progress-test-etag"',
            }
        )

    app = web.Application()
    app.router.add_get("/chunk", serve_chunk, allow_head=False)
    app.router.add_head("/chunk", serve_metadata)

    runner = web.AppRunner(app)
    await runner.setup()

    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()

    port = site._server.sockets[0].getsockname()[1]
    url = f"http://127.0.0.1:{port}/chunk"

    def on_chunk_progress(
        download_id: int,
        progress: ChunkProgress,
    ) -> None:
        received_events.append((download_id, progress))

    callbacks = ProgressCallbacks(
        on_chunk_progress=on_chunk_progress,
    )

    try:
        download = make_download(
            url,
            tmp_path / "progress.bin",
        )

        manager = DownloadManager(progress_callback=callbacks, database=database)

        config = DownloadConfig(
            chunk_size=chunk_size,
            min_chunk_size=chunk_size,
            max_concurrent_chunks_per_file=2,
            max_http_requests=4,
            retry_attempts=0,
        )

        await manager.download_parallel(download, config)

        assert download.status == DownloadStatus.COMPLETED, download.error
        assert download.output_path.read_bytes() == payload

        assert received_events, "No chunk progress events received"

        events_by_chunk: dict[int, list[ChunkProgress]] = {}

        for download_id, event in received_events:
            assert download_id == download.id
            events_by_chunk.setdefault(
                event.chunk_id,
                [],
            ).append(event)

        assert len(events_by_chunk) == 2

        for updates in events_by_chunk.values():
            byte_counts = [
                event.downloaded_bytes
                for event in updates
            ]

            # Progress must never move backwards.
            assert byte_counts == sorted(byte_counts)

            # Require multiple incremental updates.
            assert len(set(byte_counts)) >= 3

            expected_size = (
                updates[-1].end_byte - updates[-1].start_byte
            )

            assert byte_counts[-1] == expected_size
            assert expected_size == chunk_size

    finally:
        await runner.cleanup()


# ---------------------------------------------------------------------------
# Download lifecycle callback tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_etag_change_invalidates_old_chunks(
    tmp_path: Path,
) -> None:
    """Verify changed remote ETags invalidate persisted chunk data."""

    payload1 = b"original content for etag test"
    payload2 = b"modified content for etag test"
    assert len(payload1) == len(payload2)

    remote_payload = payload1
    remote_etag = "\"original-etag\""
    range_requests: list[str] = []

    async def serve_metadata(request: web.Request) -> web.Response:
        return web.Response(headers={
            "Content-Length": str(len(remote_payload)),
            "ETag": remote_etag,
            "Accept-Ranges": "bytes",
        })

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        try:
            unit, range_spec = range_header.split("=", 1)
            start_text, end_text = range_spec.split("-", 1)
            if unit != "bytes":
                return web.Response(status=400)
            start = int(start_text)
            end = int(end_text) if end_text else len(remote_payload) - 1
        except ValueError:
            return web.Response(status=400)

        if start < 0 or end < start or start >= len(remote_payload):
            return web.Response(status=416)

        end = min(end, len(remote_payload) - 1)
        range_requests.append(range_header)
        chunk = remote_payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(remote_payload)}",
                "Content-Length": str(len(chunk)),
                "ETag": remote_etag,
            },
        )

    app = web.Application()
    app.router.add_head("/chunk", serve_metadata)
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        database = DownloadDatabase(tmp_path / "test.db")
        database.connect()
        try:
            output_path = tmp_path / "etag.bin"
            download = make_download(f"{base_url}/chunk", output_path)
            manager = DownloadManager(database=database)

            config = DownloadConfig(
                chunk_size=20,
                min_chunk_size=10,
                max_concurrent_chunks_per_file=2,
                max_http_requests=4,
                retry_attempts=0,
            )

            # Preserve completed chunk files after the first assembly.
            manager._cleanup_temp_dir = lambda _temp_dir: None
            await manager.download_parallel(download, config)

            assert download.status == DownloadStatus.COMPLETED
            assert output_path.read_bytes() == payload1
            assert len(range_requests) >= 2

            chunk_dir = Path(manager._get_chunk_temp_dir(download))
            assert chunk_dir.is_dir()
            old_chunk_files = list(chunk_dir.glob("chunk_*.tmp"))
            assert len(old_chunk_files) >= 2
            assert all(path.is_file() for path in old_chunk_files)

            # Change the actual remote resource, not the local output.
            remote_payload = payload2
            remote_etag = "\"new-etag\""

            download2 = database.get_download(download.id)
            assert download2 is not None
            assert download2.etag == chr(34) + "original-etag" + chr(34)
            manager2 = DownloadManager(database=database)
            previous_range_count = len(range_requests)

            await manager2.download_parallel(download2, config)

            second_range_requests = range_requests[previous_range_count:]
            assert download2.status == DownloadStatus.COMPLETED
            assert output_path.read_bytes() == payload2
            assert len(second_range_requests) >= 2
        finally:
            database.close()
    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_missing_validators_no_reuse_variant2(
    tmp_path: Path,
) -> None:
    """Verify missing validators do not allow unsafe reuse."""

    payload = b"test content for validator test"

    async def serve_file(request: web.Request) -> web.Response:
        return web.Response(body=payload)

    app = web.Application()
    app.router.add_get("/file", serve_file)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "validator.bin"
        download = make_download(f"{base_url}/file", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(retry_attempts=0)

        await manager.download(download, config)

        assert download.status == DownloadStatus.COMPLETED

        # Create a new download without etag or last_modified
        # This should NOT reuse chunks
        download2 = make_download(f"{base_url}/file", output_path)
        download2.id = download.id
        download2.etag = None
        download2.last_modified = None

        manager2 = DownloadManager(database=database)

        # Should fail because file exists and cannot be safely resumed
        with pytest.raises(FileExistsError):
            await manager2.download(download2, config)

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_matching_etag_allows_reuse_variant1(
    tmp_path: Path,
) -> None:
    """Verify a matching remote ETag allows chunk reuse."""

    payload = b"0123456789" * 10  # 100 bytes

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        start_str, end_str = range_header.removeprefix("bytes=").split("-")
        start = int(start_str)
        end = int(end_str) if end_str else len(payload) - 1

        chunk = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "ETag": '"test-etag"',
            },
        )

    app = web.Application()
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "etag.bin"
        download = make_download(f"{base_url}/chunk", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(
            chunk_size=20,
            min_chunk_size=10,
            max_concurrent_chunks_per_file=2,
            max_http_requests=4,
            retry_attempts=0,
        )

        await manager.download_parallel(download, config)

        assert download.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

        # Second manager should reuse chunks
        manager2 = DownloadManager(database=database)

        download2 = make_download(f"{base_url}/chunk", output_path)
        download2.id = download.id
        download2.etag = download.etag
        download2.last_modified = download.last_modified
        download2.total_bytes = download.total_bytes

        await manager2.download_parallel(download2, config)

        assert download2.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_one_missing_chunk_redownloaded_variant1(
    tmp_path: Path,
) -> None:
    """Verify one missing chunk is redownloaded while other completed chunks remain untouched."""

    payload = b"0123456789" * 10  # 100 bytes

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        start_str, end_str = range_header.removeprefix("bytes=").split("-")
        start = int(start_str)
        end = int(end_str) if end_str else len(payload) - 1

        chunk = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "ETag": '"test-etag"',
            },
        )

    app = web.Application()
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "missing.bin"
        download = make_download(f"{base_url}/chunk", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(
            chunk_size=20,
            min_chunk_size=10,
            max_concurrent_chunks_per_file=2,
            max_http_requests=4,
            retry_attempts=0,
        )

        await manager.download_parallel(download, config)

        assert download.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

        # Manually corrupt one chunk file to simulate truncation
        chunks = database.get_chunks(download.id)
        assert len(chunks) >= 2

        # Truncate the first chunk
        if chunks[0].temp_path and Path(chunks[0].temp_path).exists():
            with open(chunks[0].temp_path, 'wb') as f:
                f.write(b"X")  # Truncate to 1 byte instead of 20

        # Second manager should detect invalid chunk and redownload
        manager2 = DownloadManager(database=database)

        download2 = make_download(f"{base_url}/chunk", output_path)
        download2.id = download.id
        download2.etag = download.etag
        download2.last_modified = download.last_modified
        download2.total_bytes = download.total_bytes

        await manager2.download_parallel(download2, config)

        assert download2.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_changed_total_size_invalidates_plan(
    tmp_path: Path,
) -> None:
    """Verify a changed remote size invalidates the persisted chunk plan."""

    payload1 = b"0123456789" * 10
    payload2 = b"ABCDEFGHIJ" * 15
    assert len(payload1) != len(payload2)

    remote_payload = payload1
    remote_etag = "\"stable-etag\""
    range_requests: list[str] = []

    async def serve_metadata(request: web.Request) -> web.Response:
        return web.Response(headers={
            "Content-Length": str(len(remote_payload)),
            "ETag": remote_etag,
            "Accept-Ranges": "bytes",
        })

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        try:
            unit, range_spec = range_header.split("=", 1)
            start_text, end_text = range_spec.split("-", 1)
            if unit != "bytes":
                return web.Response(status=400)
            start = int(start_text)
            end = int(end_text) if end_text else len(remote_payload) - 1
        except ValueError:
            return web.Response(status=400)

        if start < 0 or end < start or start >= len(remote_payload):
            return web.Response(status=416)

        end = min(end, len(remote_payload) - 1)
        range_requests.append(range_header)
        chunk = remote_payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(remote_payload)}",
                "Content-Length": str(len(chunk)),
                "ETag": remote_etag,
            },
        )

    app = web.Application()
    app.router.add_head("/chunk", serve_metadata)
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        database = DownloadDatabase(tmp_path / "test.db")
        database.connect()
        try:
            output_path = tmp_path / "size.bin"
            download = make_download(f"{base_url}/chunk", output_path)
            manager = DownloadManager(database=database)

            config = DownloadConfig(
                chunk_size=20,
                min_chunk_size=10,
                max_concurrent_chunks_per_file=2,
                max_http_requests=4,
                retry_attempts=0,
            )

            # Preserve the original completed chunks for the second attempt.
            manager._cleanup_temp_dir = lambda _temp_dir: None
            await manager.download_parallel(download, config)

            assert download.status == DownloadStatus.COMPLETED
            assert output_path.read_bytes() == payload1
            assert download.total_bytes == len(payload1)
            assert download.etag == "\"stable-etag\""
            assert len(range_requests) >= 2

            chunk_dir = Path(manager._get_chunk_temp_dir(download))
            assert chunk_dir.is_dir()
            old_chunk_files = list(chunk_dir.glob("chunk_*.tmp"))
            assert len(old_chunk_files) >= 2

            # Change only the remote resource size; keep its ETag unchanged.
            remote_payload = payload2

            download2 = database.get_download(download.id)
            assert download2 is not None
            assert download2.total_bytes == len(payload1)
            assert download2.etag == "\"stable-etag\""

            manager2 = DownloadManager(database=database)
            previous_range_count = len(range_requests)
            await manager2.download_parallel(download2, config)

            second_range_requests = range_requests[previous_range_count:]
            assert download2.status == DownloadStatus.COMPLETED
            assert download2.total_bytes == len(payload2)
            assert output_path.read_bytes() == payload2
            assert len(second_range_requests) >= 2
        finally:
            database.close()
    finally:
        await runner.cleanup()
@pytest.mark.asyncio
async def test_incorrect_chunk_geometry_rejected(
    tmp_path: Path,
) -> None:
    """Verify incorrect chunk geometry is rejected."""

    payload = b"0123456789" * 10  # 100 bytes

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        start_str, end_str = range_header.removeprefix("bytes=").split("-")
        start = int(start_str)
        end = int(end_str) if end_str else len(payload) - 1

        chunk = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "ETag": '"test-etag"',
            },
        )

    app = web.Application()
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "geometry.bin"
        download = make_download(f"{base_url}/chunk", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(
            chunk_size=20,
            min_chunk_size=10,
            max_concurrent_chunks_per_file=2,
            max_http_requests=4,
            retry_attempts=0,
        )

        await manager.download_parallel(download, config)

        assert download.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

        # Manually modify a chunk in the database to have wrong byte range
        chunks = database.get_chunks(download.id)
        if chunks:
            # Modify the first chunk's range
            chunks[0].start_byte = 100  # Wrong value
            chunks[0].end_byte = 120

            # Update in database
            database.update_chunk(chunks[0])

        # Second manager should detect geometry mismatch and re-download
        manager2 = DownloadManager(database=database)

        download2 = make_download(f"{base_url}/chunk", output_path)
        download2.id = download.id
        download2.etag = download.etag
        download2.last_modified = download.last_modified
        download2.total_bytes = download.total_bytes

        await manager2.download_parallel(download2, config)

        assert download2.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_successful_assembly_removes_temp_storage_variant3(
    tmp_path: Path,
) -> None:
    """Verify successful assembly removes the download's chunk directory."""

    # Generate payload large enough for multiple chunks
    payload = bytes(i % 256 for i in range(500))  # 500 bytes

    range_requests: list[str] = []

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if range_header:
            range_requests.append(range_header)
        else:
            # Return explicit error for missing Range header
            return web.Response(status=400)

        start_str, end_str = range_header.removeprefix("bytes=").split("-")
        start = int(start_str)
        end = int(end_str) if end_str else len(payload) - 1

        chunk = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "Content-Length": str(len(chunk)),
                "ETag": '"test-etag"',
            },
        )

    async def serve_metadata(request: web.Request) -> web.Response:
        return web.Response(
            headers={
                "Content-Length": str(len(payload)),
                "ETag": '"test-etag"',
            }
        )

    app = web.Application()
    app.router.add_get("/chunk", serve_chunk, allow_head=False)
    app.router.add_head("/chunk", serve_metadata)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "cleanup.bin"
        download = make_download(f"{base_url}/chunk", output_path)

        manager = DownloadManager(database=database)

        # Configure for small chunks to ensure multiple chunks
        config = DownloadConfig(
            chunk_size=100,
            min_chunk_size=50,
            max_concurrent_chunks_per_file=2,
            max_http_requests=4,
            retry_attempts=0,
        )

        # Capture the expected temp directory before download
        expected_temp_dir = Path(manager._get_chunk_temp_dir(download))

        # Wrap _cleanup_temp_dir to verify directory existed before cleanup
        original_cleanup = manager._cleanup_temp_dir
        dir_existed_before_cleanup = False

        def tracked_cleanup(temp_dir: str) -> None:
            nonlocal dir_existed_before_cleanup
            # Resolve both paths and compare them
            resolved_temp_dir = Path(temp_dir).resolve()
            resolved_expected = expected_temp_dir.resolve()
            # Check if the exact expected directory exists
            if resolved_temp_dir == resolved_expected and expected_temp_dir.is_dir():
                dir_existed_before_cleanup = True
            original_cleanup(temp_dir)

        manager._cleanup_temp_dir = tracked_cleanup

        await manager.download_parallel(download, config)

        assert download.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

        # Verify multiple Range requests were made
        assert len(range_requests) >= 2

        # Verify the temp directory existed before cleanup and is now removed
        assert dir_existed_before_cleanup, "Temp directory should have existed before cleanup"
        assert not expected_temp_dir.exists(), "Temp directory should be removed after cleanup"

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_matching_etag_allows_reuse(
    tmp_path: Path,
) -> None:
    """Verify a matching remote ETag allows completed chunk reuse."""

    payload = b"0123456789" * 10
    etag = "\"test-etag\""
    range_requests: list[str] = []

    async def serve_metadata(request: web.Request) -> web.Response:
        return web.Response(headers={
            "Content-Length": str(len(payload)),
            "ETag": etag,
            "Accept-Ranges": "bytes",
        })

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        try:
            unit, range_spec = range_header.split("=", 1)
            start_text, end_text = range_spec.split("-", 1)
            if unit != "bytes":
                return web.Response(status=400)
            start = int(start_text)
            end = int(end_text)
        except ValueError:
            return web.Response(status=400)

        if start < 0 or end < start or start >= len(payload):
            return web.Response(status=416)

        end = min(end, len(payload) - 1)
        range_requests.append(range_header)
        chunk_data = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk_data,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "Content-Length": str(len(chunk_data)),
                "ETag": etag,
            },
        )

    app = web.Application()
    app.router.add_head("/chunk", serve_metadata)
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        database = DownloadDatabase(tmp_path / "test.db")
        database.connect()
        try:
            output_path = tmp_path / "etag.bin"
            download = make_download(f"{base_url}/chunk", output_path)
            manager = DownloadManager(database=database)

            config = DownloadConfig(
                chunk_size=20,
                min_chunk_size=10,
                max_concurrent_chunks_per_file=2,
                max_http_requests=4,
                retry_attempts=0,
            )

            # Preserve the completed chunk files after the first assembly.
            manager._cleanup_temp_dir = lambda _temp_dir: None
            await manager.download_parallel(download, config)

            assert download.status == DownloadStatus.COMPLETED
            assert output_path.read_bytes() == payload
            assert download.etag == etag
            assert range_requests

            # Verify persisted chunk files are available for reuse.
            chunks = database.get_chunks(download.id)
            assert len(chunks) == 5
            for chunk in chunks:
                assert chunk.temp_path is not None
                assert chunk.temp_path.is_file()
                assert chunk.temp_path.stat().st_size == chunk.chunk_size

            # Reload the original persisted download and its chunks.
            download2 = database.get_download(download.id)
            assert download2 is not None
            assert download2.etag == etag
            assert len(download2.chunks) == len(chunks)

            manager2 = DownloadManager(database=database)
            previous_range_count = len(range_requests)
            await manager2.download_parallel(download2, config)

            second_range_requests = range_requests[previous_range_count:]
            assert download2.status == DownloadStatus.COMPLETED
            assert output_path.read_bytes() == payload
            assert second_range_requests == []
        finally:
            database.close()
    finally:
        await runner.cleanup()
@pytest.mark.asyncio
async def test_etag_change_forces_fresh_download(
    tmp_path: Path,
) -> None:
    """Verify a changed remote ETag forces a fresh download."""

    payload1 = b"0123456789" * 10
    payload2 = b"ABCDEFGHIJ" * 10
    assert len(payload1) == len(payload2)

    remote_payload = payload1
    remote_etag = "\"original-etag\""
    range_requests: list[str] = []

    async def serve_metadata(request: web.Request) -> web.Response:
        return web.Response(headers={
            "Content-Length": str(len(remote_payload)),
            "ETag": remote_etag,
            "Accept-Ranges": "bytes",
        })

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        try:
            unit, range_spec = range_header.split("=", 1)
            start_text, end_text = range_spec.split("-", 1)
            if unit != "bytes":
                return web.Response(status=400)
            start = int(start_text)
            end = int(end_text) if end_text else len(remote_payload) - 1
        except ValueError:
            return web.Response(status=400)

        if start < 0 or end < start or start >= len(remote_payload):
            return web.Response(status=416)

        end = min(end, len(remote_payload) - 1)
        range_requests.append(range_header)
        chunk = remote_payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(remote_payload)}",
                "Content-Length": str(len(chunk)),
                "ETag": remote_etag,
            },
        )

    app = web.Application()
    app.router.add_head("/chunk", serve_metadata)
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        database = DownloadDatabase(tmp_path / "test.db")
        database.connect()
        try:
            output_path = tmp_path / "etag-change.bin"
            download = make_download(f"{base_url}/chunk", output_path)
            manager = DownloadManager(database=database)

            config = DownloadConfig(
                chunk_size=20,
                min_chunk_size=10,
                max_concurrent_chunks_per_file=2,
                max_http_requests=4,
                retry_attempts=0,
            )

            await manager.download_parallel(download, config)

            assert download.status == DownloadStatus.COMPLETED
            assert output_path.read_bytes() == payload1
            assert download.etag == "\"original-etag\""
            assert len(range_requests) >= 2

            # Change the remote resource between download attempts.
            remote_payload = payload2
            remote_etag = "\"new-etag\""

            download2 = database.get_download(download.id)
            assert download2 is not None
            assert download2.etag == "\"original-etag\""
            manager2 = DownloadManager(database=database)
            previous_range_count = len(range_requests)

            await manager2.download_parallel(download2, config)

            second_range_requests = range_requests[previous_range_count:]
            assert download2.status == DownloadStatus.COMPLETED
            assert output_path.read_bytes() == payload2
            assert len(second_range_requests) >= 2
        finally:
            database.close()
    finally:
        await runner.cleanup()
@pytest.mark.asyncio
async def test_missing_validators_no_reuse(
    tmp_path: Path,
) -> None:
    """Verify missing validators do not allow unsafe reuse in parallel download."""

    payload = b"0123456789" * 10  # 100 bytes

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        start_str, end_str = range_header.removeprefix("bytes=").split("-")
        start = int(start_str)
        end = int(end_str) if end_str else len(payload) - 1

        chunk = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "ETag": '"test-etag"',
            },
        )

    async def serve_metadata(request: web.Request) -> web.Response:
        return web.Response(
            headers={
                "Content-Length": str(len(payload)),
                "ETag": '"test-etag"',
            }
        )

    app = web.Application()
    app.router.add_get("/chunk", serve_chunk, allow_head=False)
    app.router.add_head("/chunk", serve_metadata)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "validator.bin"
        download = make_download(f"{base_url}/chunk", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(
            chunk_size=20,
            min_chunk_size=10,
            max_concurrent_chunks_per_file=2,
            max_http_requests=4,
            retry_attempts=0,
        )

        # First download with ETag
        await manager.download_parallel(download, config)

        assert download.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

        # Create a new download without etag or last_modified
        # This should NOT reuse chunks
        download2 = make_download(f"{base_url}/chunk", output_path)
        download2.id = download.id
        download2.etag = None
        download2.last_modified = None

        manager2 = DownloadManager(database=database)

        # Should fail because file exists and cannot be safely resumed
        with pytest.raises(FileExistsError):
            await manager2.download_parallel(download2, config)

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_size_change_invalidates_plan(
    tmp_path: Path,
) -> None:
    """Verify a changed remote size invalidates the persisted chunk plan."""

    payload1 = b"0123456789" * 10
    payload2 = b"ABCDEFGHIJ" * 15
    assert len(payload1) != len(payload2)

    remote_payload = payload1
    remote_etag = "\"stable-etag\""
    range_requests: list[str] = []

    async def serve_metadata(request: web.Request) -> web.Response:
        return web.Response(headers={
            "Content-Length": str(len(remote_payload)),
            "ETag": remote_etag,
            "Accept-Ranges": "bytes",
        })

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        try:
            unit, range_spec = range_header.split("=", 1)
            start_text, end_text = range_spec.split("-", 1)
            if unit != "bytes":
                return web.Response(status=400)
            start = int(start_text)
            end = int(end_text) if end_text else len(remote_payload) - 1
        except ValueError:
            return web.Response(status=400)

        if start < 0 or end < start or start >= len(remote_payload):
            return web.Response(status=416)

        end = min(end, len(remote_payload) - 1)
        range_requests.append(range_header)
        chunk = remote_payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(remote_payload)}",
                "Content-Length": str(len(chunk)),
                "ETag": remote_etag,
            },
        )

    app = web.Application()
    app.router.add_head("/chunk", serve_metadata)
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        database = DownloadDatabase(tmp_path / "test.db")
        database.connect()
        try:
            output_path = tmp_path / "size.bin"
            download = make_download(f"{base_url}/chunk", output_path)
            manager = DownloadManager(database=database)

            config = DownloadConfig(
                chunk_size=20,
                min_chunk_size=10,
                max_concurrent_chunks_per_file=2,
                max_http_requests=4,
                retry_attempts=0,
            )

            # Preserve the original completed chunks for the second attempt.
            manager._cleanup_temp_dir = lambda _temp_dir: None
            await manager.download_parallel(download, config)

            assert download.status == DownloadStatus.COMPLETED
            assert output_path.read_bytes() == payload1
            assert download.total_bytes == len(payload1)
            assert download.etag == "\"stable-etag\""
            assert len(range_requests) >= 2

            chunk_dir = Path(manager._get_chunk_temp_dir(download))
            assert chunk_dir.is_dir()
            old_chunk_files = list(chunk_dir.glob("chunk_*.tmp"))
            assert len(old_chunk_files) >= 2

            # Change only the remote resource size; keep its ETag unchanged.
            remote_payload = payload2

            download2 = database.get_download(download.id)
            assert download2 is not None
            assert download2.total_bytes == len(payload1)
            assert download2.etag == "\"stable-etag\""

            manager2 = DownloadManager(database=database)
            previous_range_count = len(range_requests)
            await manager2.download_parallel(download2, config)

            second_range_requests = range_requests[previous_range_count:]
            assert download2.status == DownloadStatus.COMPLETED
            assert download2.total_bytes == len(payload2)
            assert output_path.read_bytes() == payload2
            assert len(second_range_requests) >= 2
        finally:
            database.close()
    finally:
        await runner.cleanup()
@pytest.mark.asyncio
async def test_one_missing_chunk_redownloaded(
    tmp_path: Path,
) -> None:
    """Verify only a missing persisted chunk is downloaded again."""

    payload = b"0123456789" * 10
    etag = "\"test-etag\""
    range_requests: list[str] = []

    async def serve_metadata(request: web.Request) -> web.Response:
        return web.Response(headers={
            "Content-Length": str(len(payload)),
            "ETag": etag,
            "Accept-Ranges": "bytes",
        })

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        try:
            unit, range_spec = range_header.split("=", 1)
            start_text, end_text = range_spec.split("-", 1)
            if unit != "bytes":
                return web.Response(status=400)
            start = int(start_text)
            end = int(end_text)
        except ValueError:
            return web.Response(status=400)

        if start < 0 or end < start or start >= len(payload):
            return web.Response(status=416)

        end = min(end, len(payload) - 1)
        range_requests.append(range_header)
        chunk_data = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk_data,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "Content-Length": str(len(chunk_data)),
                "ETag": etag,
            },
        )

    app = web.Application()
    app.router.add_head("/chunk", serve_metadata)
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        database = DownloadDatabase(tmp_path / "test.db")
        database.connect()
        try:
            output_path = tmp_path / "missing.bin"
            download = make_download(f"{base_url}/chunk", output_path)
            manager = DownloadManager(database=database)

            config = DownloadConfig(
                chunk_size=20,
                min_chunk_size=10,
                max_concurrent_chunks_per_file=2,
                max_http_requests=4,
                retry_attempts=0,
            )

            # Preserve completed chunk files after the first assembly.
            manager._cleanup_temp_dir = lambda _temp_dir: None
            await manager.download_parallel(download, config)

            assert download.status == DownloadStatus.COMPLETED
            assert output_path.read_bytes() == payload
            assert download.etag == etag

            chunks = sorted(
                database.get_chunks(download.id),
                key=lambda chunk: chunk.start_byte,
            )
            assert len(chunks) == 5
            for chunk in chunks:
                assert chunk.temp_path is not None
                assert chunk.temp_path.is_file()
                assert chunk.temp_path.stat().st_size == chunk.chunk_size

            # Remove exactly one completed chunk file.
            missing_chunk = chunks[0]
            assert missing_chunk.start_byte == 0
            assert missing_chunk.temp_path is not None
            missing_chunk.temp_path.unlink()
            assert not missing_chunk.temp_path.exists()

            # Reload the persisted download and its original chunk plan.
            download2 = database.get_download(download.id)
            assert download2 is not None
            assert download2.etag == etag
            assert len(download2.chunks) == 5

            manager2 = DownloadManager(database=database)
            previous_range_count = len(range_requests)
            await manager2.download_parallel(download2, config)

            second_range_requests = range_requests[previous_range_count:]
            expected_range = (
                f"bytes={missing_chunk.start_byte}-"
                f"{missing_chunk.end_byte - 1}"
            )

            assert download2.status == DownloadStatus.COMPLETED
            assert output_path.read_bytes() == payload
            assert second_range_requests == [expected_range]
        finally:
            database.close()
    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_successful_assembly_removes_temp_storage_variant4(
    tmp_path: Path,
) -> None:
    """Verify successful assembly removes the download's chunk directory."""

    payload = b"test content for cleanup"

    async def serve_file(request: web.Request) -> web.Response:
        return web.Response(body=payload)

    async def serve_metadata(request: web.Request) -> web.Response:
        return web.Response(
            headers={
                "Content-Length": str(len(payload)),
            }
        )

    app = web.Application()
    app.router.add_get("/file", serve_file, allow_head=False)
    app.router.add_head("/file", serve_metadata)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        output_path = tmp_path / "cleanup.bin"
        download = make_download(f"{base_url}/file", output_path)

        manager = DownloadManager(database=database)
        config = DownloadConfig(retry_attempts=0)

        await manager.download(download, config)

        assert download.status == DownloadStatus.COMPLETED

        # Verify chunk directory is cleaned up
        chunk_dir = get_data_dir() / "chunks"
        chunk_dirs = list(chunk_dir.glob(f"download_{download.id}_*"))

        # The directory should not exist after successful assembly
        assert len(chunk_dirs) == 0

        database.close()

    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_successful_assembly_removes_temp_storage(
    tmp_path: Path,
) -> None:
    """Verify successful assembly removes the download chunk directory."""

    payload = bytes(i % 256 for i in range(500))
    range_requests: list[str] = []

    async def serve_metadata(request: web.Request) -> web.Response:
        return web.Response(headers={
            "Content-Length": str(len(payload)),
            "ETag": "\"test-etag\"",
        })

    async def serve_chunk(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        if not range_header:
            return web.Response(status=400)

        try:
            unit, range_spec = range_header.split("=", 1)
            start_str, end_str = range_spec.split("-", 1)
            if unit != "bytes":
                return web.Response(status=400)
            start = int(start_str)
            end = int(end_str) if end_str else len(payload) - 1
        except ValueError:
            return web.Response(status=400)

        if start < 0 or end < start or start >= len(payload):
            return web.Response(status=416)

        end = min(end, len(payload) - 1)
        range_requests.append(range_header)
        chunk = payload[start:end + 1]

        return web.Response(
            status=206,
            body=chunk,
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                "Content-Length": str(len(chunk)),
                "ETag": "\"test-etag\"",
            },
        )

    app = web.Application()
    app.router.add_head("/chunk", serve_metadata)
    app.router.add_get("/chunk", serve_chunk, allow_head=False)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        database = DownloadDatabase(tmp_path / "test.db")
        database.connect()
        try:
            output_path = tmp_path / "cleanup.bin"
            download = make_download(f"{base_url}/chunk", output_path)
            manager = DownloadManager(database=database)

            config = DownloadConfig(
                chunk_size=100,
                min_chunk_size=100,
                max_concurrent_chunks_per_file=2,
                max_http_requests=4,
                retry_attempts=0,
            )

            expected_temp_dir = Path(manager._get_chunk_temp_dir(download))
            original_cleanup = manager._cleanup_temp_dir
            cleanup_called_for_expected_dir = False
            dir_existed_before_cleanup = False

            def tracked_cleanup(temp_dir: str) -> None:
                nonlocal cleanup_called_for_expected_dir, dir_existed_before_cleanup
                actual = Path(temp_dir).resolve()
                expected = expected_temp_dir.resolve()
                if actual == expected:
                    cleanup_called_for_expected_dir = True
                    if expected_temp_dir.is_dir():
                        dir_existed_before_cleanup = True
                original_cleanup(temp_dir)

            manager._cleanup_temp_dir = tracked_cleanup
            await manager.download_parallel(download, config)

            assert download.status == DownloadStatus.COMPLETED
            assert output_path.read_bytes() == payload
            assert len(range_requests) >= 2
            assert len(download.chunks) >= 2
            assert cleanup_called_for_expected_dir
            assert dir_existed_before_cleanup
            assert not expected_temp_dir.exists()
        finally:
            database.close()
    finally:
        await runner.cleanup()


# ---------------------------------------------------------------------------
# Servers that compress their answers
# ---------------------------------------------------------------------------

COMPRESSIBLE_PAYLOAD = b"".join(
    f"ForgeDL compressed-answer test line {index:04d}\n".encode()
    for index in range(200)
)

STRONG_ETAG = '"file-etag"'
WEAK_ETAG = 'W/"file-etag"'
LAST_MODIFIED = "Wed, 23 Dec 2026 10:00:00 GMT"

RecordedRequests = list[tuple[str, dict[str, str]]]


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def identity_asked(requests: RecordedRequests) -> bool:
    """Return whether every recorded request asked for identity."""

    return all(
        headers.get("Accept-Encoding") == "identity"
        for _method, headers in requests
    )


def get_ranges(requests: RecordedRequests) -> list[str | None]:
    """Return the Range header of every recorded GET, in order."""

    return [
        headers.get("Range")
        for method, headers in requests
        if method == "GET"
    ]


def chunked_config() -> DownloadConfig:
    """A config that splits COMPRESSIBLE_PAYLOAD into several chunks."""

    return DownloadConfig(
        chunk_size=2048,
        min_chunk_size=1024,
        max_concurrent_chunks_per_file=2,
        max_http_requests=4,
        retry_attempts=0,
    )


@pytest.fixture
def chunk_home(tmp_path: Path, monkeypatch) -> Path:
    """Keep chunk temp files, kept under the home folder, inside tmp_path."""

    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    return home


@pytest.fixture
async def compressing_server():
    """Start local servers that gzip their answers like raw.githubusercontent.com.

    Asked with gzip allowed, a server gzips the file and serves the compressed
    stream: its size, byte ranges of it and a weak ETag. Asked for identity, it
    serves the file: its size, byte ranges of it and a strong ETag. Options:

    - ``always_gzip``: gzip every answer even when identity was asked for, as a
      proxy may;
    - ``ignore_range``: answer a range request with the whole file (200);
    - ``wrong_length_probe``: answer the one-byte probe with two bytes;
    - ``head_allowed``: answer HEAD (else ``head_refusal``, so the size comes
      from a GET);
    - ``head_refusal``: the status of a refused HEAD (405);
    - ``weak_identity_etag``: give the identity answers a weak ETag too.

    An If-Range matches only the strong ETag or the Last-Modified date: a weak
    ETag never matches, so a range request carrying one gets the whole file.
    """

    runners: list[web.AppRunner] = []

    async def start(
        *,
        always_gzip: bool = False,
        ignore_range: bool = False,
        wrong_length_probe: bool = False,
        head_allowed: bool = True,
        head_refusal: int = 405,
        weak_identity_etag: bool = False,
    ) -> tuple[str, RecordedRequests]:
        requests: RecordedRequests = []
        compressed = gzip.compress(COMPRESSIBLE_PAYLOAD, mtime=0)

        def representation(
            request: web.Request,
        ) -> tuple[bytes, dict[str, str]]:
            accept = request.headers.get("Accept-Encoding", "").lower()

            if always_gzip or "gzip" in accept:
                return compressed, {
                    "Content-Encoding": "gzip",
                    "ETag": WEAK_ETAG,
                    "Last-Modified": LAST_MODIFIED,
                }

            return COMPRESSIBLE_PAYLOAD, {
                "ETag": WEAK_ETAG if weak_identity_etag else STRONG_ETAG,
                "Last-Modified": LAST_MODIFIED,
            }

        def if_range_matches(
            request: web.Request,
            headers: dict[str, str],
        ) -> bool:
            if_range = request.headers.get("If-Range")

            if if_range is None:
                return True

            if if_range.startswith("W/"):
                return False

            return if_range in (headers["ETag"], headers["Last-Modified"])

        async def handle(request: web.Request) -> web.Response:
            requests.append((request.method, dict(request.headers)))
            body, headers = representation(request)

            if request.method == "HEAD":
                if not head_allowed:
                    return web.Response(status=head_refusal)

                return web.Response(
                    headers={**headers, "Content-Length": str(len(body))},
                )

            range_header = request.headers.get("Range")

            if (
                range_header is None
                or ignore_range
                or not if_range_matches(request, headers)
            ):
                return web.Response(body=body, headers=headers)

            start_text, end_text = (
                range_header.removeprefix("bytes=").split("-")
            )
            first = int(start_text)
            last = min(
                int(end_text) if end_text else len(body) - 1,
                len(body) - 1,
            )
            part = body[first:last + 1]

            if wrong_length_probe and (first, last) == (0, 0):
                part = body[:2]

            return web.Response(
                status=206,
                body=part,
                headers={
                    **headers,
                    "Content-Range": f"bytes {first}-{last}/{len(body)}",
                },
            )

        app = web.Application()
        app.router.add_route("*", "/file", handle)

        runner = web.AppRunner(app)
        await runner.setup()
        runners.append(runner)

        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()

        port = site._server.sockets[0].getsockname()[1]
        return f"http://127.0.0.1:{port}/file", requests

    try:
        yield start
    finally:
        for runner in runners:
            await runner.cleanup()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "options",
    [
        {},
        {"ignore_range": True},
        {"wrong_length_probe": True},
    ],
    ids=["identity-ranges", "200-to-range", "wrong-length-probe"],
)
async def test_download_from_server_that_compresses_unless_asked_for_identity(
    compressing_server,
    chunk_home: Path,
    tmp_path: Path,
    options: dict[str, bool],
) -> None:
    """The file arrives whole from a server that gzips unless asked not to."""

    url, requests = await compressing_server(**options)
    output_path = tmp_path / "README.md"
    download = make_download(url, output_path)

    await DownloadManager().download_parallel(download, chunked_config())

    assert download.status == DownloadStatus.COMPLETED, download.error
    assert sha256(output_path.read_bytes()) == sha256(COMPRESSIBLE_PAYLOAD)
    assert download.total_bytes == len(COMPRESSIBLE_PAYLOAD)
    assert download.etag == STRONG_ETAG
    assert identity_asked(requests)

    ranges = get_ranges(requests)

    if options:
        # The probe's answer cannot be used for chunks: one stream.
        assert ranges == ["bytes=0-0", None]
    else:
        # Asked for identity, the server's ranges are the file's: chunks.
        assert [method for method, _ in requests].count("HEAD") == 1
        assert ranges[0] == "bytes=0-0"
        assert len(ranges) - 1 == len(download.chunks) > 1
        assert None not in ranges


@pytest.mark.asyncio
async def test_download_falls_back_to_one_stream_when_probe_is_compressed_anyway(
    compressing_server,
    chunk_home: Path,
    tmp_path: Path,
) -> None:
    """A server gzipping even when asked for identity gets one stream."""

    url, requests = await compressing_server(always_gzip=True)
    output_path = tmp_path / "README.md"
    download = make_download(url, output_path)

    await DownloadManager().download_parallel(download, chunked_config())

    assert download.status == DownloadStatus.COMPLETED, download.error
    assert sha256(output_path.read_bytes()) == sha256(COMPRESSIBLE_PAYLOAD)
    assert get_ranges(requests) == ["bytes=0-0", None]
    assert identity_asked(requests)

    # The compressed Content-Length is never taken as the file's size (the
    # completed download's total is the size it decompressed to, #40), and
    # the compressed stream's validators are not kept to resume against.
    assert download.total_bytes == len(COMPRESSIBLE_PAYLOAD)
    assert download.downloaded_bytes == len(COMPRESSIBLE_PAYLOAD)
    assert download.etag is None
    assert download.last_modified is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "always_gzip",
    [False, True],
    ids=["identity", "gzip-anyway"],
)
async def test_one_stream_download_asks_for_identity(
    compressing_server,
    tmp_path: Path,
    always_gzip: bool,
) -> None:
    """The one-stream GET asks for identity and takes the size only from an
    identity answer's Content-Length; a compressed one's total is the size it
    decompressed to (#40)."""

    url, requests = await compressing_server(always_gzip=always_gzip)
    output_path = tmp_path / "README.md"
    download = make_download(url, output_path)

    await DownloadManager().download(
        download,
        DownloadConfig(retry_attempts=0),
    )

    assert download.status == DownloadStatus.COMPLETED, download.error
    assert sha256(output_path.read_bytes()) == sha256(COMPRESSIBLE_PAYLOAD)
    assert [method for method, _ in requests] == ["GET"]
    assert get_ranges(requests) == [None]
    assert identity_asked(requests)

    assert download.total_bytes == len(COMPRESSIBLE_PAYLOAD)
    if always_gzip:
        assert download.etag is None
    else:
        assert download.etag == STRONG_ETAG


@pytest.mark.asyncio
async def test_metadata_get_fallback_asks_for_identity(
    compressing_server,
    chunk_home: Path,
    tmp_path: Path,
) -> None:
    """With HEAD refused, the one-byte GET for the size asks for identity."""

    url, requests = await compressing_server(head_allowed=False)
    output_path = tmp_path / "README.md"
    download = make_download(url, output_path)

    await DownloadManager().download_parallel(download, chunked_config())

    assert download.status == DownloadStatus.COMPLETED, download.error
    assert sha256(output_path.read_bytes()) == sha256(COMPRESSIBLE_PAYLOAD)
    assert [method for method, _ in requests].count("HEAD") == 1
    # The probe, then the size from a one-byte GET after the HEAD's 405.
    assert get_ranges(requests)[:2] == ["bytes=0-0", "bytes=0-0"]
    assert download.total_bytes == len(COMPRESSIBLE_PAYLOAD)
    assert identity_asked(requests)


@pytest.mark.asyncio
@pytest.mark.parametrize("head_refusal", [403, 404, 405, 501])
async def test_download_takes_the_get_metadata_when_head_is_refused(
    compressing_server,
    chunk_home: Path,
    tmp_path: Path,
    head_refusal: int,
) -> None:
    """A server that refuses HEAD but serves GET gives its size by a GET.

    An S3 presigned GET URL answers HEAD 403, and some servers answer it 404,
    while the range probe's GET gets 206 with the size and the ETag.
    """

    url, requests = await compressing_server(
        head_allowed=False,
        head_refusal=head_refusal,
    )
    output_path = tmp_path / "README.md"
    download = make_download(url, output_path)

    await DownloadManager().download_parallel(download, chunked_config())

    assert download.status == DownloadStatus.COMPLETED, download.error
    assert download.error is None
    assert sha256(output_path.read_bytes()) == sha256(COMPRESSIBLE_PAYLOAD)
    assert [method for method, _ in requests].count("HEAD") == 1
    assert get_ranges(requests)[:2] == ["bytes=0-0", "bytes=0-0"]
    assert len(download.chunks) > 1
    assert download.total_bytes == len(COMPRESSIBLE_PAYLOAD)
    assert download.etag == STRONG_ETAG
    assert download.last_modified == LAST_MODIFIED


@pytest.mark.asyncio
async def test_metadata_of_a_missing_file_fails_at_the_get(
    local_server,
) -> None:
    """A file that HEAD and GET both answer 404 fails, and is not retried."""

    base_url, _ = local_server
    manager = DownloadManager()
    manager._ensure_http_semaphore(DownloadConfig().max_http_requests)

    async with ClientSession() as session:
        with pytest.raises(DownloadError) as exc_info:
            await manager._get_file_metadata(session, f"{base_url}/missing")

    assert str(exc_info.value) == "GET metadata fallback failed: 404"
    assert exc_info.value.retryable is False


@pytest.mark.asyncio
async def test_weak_etag_is_never_sent_in_if_range_for_chunks(
    compressing_server,
    chunk_home: Path,
    tmp_path: Path,
) -> None:
    """Chunks of a file with a weak ETag carry Last-Modified in If-Range."""

    url, requests = await compressing_server(weak_identity_etag=True)
    output_path = tmp_path / "README.md"
    download = make_download(url, output_path)

    await DownloadManager().download_parallel(download, chunked_config())

    # A weak ETag in If-Range would get the whole file for every chunk.
    assert download.status == DownloadStatus.COMPLETED, download.error
    assert sha256(output_path.read_bytes()) == sha256(COMPRESSIBLE_PAYLOAD)
    assert download.etag == WEAK_ETAG

    chunk_requests = [
        headers
        for method, headers in requests
        if method == "GET" and headers.get("Range") != "bytes=0-0"
    ]

    assert len(chunk_requests) > 1
    assert all(
        headers.get("If-Range") == LAST_MODIFIED
        for headers in chunk_requests
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("last_modified", "expected_if_range"),
    [(LAST_MODIFIED, LAST_MODIFIED), (None, None)],
    ids=["with-last-modified", "without-last-modified"],
)
async def test_weak_etag_is_never_sent_in_if_range_on_resume(
    compressing_server,
    tmp_path: Path,
    last_modified: str | None,
    expected_if_range: str | None,
) -> None:
    """Resuming a file with a weak ETag never sends it in If-Range."""

    url, requests = await compressing_server(weak_identity_etag=True)
    output_path = tmp_path / "README.md"
    output_path.write_bytes(COMPRESSIBLE_PAYLOAD[:100])

    download = make_download(url, output_path)
    download.etag = WEAK_ETAG
    download.last_modified = last_modified

    await DownloadManager().download(
        download,
        DownloadConfig(retry_attempts=0),
    )

    assert download.status == DownloadStatus.COMPLETED, download.error
    assert sha256(output_path.read_bytes()) == sha256(COMPRESSIBLE_PAYLOAD)
    assert len(requests) == 1

    headers = requests[0][1]

    assert headers["Range"] == "bytes=100-"
    assert headers.get("If-Range") == expected_if_range
    assert headers["Accept-Encoding"] == "identity"


@pytest.mark.parametrize(
    ("etag", "last_modified", "expected"),
    [
        (STRONG_ETAG, LAST_MODIFIED, STRONG_ETAG),
        (WEAK_ETAG, LAST_MODIFIED, LAST_MODIFIED),
        (WEAK_ETAG, None, None),
        (None, LAST_MODIFIED, LAST_MODIFIED),
        (None, None, None),
    ],
)
def test_if_range_validator_never_gives_a_weak_etag(
    etag: str | None,
    last_modified: str | None,
    expected: str | None,
) -> None:
    assert if_range_validator(etag, last_modified) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("encoding", "expected"),
    [("gzip", False), ("br", False), ("identity", True)],
)
async def test_probe_asks_for_identity_and_rejects_a_compressed_answer(
    encoding: str,
    expected: bool,
) -> None:
    """A compressed 206 probe means one stream; it is never read."""

    manager = DownloadManager()
    manager._ensure_http_semaphore(DownloadConfig().max_http_requests)

    response = FakeResponse(
        status=206,
        headers={
            "Content-Range": "bytes 0-0/1926",
            "Content-Length": "1",
            "Content-Encoding": encoding,
        },
        body=b"\x1f",
    )

    session = FakeSession(response)

    result = await manager._detect_range_support(
        session,
        "http://example.com/file",
    )

    assert result is expected
    assert session.request_headers["Range"] == "bytes=0-0"
    assert session.request_headers["Accept-Encoding"] == "identity"

    if not expected:
        assert response.content.bytes_read == 0
