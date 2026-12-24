"""Tests for persistent download resumption with SQLite storage."""

import tempfile
from pathlib import Path

import aiohttp
import pytest
from aiohttp import web

from forgedl.database import DownloadDatabase
from forgedl.downloader import DownloadManager
from forgedl.models import (
    ChunkStatus,
    Download,
    DownloadConfig,
    DownloadStatus,
)

# Small chunks for fast, multi-chunk integration tests
CONFIG = type('Config', (), {
    'chunk_size': 20,
    'min_chunk_size': 10,
    'min_file_size': 1,
    'max_concurrent_files': 4,
    'max_concurrent_chunks_per_file': 4,
    'max_http_requests': 8,
    'timeout': 30.0,
    'retry_attempts': 3,
    'retry_backoff_base': 1.5,
    'retry_backoff_max': 30.0,
    'max_redirects': 5,
    'bandwidth_limit': None,
})()


class ServerState:
    """Mutable server state for the test HTTP server."""

    def __init__(self):
        self.payload = b""
        self.etag = None
        self.last_modified = None
        self.range_requests = []
        self.head_requests = []


async def http_server_variant1(app, state: ServerState):
    """Create an aiohttp server with the given mutable state."""

    async def handle_get(request):
        state.head_requests.append(dict(request.headers))

        # Record Range header if present
        range_header = request.headers.get('Range')
        if range_header:
            state.range_requests.append(range_header)

        # Handle Range request
        if range_header:
            import re

            match = re.fullmatch(r"bytes=(\d+)-(\d+)", range_header)
            if not match:
                return web.Response(status=416, headers={"Content-Range": f"bytes */{len(state.payload)}"})

            start = int(match.group(1))
            requested_end = int(match.group(2))

            if start > requested_end or start >= len(state.payload):
                return web.Response(status=416, headers={"Content-Range": f"bytes */{len(state.payload)}"})

            end = min(requested_end, len(state.payload) - 1)
            data = state.payload[start:end + 1]

            headers = {
                "Content-Range": f"bytes {start}-{end}/{len(state.payload)}",
            }
            if state.etag is not None:
                headers["ETag"] = state.etag
            if state.last_modified is not None:
                headers["Last-Modified"] = state.last_modified

            return web.Response(body=data, status=206, headers=headers)

        # Full file request
        headers = {}
        if state.etag:
            headers['ETag'] = state.etag
        if state.last_modified:
            headers['Last-Modified'] = state.last_modified

        return aiohttp.web.Response(
            body=state.payload,
            status=200,
            headers=headers
        )

    async def handle_head(request):
        state.head_requests.append(dict(request.headers))

        headers = {}
        if state.etag:
            headers['ETag'] = state.etag
        if state.last_modified:
            headers['Last-Modified'] = state.last_modified

        return aiohttp.web.Response(
            status=200,
            headers=headers
        )

    app.router.add_get('/file', handle_get)
    app.router.add_head('/file', handle_head)


@pytest.fixture
def server_state():
    """Create a mutable server state object."""
    return ServerState()


@pytest.fixture
async def http_server_fixture(server_state, aiohttp_server):
    """Create an aiohttp server with mutable state."""
    app = aiohttp.web.Application()

    async def handle_get(request):
        server_state.head_requests.append(dict(request.headers))

        # Record Range header if present
        range_header = request.headers.get('Range')
        if range_header:
            server_state.range_requests.append(range_header)

        # Handle Range request
        if range_header:
            # Parse Range header (e.g., "bytes=0-1023")
            import re
            match = re.match(r'bytes=(\d+)-(\d+)', range_header)
            if match:
                start = int(match.group(1))
                end = int(match.group(2)) + 1  # end is inclusive in HTTP
                data = server_state.payload[start:end]
                headers = {}
                if server_state.etag:
                    headers['ETag'] = server_state.etag
                if server_state.last_modified:
                    headers['Last-Modified'] = server_state.last_modified
                return aiohttp.web.Response(
                    body=data,
                    status=206,
                    headers=headers
                )

        # Full file request
        headers = {}
        if server_state.etag:
            headers['ETag'] = server_state.etag
        if server_state.last_modified:
            headers['Last-Modified'] = server_state.last_modified

        return aiohttp.web.Response(
            body=server_state.payload,
            status=200,
            headers=headers
        )

    async def handle_head(request):
        server_state.head_requests.append(dict(request.headers))

        headers = {}
        if server_state.etag:
            headers['ETag'] = server_state.etag
        if server_state.last_modified:
            headers['Last-Modified'] = server_state.last_modified

        return aiohttp.web.Response(
            status=200,
            headers=headers
        )

    app.router.add_get('/file', handle_get)
    app.router.add_head('/file', handle_head)

    server = await aiohttp_server(app)
    return server, server_state


def seed_download_variant1(manager: DownloadManager, database: DownloadDatabase,
                  download_id: int, payload: bytes,
                  etag: str | None = None,
                  last_modified: str | None = None) -> Download:
    """Seed a download with chunks in the correct directory."""

    # Create download record
    download = Download(
        url="http://localhost/file",
        output_path=Path(f"/tmp/test_download_{download_id}"),
        id=download_id,
        total_bytes=len(payload),
        etag=etag,
        last_modified=last_modified,
    )

    # Plan chunks using the manager's method
    chunks = manager._plan_chunks(download_id, len(payload), CONFIG.chunk_size, CONFIG.min_chunk_size)

    # Get the correct temp directory
    temp_dir = Path(manager._get_chunk_temp_dir(download))

    # Write chunk files and assign temp paths
    for chunk in chunks:
        # Calculate the payload slice for this chunk
        start = chunk.start_byte
        end = chunk.end_byte
        chunk_data = payload[start:end]

        # Create temp path inside the directory
        chunk.temp_path = temp_dir / f"chunk_{chunk.start_byte}_{chunk.end_byte}.tmp"

        # Write the chunk data
        chunk.temp_path.parent.mkdir(parents=True, exist_ok=True)
        chunk.temp_path.write_bytes(chunk_data)

        # Mark as completed
        chunk.status = ChunkStatus.COMPLETED
        chunk.downloaded_bytes = len(chunk_data)

    # Persist to database
    download.chunks = chunks
    database.add_download(download)

    return download












# Configuration for the tests
CONFIG = DownloadConfig(
    chunk_size=20,
    min_chunk_size=10,
    retry_attempts=0,
)


class ServerState:
    """Mutable server state for the test HTTP server."""

    def __init__(self):
        self.payload = b""
        self.etag = None
        self.last_modified = None
        self.range_requests = []


@pytest.fixture
async def http_server():
    """Create a real aiohttp server with mutable state."""
    state = ServerState()

    async def handle_get(request: web.Request) -> web.Response:
        # Record Range header if present
        range_header = request.headers.get("Range")
        if range_header:
            state.range_requests.append(range_header)

        # Handle Range request
        if range_header:
            # Parse Range header (e.g., "bytes=0-1023")
            import re

            match = re.match(r"bytes=(\d+)-(\d+)", range_header)
            if match:
                start = int(match.group(1))
                end = int(match.group(2)) + 1  # end is inclusive in HTTP
                data = state.payload[start:end]
                headers = {}
                if state.etag:
                    headers["ETag"] = state.etag
                if state.last_modified:
                    headers["Last-Modified"] = state.last_modified
                return web.Response(
                    body=data,
                    status=206,
                    headers={
                        "Content-Range": f"bytes {start}-{end-1}/{len(state.payload)}",
                        **headers,
                    },
                )

        # Full file request
        headers = {}
        if state.etag:
            headers["ETag"] = state.etag
        if state.last_modified:
            headers["Last-Modified"] = state.last_modified

        return web.Response(
            body=state.payload,
            status=200,
            headers=headers,
        )

    async def handle_head(request: web.Request) -> web.Response:
        headers = {}
        if state.etag:
            headers["ETag"] = state.etag
        if state.last_modified:
            headers["Last-Modified"] = state.last_modified
        if state.payload:
            headers["Content-Length"] = str(len(state.payload))

        return web.Response(status=200, headers=headers)

    app = web.Application()
    app.router.add_get("/file", handle_get, allow_head=False)
    app.router.add_head("/file", handle_head)

    runner = web.AppRunner(app)
    await runner.setup()

    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()

    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        yield base_url, state
    finally:
        await runner.cleanup()


def seed_download(
    manager: DownloadManager,
    database: DownloadDatabase,
    download_id: int,
    url: str,
    output_path: Path,
    payload: bytes,
    etag: str | None = None,
    last_modified: str | None = None,
) -> Download:
    """Seed a download with real completed chunk files."""
    # Create download record in PAUSED state
    download = Download(
        url=url,
        output_path=output_path,
        id=download_id,
        total_bytes=len(payload),
        etag=etag,
        last_modified=last_modified,
        status=DownloadStatus.PAUSED,
    )

    # Plan chunks using the manager's method
    chunks = manager._plan_chunks(
        download_id,
        len(payload),
        CONFIG.chunk_size,
        CONFIG.min_chunk_size,
    )

    # Get the correct temp directory
    temp_dir = Path(manager._get_chunk_temp_dir(download))

    # Write chunk files and assign temp paths
    for chunk in chunks:
        # Calculate the payload slice for this chunk
        start = chunk.start_byte
        end = chunk.end_byte
        chunk_data = payload[start:end]

        # Create temp path inside the directory
        chunk.temp_path = temp_dir / f"chunk_{chunk.start_byte}_{chunk.end_byte}.tmp"

        # Write the chunk data
        chunk.temp_path.parent.mkdir(parents=True, exist_ok=True)
        chunk.temp_path.write_bytes(chunk_data)

        # Mark as completed
        chunk.status = ChunkStatus.COMPLETED
        chunk.downloaded_bytes = len(chunk_data)

    # Persist to database
    download.chunks = chunks
    database.add_download(download)

    return download


@pytest.mark.asyncio
async def test_persistent_resume_matching_etag(http_server):
    """Test 1: Resume with matching ETag reuses all chunks."""
    base_url, state = http_server

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)

        # Setup database
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        # Create payload
        payload = b"a" * 100

        # Setup server state
        state.payload = payload
        state.etag = '"test-etag"'
        state.last_modified = "Wed, 21 Oct 2015 07:28:00 GMT"
        state.range_requests = []

        # Create manager and seed download
        manager = DownloadManager(database=database)

        output_path = tmp_path / "download.bin"
        download = seed_download(
            manager,
            database,
            1,
            f"{base_url}/file",
            output_path,
            payload,
            etag=state.etag,
            last_modified=state.last_modified,
        )

        # Capture the temp directory before resume
        temp_dir = Path(manager._get_chunk_temp_dir(download))

        # Create a new manager and download for resume
        manager2 = DownloadManager(database=database)

        resume_download = Download(
            url=f"{base_url}/file",
            output_path=output_path,
            id=download.id,
            total_bytes=download.total_bytes,
            etag=download.etag,
            last_modified=download.last_modified,
            status=DownloadStatus.PAUSED,
        )

        # Resume the download
        await manager2.download_parallel(resume_download, CONFIG)

        # Assertions
        assert resume_download.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload
        assert len(state.range_requests) == 0  # No Range requests needed
        assert not temp_dir.exists()  # Directory was cleaned up

        database.close()


@pytest.mark.asyncio
async def test_persistent_resume_missing_chunk(http_server):
    """Test 2: Resume with missing chunk triggers Range request."""
    base_url, state = http_server

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)

        # Setup database
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        # Create payload
        payload = b"b" * 100

        # Setup server state
        state.payload = payload
        state.etag = '"test-etag"'
        state.last_modified = "Wed, 21 Oct 2015 07:28:00 GMT"
        state.range_requests = []

        # Create manager and seed download
        manager = DownloadManager(database=database)

        output_path = tmp_path / "download.bin"
        download = seed_download(
            manager,
            database,
            2,
            f"{base_url}/file",
            output_path,
            payload,
            etag=state.etag,
            last_modified=state.last_modified,
        )

        # Get the temp directory
        temp_dir = Path(manager._get_chunk_temp_dir(download))

        # Delete one chunk file to simulate missing chunk
        chunk_files = list(temp_dir.glob("chunk_*.tmp"))
        assert len(chunk_files) > 0
        deleted_file = chunk_files[0]
        deleted_file.unlink()

        # Create a new manager and download for resume
        manager2 = DownloadManager(database=database)

        resume_download = Download(
            url=f"{base_url}/file",
            output_path=output_path,
            id=download.id,
            total_bytes=download.total_bytes,
            etag=download.etag,
            last_modified=download.last_modified,
            status=DownloadStatus.PAUSED,
        )

        # Resume the download
        await manager2.download_parallel(resume_download, CONFIG)

        # Assertions
        assert resume_download.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

        # Find the missing chunk by comparing temp_path with deleted_file
        deleted_chunk = None
        for chunk in download.chunks:
            if chunk.temp_path and chunk.temp_path == deleted_file:
                deleted_chunk = chunk
                break

        assert deleted_chunk is not None

        # Verify exactly one Range request was made for the missing chunk
        assert len(state.range_requests) == 1

        # Verify the Range request matches the deleted chunk's expected inclusive HTTP range
        range_request = state.range_requests[0]
        expected_range = f"bytes={deleted_chunk.start_byte}-{deleted_chunk.end_byte - 1}"
        assert range_request == expected_range

        database.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "kept"),
    [(ChunkStatus.PAUSED, 7), (ChunkStatus.COMPLETED, 0)],
)
async def test_persistent_resume_keeps_an_unfinished_chunks_bytes(
    http_server,
    status: ChunkStatus,
    kept: int,
):
    """After a pause, an unfinished chunk asks only for the bytes it lacks; a
    completed chunk whose file came up short starts over from its first byte."""
    base_url, state = http_server

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)
        database = DownloadDatabase(tmp_path / "test.db")
        database.connect()

        payload = bytes(range(100))
        state.payload = payload
        state.etag = '"test-etag"'

        manager = DownloadManager(database=database)
        output_path = tmp_path / "download.bin"
        download = seed_download(
            manager,
            database,
            9,
            f"{base_url}/file",
            output_path,
            payload,
            etag=state.etag,
        )

        # The pause left 7 of this chunk's 20 bytes on disk.
        chunk = download.chunks[2]
        chunk.temp_path.write_bytes(
            payload[chunk.start_byte:chunk.start_byte + 7]
        )
        chunk.status = status
        chunk.downloaded_bytes = 7
        database.update_chunk(chunk)

        resume_download = Download(
            url=f"{base_url}/file",
            output_path=output_path,
            id=download.id,
            total_bytes=download.total_bytes,
            etag=download.etag,
            status=DownloadStatus.PAUSED,
        )
        await DownloadManager(database=database).download_parallel(
            resume_download, CONFIG
        )

        assert resume_download.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload
        assert state.range_requests == [
            f"bytes={chunk.start_byte + kept}-{chunk.end_byte - 1}"
        ]

        database.close()


@pytest.mark.asyncio
async def test_persistent_resume_etag_change(http_server):
    """Test 3: Resume with changed ETag invalidates old chunks."""
    base_url, state = http_server

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)

        # Setup database
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        # Create initial payload
        payload1 = b"c" * 100
        payload2 = b"d" * 100  # Same length, different content

        # Setup server state with initial ETag
        state.payload = payload1
        state.etag = '"etag-1"'
        state.last_modified = "Wed, 21 Oct 2015 07:28:00 GMT"
        state.range_requests = []

        # Create manager and seed download
        manager = DownloadManager(database=database)

        output_path = tmp_path / "download.bin"
        download = seed_download(
            manager,
            database,
            3,
            f"{base_url}/file",
            output_path,
            payload1,
            etag=state.etag,
            last_modified=state.last_modified,
        )

        # Change server state
        state.payload = payload2
        state.etag = '"etag-2"'
        state.range_requests = []

        # Create a new manager and download for resume
        manager2 = DownloadManager(database=database)

        resume_download = Download(
            url=f"{base_url}/file",
            output_path=output_path,
            id=download.id,
            total_bytes=download.total_bytes,
            etag=download.etag,  # Old ETag
            last_modified=download.last_modified,
            status=DownloadStatus.PAUSED,
        )

        # Resume the download - should detect ETag change
        await manager2.download_parallel(resume_download, CONFIG)

        # Assertions
        assert resume_download.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload2
        assert resume_download.etag == '"etag-2"'

        # Verify all chunk Range requests cover the complete newly planned chunk ranges
        # Filter out the single-byte probe bytes=0-0
        data_chunk_requests = [r for r in state.range_requests if not r.startswith("bytes=0-0")]
        expected_chunks = manager._plan_chunks(
            download.id,
            len(payload2),
            CONFIG.chunk_size,
            CONFIG.min_chunk_size,
        )
        expected_ranges = [
            f"bytes={chunk.start_byte}-{chunk.end_byte - 1}"
            for chunk in expected_chunks
        ]
        assert sorted(data_chunk_requests) == sorted(expected_ranges)

        database.close()


@pytest.mark.asyncio
async def test_persistent_resume_size_change(http_server):
    """Test 4: Resume with changed total size invalidates old plan."""
    base_url, state = http_server

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)

        # Setup database
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        # Create initial payload
        payload1 = b"e" * 100
        payload2 = b"f" * 200  # Different length

        # Setup server state
        state.payload = payload1
        state.etag = '"etag-3"'
        state.last_modified = "Wed, 21 Oct 2015 07:28:00 GMT"
        state.range_requests = []

        # Create manager and seed download
        manager = DownloadManager(database=database)

        output_path = tmp_path / "download.bin"
        download = seed_download(
            manager,
            database,
            4,
            f"{base_url}/file",
            output_path,
            payload1,
            etag=state.etag,
            last_modified=state.last_modified,
        )

        # Change server state with different size
        state.payload = payload2
        state.range_requests = []

        # Create a new manager and download for resume
        manager2 = DownloadManager(database=database)

        resume_download = Download(
            url=f"{base_url}/file",
            output_path=output_path,
            id=download.id,
            total_bytes=download.total_bytes,
            etag=download.etag,
            last_modified=download.last_modified,
            status=DownloadStatus.PAUSED,
        )

        # Resume the download - should detect size change
        await manager2.download_parallel(resume_download, CONFIG)

        # Assertions
        assert resume_download.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload2
        assert resume_download.total_bytes == len(payload2)

        # Verify all chunk Range requests cover the complete newly planned chunk ranges
        # Filter out the single-byte probe bytes=0-0
        data_chunk_requests = [r for r in state.range_requests if not r.startswith("bytes=0-0")]
        expected_chunks = manager._plan_chunks(
            download.id,
            len(payload2),
            CONFIG.chunk_size,
            CONFIG.min_chunk_size,
        )
        expected_ranges = [
            f"bytes={chunk.start_byte}-{chunk.end_byte - 1}"
            for chunk in expected_chunks
        ]
        assert sorted(data_chunk_requests) == sorted(expected_ranges)

        database.close()


@pytest.mark.asyncio
async def test_persistent_resume_corrupted_geometry(http_server):
    """Test 5: Resume with corrupted chunk geometry invalidates plan."""
    base_url, state = http_server

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)

        # Setup database
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        # Create payload
        payload = b"g" * 100

        # Setup server state
        state.payload = payload
        state.etag = '"etag-4"'
        state.last_modified = "Wed, 21 Oct 2015 07:28:00 GMT"
        state.range_requests = []

        # Create manager and seed download
        manager = DownloadManager(database=database)

        output_path = tmp_path / "download.bin"
        download = seed_download(
            manager,
            database,
            5,
            f"{base_url}/file",
            output_path,
            payload,
            etag=state.etag,
            last_modified=state.last_modified,
        )

        # Corrupt a chunk's geometry in the database
        if download.chunks:
            corrupted_chunk = download.chunks[0]
            corrupted_chunk.end_byte = corrupted_chunk.end_byte + 1  # Extend range by 1
            database.update_chunk(corrupted_chunk)

        # Create a new manager and download for resume
        manager2 = DownloadManager(database=database)

        resume_download = Download(
            url=f"{base_url}/file",
            output_path=output_path,
            id=download.id,
            total_bytes=download.total_bytes,
            etag=download.etag,
            last_modified=download.last_modified,
            status=DownloadStatus.PAUSED,
        )

        # Resume the download - should detect geometry mismatch
        await manager2.download_parallel(resume_download, CONFIG)

        # Assertions
        assert resume_download.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

        # Verify all chunk Range requests cover the complete newly planned chunk ranges
        # Filter out the single-byte probe bytes=0-0
        data_chunk_requests = [r for r in state.range_requests if not r.startswith("bytes=0-0")]
        expected_chunks = manager._plan_chunks(
            download.id,
            len(payload),
            CONFIG.chunk_size,
            CONFIG.min_chunk_size,
        )
        expected_ranges = [
            f"bytes={chunk.start_byte}-{chunk.end_byte - 1}"
            for chunk in expected_chunks
        ]
        assert sorted(data_chunk_requests) == sorted(expected_ranges)

        database.close()


@pytest.mark.asyncio
async def test_persistent_resume_no_validators(http_server):
    """Test 6: Resume with missing remote validators does not reuse chunks."""
    base_url, state = http_server

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)

        # Setup database
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()

        # Create payload
        payload = b"h" * 100

        # Setup server state with ETag
        state.payload = payload
        state.etag = '"etag-5"'
        state.last_modified = "Wed, 21 Oct 2015 07:28:00 GMT"
        state.range_requests = []

        # Create manager and seed download
        manager = DownloadManager(database=database)

        output_path = tmp_path / "download.bin"
        download = seed_download(
            manager,
            database,
            6,
            f"{base_url}/file",
            output_path,
            payload,
            etag=state.etag,
            last_modified=state.last_modified,
        )

        # Remove validators from server
        state.etag = None
        state.last_modified = None
        state.range_requests = []

        # Create a new manager and download for resume
        manager2 = DownloadManager(database=database)

        resume_download = Download(
            url=f"{base_url}/file",
            output_path=output_path,
            id=download.id,
            total_bytes=download.total_bytes,
            etag=download.etag,
            last_modified=download.last_modified,
            status=DownloadStatus.PAUSED,
        )

        # Resume the download - should not reuse chunks without validators
        await manager2.download_parallel(resume_download, CONFIG)

        # Assertions
        assert resume_download.status == DownloadStatus.COMPLETED
        assert output_path.read_bytes() == payload

        # Verify all chunk Range requests cover the complete newly planned chunk ranges
        # Filter out the single-byte probe bytes=0-0
        data_chunk_requests = [r for r in state.range_requests if not r.startswith("bytes=0-0")]
        expected_chunks = manager._plan_chunks(
            download.id,
            len(payload),
            CONFIG.chunk_size,
            CONFIG.min_chunk_size,
        )
        expected_ranges = [
            f"bytes={chunk.start_byte}-{chunk.end_byte - 1}"
            for chunk in expected_chunks
        ]
        assert sorted(data_chunk_requests) == sorted(expected_ranges)

        database.close()
