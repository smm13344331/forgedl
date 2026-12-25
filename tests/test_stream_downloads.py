"""Downloads sent in one stream (#40): no byte ranges, gzip, chunked.

A server that ignores ``Range``, compresses its answer or sends it chunked
with no ``Content-Length`` is downloaded in one stream from byte 0. Its
progress must move while the stream arrives (on the event stream, in
``download --watch``'s bar and in ``list``), and its completed record must
hold the file it wrote: downloaded bytes and total equal to the file's size.

The tests run the service with the real downloader against a local server
that sends the file slowly, as the event stream's tests do; the last ones run
the downloader alone and read its database.
"""

from __future__ import annotations

import asyncio
import gzip
import io
import os
import random
import time
from pathlib import Path

import pytest
from aiohttp import web
from rich.console import Console

from forgedl.cli import ServiceSpeedColumn, WatchProgressHandler
from forgedl.database import DownloadDatabase
from forgedl.downloader import DownloadManager
from forgedl.models import Download, DownloadConfig, DownloadStatus
from forgedl.progress import DownloadProgress, ProgressCallbacks
from forgedl.service.download_handler import DownloadService
from forgedl.service.events import EventDecoder, EventType, StreamState
from forgedl.service.ipc import IPCServer
from forgedl.service.lifecycle import ServiceLifecycle

from .test_telemetry_e2e import Subscriber, _add_download, _of, _request

# Random bytes: gzip cannot shrink them, so the compressed answer streams in
# as many slices as the others.
PAYLOAD = random.Random(40).randbytes(2 * 1024 * 1024)
COMPRESSED = gzip.compress(PAYLOAD, mtime=0)
SLICE = 64 * 1024
PAUSE = 0.02  # seconds between two slices: about 0.7 s for the file
CUT = 300_000  # bytes the first transfer of /cut/ sends before it drops
HELD = 1024 * 1024  # bytes a transfer of /held/ sends before it holds
BURST = 16 * 1024  # bytes a transfer of /bursts/ sends at once, BURSTS times,
BURSTS = 3
BURST_GAP = 1.5  # seconds apart: longer than the service's speed window
ETAG = '"one-stream"'
LAST_MODIFIED = "Wed, 21 Oct 2026 07:28:00 GMT"

# The kinds of answer sent in one stream.
KINDS = ["norange", "gzip", "chunked"]


class OneStreamServer:
    """Serves :data:`PAYLOAD` at ``/<kind>/<name>``, always whole (a 200,
    whatever ``Range`` asks), in slices with a pause between them:

    - ``norange``: its ``Content-Length``, an ETag and a Last-Modified date,
      no ``Accept-Ranges``;
    - ``plain``: as ``norange``, with no ETag and no Last-Modified date;
    - ``gzip``: ``Content-Encoding: gzip`` and the compressed stream's length;
    - ``chunked``: ``Transfer-Encoding: chunked`` and no ``Content-Length``;
    - ``cut``: as ``norange``, but the first transfer (a GET that is not the
      one-byte range probe) drops after :data:`CUT` bytes;
    - ``cut-plain``: as ``cut``, with no ETag and no Last-Modified date;
    - ``held``: as ``norange``, but each transfer stops after :data:`HELD`
      bytes and holds its connection open, sending nothing, until
      :attr:`released` is set;
    - ``bursts``: as ``norange``, but each transfer sends :data:`BURST` bytes
      :data:`BURSTS` times, :data:`BURST_GAP` apart, before the rest;
    - ``empty``: as ``plain``, a file of 0 bytes.

    A kind in :attr:`gone` answers 404, as a link that no longer serves.
    """

    def __init__(self) -> None:
        self.transfers: dict[str, int] = {}
        self.gone: set[str] = set()
        self.released: asyncio.Event | None = None
        self._runner: web.AppRunner | None = None
        self.base = ""

    async def start(self) -> OneStreamServer:
        self.released = asyncio.Event()
        app = web.Application()
        app.router.add_get("/{kind}/{name}", self.handle)
        # A transfer still streaming at the end is cut off, not waited for.
        self._runner = web.AppRunner(app, shutdown_timeout=1.0)
        await self._runner.setup()
        site = web.TCPSite(self._runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]
        self.base = f"http://127.0.0.1:{port}"
        return self

    async def stop(self) -> None:
        if self.released is not None:
            self.released.set()
        if self._runner is not None:
            await self._runner.cleanup()

    def url(self, kind: str, name: str = "file.bin") -> str:
        return f"{self.base}/{kind}/{name}"

    async def handle(self, request: web.Request) -> web.StreamResponse:
        kind = request.match_info["kind"]
        if kind in self.gone:
            return web.Response(status=404)
        body = {"gzip": COMPRESSED, "empty": b""}.get(kind, PAYLOAD)
        headers = {"Content-Type": "application/octet-stream"}
        if kind != "chunked":
            headers["Content-Length"] = str(len(body))
        if kind == "gzip":
            headers["Content-Encoding"] = "gzip"
        if kind in ("norange", "cut", "held", "bursts"):
            headers["ETag"] = ETAG
            headers["Last-Modified"] = LAST_MODIFIED

        transfer = request.headers.get("Range") != "bytes=0-0"
        cut = False
        if transfer:
            self.transfers[kind] = self.transfers.get(kind, 0) + 1
            cut = kind.startswith("cut") and self.transfers[kind] == 1

        response = web.StreamResponse(headers=headers)
        if kind == "chunked":
            response.enable_chunked_encoding()
        await response.prepare(request)
        if request.method == "HEAD":
            return response

        sent = 0
        try:
            while kind == "bursts" and transfer and sent < BURSTS * BURST:
                await response.write(body[sent : sent + BURST])
                sent += BURST
                await asyncio.sleep(BURST_GAP)
            for offset in range(sent, len(body), SLICE):
                piece = body[offset : offset + SLICE]
                if kind == "held" and transfer and offset == HELD:
                    await self.released.wait()
                if cut and sent + len(piece) > CUT:
                    await response.write(piece[: CUT - sent])
                    break
                await response.write(piece)
                sent += len(piece)
                await asyncio.sleep(PAUSE)
        except ConnectionResetError:
            return response  # the client stopped reading: the range probe
        if cut:
            await asyncio.sleep(0.05)  # the client takes the bytes sent
            raise ConnectionResetError("the link drops")
        return response


@pytest.fixture
async def server():
    one_stream = await OneStreamServer().start()
    yield one_stream
    await one_stream.stop()


@pytest.fixture
async def service(tmp_path):
    """The service with its IPC server on this test's loop, its database in
    the test's own data folder."""
    runtime = tmp_path / "rt"
    runtime.mkdir(parents=True, exist_ok=True)
    lifecycle = ServiceLifecycle(str(runtime))
    assert lifecycle.acquire_singleton_lock()
    svc = DownloadService(lifecycle, runtime)
    await svc.initialize()
    ipc = IPCServer(lifecycle.get_socket_path(), lambda: svc, stream=svc.stream)
    await ipc.start()
    asyncio.ensure_future(ipc.run())
    await asyncio.sleep(0.3)  # let the server settle
    yield lifecycle
    try:
        await svc.shutdown()
    finally:
        ipc.stop()
        lifecycle.release_singleton_lock()


async def _record(lifecycle, download_id: int) -> dict:
    """The download's record as ``info`` gets it."""
    reply = await _request(
        lifecycle, "get", "GET_DOWNLOAD", {"download_id": download_id}
    )
    return reply["result"]["download"]


async def _listed(lifecycle, download_id: int) -> dict:
    """The download's record as ``list`` gets it."""
    reply = await _request(lifecycle, "list", "LIST_DOWNLOADS", {})
    [record] = [d for d in reply["result"]["downloads"] if d["id"] == download_id]
    return record


async def _list_while_running(lifecycle, download_id: int, seen: list[int]) -> None:
    """Ask for the list until the download stops running, keeping the bytes
    it shows for the download while it runs."""
    while True:
        record = await _listed(lifecycle, download_id)
        if record["status"] not in ("pending", "downloading"):
            return
        seen.append(record["downloaded_bytes"])
        await asyncio.sleep(0.05)


def _assert_holds_the_file(record: dict, path: Path) -> None:
    """The record's downloaded bytes and total are the file's size."""
    assert path.read_bytes() == PAYLOAD
    size = path.stat().st_size
    assert record["status"] == "completed"
    assert record["downloaded_bytes"] == size
    assert record["total_bytes"] == size
    assert record["progress"] == 100.0


def _moved(values: list[int]) -> bool:
    """Whether the bytes grew at least twice past 0, never going back."""
    shown = [v for v in values if v > 0]
    return len(set(shown)) >= 2 and shown == sorted(shown)


@pytest.mark.parametrize("kind", KINDS)
async def test_progress_moves_and_the_record_holds_the_file(
    service, server, tmp_path, kind
):
    """The stream's progress updates and the list show the bytes growing
    while the stream arrives; once complete, the stream's last record, the
    list and the info hold the file's size, as downloaded bytes and total."""
    sub = await Subscriber.open(service)
    dl_id = await _add_download(service, server.url(kind), tmp_path, f"{kind}.bin")
    listed: list[int] = []
    lister = asyncio.create_task(_list_while_running(service, dl_id, listed))
    await sub.until(_of(dl_id, EventType.COMPLETED, EventType.ERROR))
    await sub.close()
    await lister

    events = [EventDecoder(log=pytest.fail).decode(m) for m in sub.messages]
    running = [
        e.body.downloaded_bytes
        for e in events
        if e.type is EventType.PROGRESS
        and e.body.download_id == dl_id
        and e.body.status == "downloading"
    ]
    assert _moved(running), f"no progress while it ran: {running[:10]}"
    assert _moved(listed), f"the list never moved: {listed[:10]}"

    path = tmp_path / f"{kind}.bin"
    [completed] = [e.body.download for e in events if e.type is EventType.COMPLETED]
    assert completed.downloaded_bytes == completed.total_bytes == len(PAYLOAD)
    assert completed.progress == 100.0
    _assert_holds_the_file(await _record(service, dl_id), path)
    _assert_holds_the_file(await _listed(service, dl_id), path)

    state = StreamState(EventDecoder(log=pytest.fail))
    for message in sub.messages:
        state.receive(message)
    assert state.downloads[dl_id].downloaded_bytes == len(PAYLOAD)
    assert state.downloads[dl_id].total_bytes == len(PAYLOAD)


@pytest.mark.parametrize("kind", KINDS)
async def test_the_watch_bar_moves_and_ends_on_the_file(
    service, server, tmp_path, kind
):
    """``download --watch``: the bar's bytes grow while the stream arrives
    and end on the file's size, as completed and total."""
    dl_id = await _add_download(service, server.url(kind), tmp_path, f"{kind}.bin")
    handler = WatchProgressHandler(Console(file=io.StringIO()), service.get_socket_path())
    handler.EVENT_WAIT = 0.2
    seen: list[int] = []
    handle = handler.handle_message

    def handle_and_record(message, download_ids):
        handle(message, download_ids)
        info = handler.download_info.get(dl_id)
        if info is not None and dl_id not in handler.completed_downloads:
            seen.append(info["downloaded_bytes"])

    handler.handle_message = handle_and_record

    def watch() -> None:
        # Blocking reads, as the CLI's own loop makes: off the service's loop.
        assert handler.connect()
        handler.start()
        try:
            deadline = time.monotonic() + 40
            while (
                dl_id not in handler.completed_downloads
                and dl_id not in handler.error_downloads
                and time.monotonic() < deadline
            ):
                asyncio.run(handler.read_events({dl_id}))
        finally:
            handler.stop()

    await asyncio.to_thread(watch)

    assert dl_id in handler.completed_downloads
    assert _moved(seen), f"the bar never moved: {seen[:10]}"
    assert handler.download_info[dl_id]["downloaded_bytes"] == len(PAYLOAD)
    assert handler.download_info[dl_id]["total_bytes"] == len(PAYLOAD)
    task = handler.progress.tasks[0]
    assert task.completed == task.total == len(PAYLOAD)


def _speed_watch(service, dl_id: int):
    """``download --watch``'s handler for one download; the list it fills
    with (when, the bar's bytes, its speed) at each message it handles; and
    its watch loop, run off the service's loop until the download ends."""
    handler = WatchProgressHandler(Console(file=io.StringIO()), service.get_socket_path())
    handler.EVENT_WAIT = 0.2
    [speed_column] = [
        c for c in handler.progress.columns if isinstance(c, ServiceSpeedColumn)
    ]
    seen: list[tuple[float, float, str]] = []  # when, the bar's bytes, its speed
    handle = handler.handle_message

    def handle_and_record(message, download_ids):
        handle(message, download_ids)
        task_id = handler.download_tasks.get(dl_id)
        if task_id is not None and dl_id not in handler.finished_downloads:
            task = handler.progress.tasks[task_id]
            seen.append(
                (time.monotonic(), task.completed, speed_column.render(task).plain)
            )

    handler.handle_message = handle_and_record

    def watch() -> None:
        # Blocking reads, as the CLI's own loop makes: off the service's loop.
        assert handler.connect()
        handler.start()
        try:
            deadline = time.monotonic() + 40
            while (
                dl_id not in handler.finished_downloads
                and time.monotonic() < deadline
            ):
                asyncio.run(handler.read_events({dl_id}))
        finally:
            handler.stop()

    return handler, seen, watch


async def test_the_watch_bar_shows_no_speed_while_the_stream_holds(
    service, server, tmp_path
):
    """#90: a download in one stream whose server stops after 1 MiB and holds
    the connection. ``download --watch``'s bar showed the last speed it had
    (255.7 kB/s) for as long as the hold lasted, since a stall sends no
    report. About a second after the last bytes it shows ``0 bytes/s`` at
    1 MiB; once the server sends again the bar ends on the file."""
    dl_id = await _add_download(service, server.url("held"), tmp_path, "held.bin")
    handler, seen, watch = _speed_watch(service, dl_id)
    watching = asyncio.ensure_future(asyncio.to_thread(watch))
    deadline = time.monotonic() + 20
    while not (seen and seen[-1][1:] == (HELD, "0 bytes/s")):
        assert time.monotonic() < deadline, seen[-5:]
        await asyncio.sleep(0.02)
    at_hold = [(at, speed) for at, done, speed in seen if done == HELD]
    assert at_hold[0][1] not in ("?", "0 bytes/s")  # its speed as it arrived
    assert at_hold[-1][0] - at_hold[0][0] <= 2.0, at_hold

    server.released.set()
    await watching
    assert dl_id in handler.completed_downloads
    task = handler.progress.tasks[0]
    assert task.completed == task.total == len(PAYLOAD)
    assert (tmp_path / "held.bin").read_bytes() == PAYLOAD


async def test_the_watch_bar_keeps_the_speed_of_bytes_in_bursts(
    service, server, tmp_path
):
    """#90: a server that sends 16 KiB at a time, 1.5 s apart, longer than
    the speed window. ``download --watch``'s speed fell to ``0 bytes/s`` a
    second after each burst and came back at the next; from the second burst
    on it keeps their speed between them, and the bar ends on the file."""
    dl_id = await _add_download(service, server.url("bursts"), tmp_path, "bursts.bin")
    handler, seen, watch = _speed_watch(service, dl_id)
    await asyncio.to_thread(watch)

    assert dl_id in handler.completed_downloads
    between = [
        (round(at - seen[0][0], 2), done, speed)
        for at, done, speed in seen
        if 2 * BURST <= done <= BURSTS * BURST
    ]
    # Each burst's update and the one a second after it, with its speed.
    assert len(between) >= 2 * (BURSTS - 1), seen
    assert all(speed not in ("?", "0 bytes/s") for *_, speed in between), between
    assert (tmp_path / "bursts.bin").read_bytes() == PAYLOAD


async def test_the_watch_bar_of_an_empty_file_ends_at_100_percent(
    service, server, tmp_path
):
    """#90: ``download --watch`` of a file of 0 bytes, a 200 with no byte
    ranges, ended at ``0/0 bytes ? 0%`` though it completed, where a 1 kB
    file ends at 100%: Rich gives 0% for a total of 0. It ends at 100%."""
    dl_id = await _add_download(service, server.url("empty"), tmp_path, "empty.bin")
    handler, _, watch = _speed_watch(service, dl_id)
    await asyncio.to_thread(watch)

    assert dl_id in handler.completed_downloads
    shown = Console(width=120, color_system=None, record=True, file=io.StringIO())
    shown.print(handler.progress.make_tasks_table(handler.progress.tasks))
    [line] = shown.export_text().splitlines()
    assert line.startswith(f"ID {dl_id}: empty.bin"), line
    assert " 0/0 bytes " in line and line.endswith(" 100%"), line
    assert (tmp_path / "empty.bin").read_bytes() == b""


@pytest.mark.parametrize("kind", ["cut", "cut-plain"])
async def test_a_cut_stream_restarted_from_byte_0_records_the_file(
    service, server, tmp_path, kind
):
    """A no-range download cut part-way starts over from byte 0 and ends with
    downloaded bytes and total equal to the file's size, not the bytes the cut
    transfer held; with validators or without."""
    sub = await Subscriber.open(service)
    dl_id = await _add_download(service, server.url(kind), tmp_path, "cut.bin")
    await sub.until(_of(dl_id, EventType.COMPLETED, EventType.ERROR))
    await sub.close()

    assert server.transfers[kind] == 2, "the cut transfer was not started over"
    path = tmp_path / "cut.bin"
    _assert_holds_the_file(await _record(service, dl_id), path)
    _assert_holds_the_file(await _listed(service, dl_id), path)


async def _until_record(lifecycle, download_id: int, condition) -> dict:
    """The download's record once ``condition`` holds for it."""
    for _ in range(400):
        record = await _record(lifecycle, download_id)
        if condition(record):
            return record
        await asyncio.sleep(0.05)
    raise AssertionError(f"not reached: {record}")


async def test_retry_of_a_cancelled_stream_with_no_validator_starts_it_over(
    service, server, tmp_path
):
    """#69: download from a server that sends no byte ranges and no ETag or
    Last-Modified, cancel it while it runs, retry it. The retry was refused
    (409, 'cannot be safely resumed') though the partial file is the
    download's own, and only deleting the file let it run. It starts the file
    over and completes it."""
    path = tmp_path / "plain.bin"
    dl_id = await _add_download(service, server.url("plain"), tmp_path, "plain.bin")
    for _ in range(400):
        if path.exists() and path.stat().st_size > 0:
            break
        await asyncio.sleep(0.01)
    cancelled = await _request(service, "c", "CANCEL_DOWNLOAD", {"download_id": dl_id})
    assert cancelled["result"] == {"status": "cancelled"}, cancelled
    for _ in range(400):
        health = await _request(service, "h", "HEALTH", {})
        if health["result"]["active_downloads"] == 0:
            break
        await asyncio.sleep(0.05)
    record = await _record(service, dl_id)
    assert record["status"] == "cancelled"
    assert 0 < path.stat().st_size < len(PAYLOAD)
    assert record["downloaded_bytes"] == path.stat().st_size

    retried = await _request(service, "r", "RETRY_DOWNLOAD", {"download_id": dl_id})

    assert retried.get("result") == {"status": "scheduled"}, retried
    record = await _until_record(
        service, dl_id, lambda r: r["status"] not in ("pending", "downloading")
    )
    _assert_holds_the_file(record, path)
    assert server.transfers["plain"] == 2


@pytest.mark.skipif(os.geteuid() == 0, reason="root writes in any folder")
@pytest.mark.parametrize(
    "method", ["RETRY_DOWNLOAD", "BULK_RETRY_DOWNLOADS"], ids=["retry", "retry-all"]
)
async def test_retry_of_a_cancelled_stream_in_a_folder_it_cannot_write(
    service, server, tmp_path, method
):
    """#69: as above, with the file in a folder made read-only after the
    cancel. A retry that removed the partial file first raised
    PermissionError, said 'Download may not be in a retryable state' and
    retried nothing. The retry leaves the file to the downloader, which
    writes the file again in place, so the folder need not be writable."""
    folder = tmp_path / "ro"
    folder.mkdir()
    path = folder / "f.bin"
    dl_id = await _add_download(service, server.url("plain"), folder, "f.bin")
    for _ in range(400):
        if path.exists() and path.stat().st_size > 0:
            break
        await asyncio.sleep(0.01)
    cancelled = await _request(service, "c", "CANCEL_DOWNLOAD", {"download_id": dl_id})
    assert cancelled["result"] == {"status": "cancelled"}, cancelled
    for _ in range(400):
        health = await _request(service, "h", "HEALTH", {})
        if health["result"]["active_downloads"] == 0:
            break
        await asyncio.sleep(0.05)
    assert 0 < path.stat().st_size < len(PAYLOAD)
    folder.chmod(0o555)
    try:
        retried = await _request(service, "r", method, {"download_id": dl_id})

        assert retried["error"] is None and retried["result"], retried
        if method == "BULK_RETRY_DOWNLOADS":
            assert retried["result"]["summary"]["submitted"] == 1, retried
        record = await _until_record(
            service, dl_id, lambda r: r["status"] not in ("pending", "downloading")
        )
    finally:
        folder.chmod(0o755)
    assert record["error"] is None, record
    _assert_holds_the_file(record, path)
    assert server.transfers["plain"] == 2


@pytest.mark.parametrize(
    "method", ["RESUME_DOWNLOAD", "BULK_RESUME_DOWNLOADS"], ids=["resume", "resume-all"]
)
async def test_resume_of_a_paused_stream_with_no_validator_starts_it_over(
    service, server, tmp_path, method
):
    """#69: download from a server that sends no byte ranges and no ETag or
    Last-Modified, pause it while it runs, resume it. The resume failed it
    with 'File already exists and cannot be safely resumed' (its own partial
    file), and only a retry started it over. It starts the file over and
    completes it."""
    path = tmp_path / "plain.bin"
    dl_id = await _add_download(service, server.url("plain"), tmp_path, "plain.bin")
    for _ in range(400):
        if path.exists() and path.stat().st_size > 0:
            break
        await asyncio.sleep(0.01)
    paused = await _request(service, "p", "PAUSE_DOWNLOAD", {"download_id": dl_id})
    assert paused["result"] == {"status": "paused"}, paused
    for _ in range(400):
        health = await _request(service, "h", "HEALTH", {})
        if health["result"]["active_downloads"] == 0:
            break
        await asyncio.sleep(0.05)
    record = await _record(service, dl_id)
    assert record["status"] == "paused"
    assert 0 < path.stat().st_size < len(PAYLOAD)
    assert record["downloaded_bytes"] == path.stat().st_size

    resumed = await _request(service, "r", method, {"download_id": dl_id})

    assert resumed["error"] is None and resumed["result"], resumed
    record = await _until_record(
        service, dl_id, lambda r: r["status"] not in ("pending", "downloading")
    )
    assert record["error"] is None, record
    _assert_holds_the_file(record, path)
    assert server.transfers["plain"] == 2


@pytest.mark.parametrize(
    "method", ["RETRY_DOWNLOAD", "BULK_RETRY_DOWNLOADS"], ids=["retry", "retry-all"]
)
async def test_a_retry_whose_link_no_longer_serves_keeps_the_file(
    service, server, tmp_path, method
):
    """#69: a download from a server with no ETag or Last-Modified completes,
    a verify with a mistyped -e fails it with its size unchanged, and its link
    then answers 404. The retry took the whole file for the download's own
    partial one and removed it before asking the server, so it failed on the
    404 with no file left. The file now stays until the server sends it."""
    path = tmp_path / "plain.bin"
    dl_id = await _add_download(service, server.url("plain"), tmp_path, "plain.bin")
    await _until_record(service, dl_id, lambda r: r["status"] == "completed")
    verified = await _request(
        service,
        "v",
        "VERIFY_DOWNLOAD",
        {"download_id": dl_id, "expected_sha256": "0" * 64},
    )
    assert verified["result"]["verified"] is False, verified
    record = await _record(service, dl_id)
    assert record["status"] == "failed"
    assert record["downloaded_bytes"] == path.stat().st_size == len(PAYLOAD)
    server.gone.add("plain")

    await _request(service, "r", method, {"download_id": dl_id})

    record = await _until_record(
        service, dl_id, lambda r: r["status"] not in ("pending", "downloading")
    )
    assert record["status"] == "failed"
    assert "404" in record["error"]
    assert path.read_bytes() == PAYLOAD


# -- the downloader alone ------------------------------------------------------
@pytest.mark.parametrize("chunks", [1, 4], ids=["serial", "parallel"])
@pytest.mark.parametrize("kind", [*KINDS, "cut", "cut-plain"])
async def test_the_downloader_reports_and_records_the_stream(
    server, tmp_path, kind, chunks
):
    """The downloader alone, on its serial path and on the parallel one that
    falls back to one stream: progress events while the stream arrives, and a
    record in its database whose downloaded bytes and total are the file's
    size."""
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()
    events: list[DownloadProgress] = []
    manager = DownloadManager(
        ProgressCallbacks(on_download_progress=events.append), database
    )
    manager.set_max_concurrent_chunks(chunks)
    path = tmp_path / f"{kind}.bin"
    download = Download(url=server.url(kind), output_path=path, id=1)
    config = DownloadConfig(retry_attempts=2, retry_backoff_max=0.1)
    try:
        await manager.download(download, config)
        record = database.get_download(1)
    finally:
        database.close()

    assert download.status is DownloadStatus.COMPLETED, download.error
    assert path.read_bytes() == PAYLOAD
    assert record.downloaded_bytes == record.total_bytes == len(PAYLOAD)
    assert download.downloaded_bytes == download.total_bytes == len(PAYLOAD)
    shown = [e.downloaded_bytes for e in events]
    assert len(set(shown)) > 2 and shown[-1] == len(PAYLOAD)


@pytest.mark.parametrize("chunks", [1, 4], ids=["serial", "parallel"])
@pytest.mark.parametrize("served", [True, False], ids=["served", "gone"])
async def test_the_downloader_writes_over_its_own_file_once_the_server_sends_it(
    server, tmp_path, chunks, served
):
    """#69: told the file at the destination is the download's own
    (``owns_partial_file``, as a retry finds it), the downloader with no
    validator to resume it downloads the file again over it, and only once
    the server sends the file: a link that answers 404 leaves it as it was.
    Not told, it refuses the file."""
    old = b"the file a verify failed"
    path = tmp_path / "plain.bin"
    path.write_bytes(old)
    if not served:
        server.gone.add("plain")
    manager = DownloadManager()
    manager.set_max_concurrent_chunks(chunks)
    config = DownloadConfig(retry_attempts=2, retry_backoff_max=0.1)

    def download() -> Download:
        return Download(
            url=server.url("plain"), output_path=path, id=1, downloaded_bytes=len(old)
        )

    with pytest.raises(FileExistsError):
        await manager.download(download(), config)
    assert path.read_bytes() == old

    owned = download()
    await manager.download(owned, config, owns_partial_file=True)

    if served:
        assert owned.status is DownloadStatus.COMPLETED, owned.error
        assert path.read_bytes() == PAYLOAD
    else:
        assert owned.status is DownloadStatus.FAILED
        assert owned.error == "Unexpected HTTP response: 404"
        assert path.read_bytes() == old
