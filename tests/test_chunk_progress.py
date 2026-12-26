"""A download in chunks shows its progress as data arrives (#42).

A download in chunks reported its own bytes only when a chunk ended: until
then ``--watch`` showed 0% with a speed of ``?``, and ``list`` and ``info``
showed 0 bytes while the chunk files already held megabytes. Its bytes are now
the sum of the bytes its chunks have written, reported after each block one
writes, so its bytes, percentage and speed move between chunk ends.

The tests run against a local server that holds each chunk's transfer at a
number of bytes the test sets, so they look at the download while every chunk
is part-way and none has ended: the downloader's own reports, the event
stream's progress updates, ``list`` and ``info``, and ``download --watch``.
"""

from __future__ import annotations

import asyncio
import io
import time

import pytest
from aiohttp import web
from rich.console import Console

from forgedl.cli import ServiceSpeedColumn, WatchProgressHandler
from forgedl.downloader import DownloadManager
from forgedl.models import Download, DownloadConfig, DownloadStatus
from forgedl.progress import ProgressCallbacks
from forgedl.service.download_handler import DownloadService
from forgedl.service.events import EventDecoder, EventType, StreamState
from forgedl.service.ipc import IPCServer
from forgedl.service.lifecycle import ServiceLifecycle

from .test_stream_downloads import _listed, _record
from .test_telemetry_e2e import Subscriber, _add_download, _of, _request

# Four chunks of the default 4 MiB, downloaded together (four at a time is
# the default too).
CHUNK = 4 * 1024 * 1024
CHUNKS = 4
SIZE = CHUNKS * CHUNK
PAYLOAD = bytes(range(256)) * (SIZE // 256)
SLICE = 64 * 1024
PAUSE = 0.02  # seconds between two slices of one chunk
ETAG = '"held"'
# Where the server holds each chunk: a quarter, then half of it.
FIRST_HOLD = CHUNK // 4
SECOND_HOLD = CHUNK // 2


class HeldRangeServer:
    """Serves :data:`PAYLOAD` by byte ranges. Each chunk's transfer sends its
    bytes in slices up to :attr:`allowed` bytes of the chunk, then waits until
    :meth:`allow` lets it go further. The one-byte range probe is answered at
    once."""

    def __init__(self) -> None:
        self.allowed = 0
        self.sent: dict[int, int] = {}  # a chunk's first byte -> bytes sent
        self._moved: asyncio.Condition | None = None
        self._runner: web.AppRunner | None = None
        self.url = ""

    async def start(self) -> HeldRangeServer:
        self._moved = asyncio.Condition()
        app = web.Application()
        app.router.add_route("*", "/{name}", self.handle)
        # A transfer still held at the end is cut off, not waited for.
        self._runner = web.AppRunner(app, shutdown_timeout=1.0)
        await self._runner.setup()
        site = web.TCPSite(self._runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]
        self.url = f"http://127.0.0.1:{port}/held.bin"
        return self

    async def stop(self) -> None:
        await self.allow(SIZE)
        if self._runner is not None:
            await self._runner.cleanup()

    async def allow(self, size: int) -> None:
        """Let each chunk's transfer send up to ``size`` bytes of it."""
        async with self._moved:
            self.allowed = size
            self._moved.notify_all()

    def holding_at(self, size: int) -> bool:
        """Whether every chunk's transfer has sent ``size`` bytes of it."""
        return len(self.sent) == CHUNKS and all(
            sent == size for sent in self.sent.values()
        )

    async def handle(self, request: web.Request) -> web.StreamResponse:
        headers = {"ETag": ETAG, "Accept-Ranges": "bytes"}
        if request.method == "HEAD":
            response = web.StreamResponse(
                headers={**headers, "Content-Length": str(SIZE)}
            )
            await response.prepare(request)
            return response

        low, _, high = request.headers["Range"].removeprefix("bytes=").partition("-")
        start, end = int(low), int(high)
        body = PAYLOAD[start : end + 1]
        response = web.StreamResponse(
            status=206,
            headers={
                **headers,
                "Content-Length": str(len(body)),
                "Content-Range": f"bytes {start}-{end}/{SIZE}",
            },
        )
        await response.prepare(request)
        if end == 0:  # the range probe
            await response.write(body)
            return response

        sent = 0
        while sent < len(body):
            async with self._moved:
                await self._moved.wait_for(lambda sent=sent: self.allowed > sent)
                limit = min(len(body), self.allowed)
            while sent < limit:
                piece = body[sent : min(limit, sent + SLICE)]
                await response.write(piece)
                sent += len(piece)
                self.sent[start] = sent
                await asyncio.sleep(PAUSE)
        return response


@pytest.fixture
async def server():
    held = await HeldRangeServer().start()
    yield held
    await held.stop()


@pytest.fixture
async def service(tmp_path):
    """The service and its IPC server on this test's loop."""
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
    yield svc, lifecycle
    try:
        await svc.shutdown()
    finally:
        ipc.stop()
        lifecycle.release_singleton_lock()


async def _until(condition, what: str, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        await asyncio.sleep(0.02)


async def _until_shown(lifecycle, download_id: int, size: int) -> tuple[dict, dict]:
    """Ask ``list`` and ``info`` until both show the download at ``size``
    bytes; return the two records. Fails with what they last showed."""
    deadline = time.monotonic() + 20.0
    while True:
        listed = await _listed(lifecycle, download_id)
        record = await _record(lifecycle, download_id)
        if listed["downloaded_bytes"] == record["downloaded_bytes"] == size:
            return listed, record
        assert time.monotonic() < deadline, (
            f"list showed {listed['downloaded_bytes']} and info "
            f"{record['downloaded_bytes']} bytes, not the {size} the chunks wrote"
        )
        await asyncio.sleep(0.05)


def _assert_part_way(record: dict, each: int) -> None:
    """The record shows every chunk at ``each`` bytes, none ended, and its
    downloaded bytes as their sum."""
    chunks = record["chunks"]
    assert [(c["downloaded_bytes"], c["status"]) for c in chunks] == [
        (each, "downloading")
    ] * CHUNKS
    assert record["downloaded_bytes"] == sum(c["downloaded_bytes"] for c in chunks)
    assert record["progress"] == pytest.approx(record["downloaded_bytes"] / SIZE * 100)


async def test_the_downloader_reports_the_bytes_its_chunks_wrote(server, tmp_path):
    """The downloader alone: each report of the download carries the sum of
    its chunks' last reported bytes, and they rise while every chunk is
    part-way."""
    chunk_bytes: dict[int, int] = {}  # each chunk's last reported bytes
    ended: set[int] = set()  # the chunks that ended
    reports: list[tuple[int, int, bool]] = []  # bytes, chunks' sum, a chunk ended

    def on_chunk(download_id, chunk) -> None:
        chunk_bytes[chunk.chunk_id] = chunk.downloaded_bytes
        if chunk.status == "completed":
            ended.add(chunk.chunk_id)

    def on_download(progress) -> None:
        reports.append(
            (progress.downloaded_bytes, sum(chunk_bytes.values()), bool(ended))
        )

    manager = DownloadManager(
        ProgressCallbacks(on_download_progress=on_download, on_chunk_progress=on_chunk)
    )
    manager.set_max_concurrent_chunks(CHUNKS)
    download = Download(url=server.url, output_path=tmp_path / "held.bin", id=1)
    task = asyncio.ensure_future(manager.download(download, DownloadConfig()))
    try:
        await server.allow(FIRST_HOLD)
        await _until(
            lambda: reports and reports[-1][0] == CHUNKS * FIRST_HOLD,
            "the download's report at the first hold",
        )
        await server.allow(SECOND_HOLD)
        await _until(
            lambda: reports[-1][0] == CHUNKS * SECOND_HOLD,
            "the download's report at the second hold",
        )
        await server.allow(SIZE)
        await asyncio.wait_for(task, 20.0)
    finally:
        task.cancel()

    assert download.status is DownloadStatus.COMPLETED
    assert all(done == summed for done, summed, _ in reports)
    before_any_end = [done for done, _, ended in reports if not ended]
    assert CHUNKS * FIRST_HOLD in before_any_end
    assert CHUNKS * SECOND_HOLD in before_any_end
    assert before_any_end == sorted(before_any_end)
    assert reports[-1][0] == SIZE


async def test_progress_list_and_info_show_the_bytes_the_chunks_wrote(
    service, server, tmp_path
):
    """While every chunk is part-way (none ended): ``list`` and ``info`` show
    the bytes the chunks have written, rising from one hold to the next, where
    the chunks' records still hold 0; and each progress update's bytes are the
    sum of the chunks' bytes, rising, with a speed, an interval apart."""
    svc, lifecycle = service
    sub = await Subscriber.open(lifecycle)
    dl_id = await _add_download(lifecycle, server.url, tmp_path, "held.bin")

    shown = []
    for hold in (FIRST_HOLD, SECOND_HOLD):
        await server.allow(hold)
        await _until(lambda hold=hold: server.holding_at(hold), f"the hold at {hold}")
        listed, record = await _until_shown(lifecycle, dl_id, CHUNKS * hold)
        _assert_part_way(record, hold)
        assert listed["progress"] == record["progress"]
        # The chunks' records hold their bytes only once they end.
        assert [c.downloaded_bytes for c in svc.database.get_download(dl_id).chunks] == [
            0
        ] * CHUNKS
        # The chunk files hold the bytes too (the last block may still be in
        # the file's buffer).
        files = list((tmp_path / "data" / "forgedl" / "chunks").glob("*/*.tmp"))
        assert len(files) == CHUNKS
        assert all(0 < f.stat().st_size <= hold for f in files)
        shown.append(record["downloaded_bytes"])
        # The stream's update an interval later carries the hold too.
        await sub.until(
            lambda m, hold=hold: _of(dl_id, EventType.PROGRESS)(m)
            and m["data"]["downloaded_bytes"] == CHUNKS * hold,
            timeout=10.0,
        )
    assert shown == [CHUNKS * FIRST_HOLD, CHUNKS * SECOND_HOLD]

    await server.allow(SIZE)
    await sub.until(_of(dl_id, EventType.COMPLETED, EventType.ERROR))
    await sub.close()

    decoder = EventDecoder(log=pytest.fail)
    state = StreamState(decoder)
    updates = []  # (bytes, the chunks' sum, speed, a chunk ended, sampled at)
    for message in sub.messages:
        state.receive(message)
        if message["type"] != EventType.PROGRESS.value:
            continue
        update = decoder.decode(message).body
        if update.download_id != dl_id:
            continue
        chunks = state.downloads[dl_id].chunks
        updates.append((
            update.downloaded_bytes,
            sum(c.downloaded_bytes for c in chunks),
            update.speed_bytes_per_sec,
            any(c.status == "completed" for c in chunks),
            update.sampled_at,
        ))

    assert state.downloads[dl_id].status == "completed"
    assert all(done == summed for done, summed, *_ in updates), updates
    # Bytes that moved have a speed; a hold of a second sends none (#90).
    moved = zip([0] + [done for done, *_ in updates], updates, strict=False)
    assert all(speed > 0 for before, (done, _, speed, *_) in moved if done > before), (
        updates
    )
    before_any_end = [done for done, _, _, ended, _ in updates if not ended]
    assert CHUNKS * FIRST_HOLD in before_any_end
    assert CHUNKS * SECOND_HOLD in before_any_end
    assert len({done for done in before_any_end if done > 0}) >= 4, before_any_end
    assert before_any_end == sorted(before_any_end)
    times = [at for *_, at in updates]
    assert min(b - a for a, b in zip(times, times[1:], strict=False)) >= 0.1


async def test_list_and_info_show_a_paused_download_at_its_chunks_bytes(
    service, server, tmp_path
):
    """A download in chunks paused part-way (#69): ``list`` and ``info`` show
    the bytes its chunks hold, as the stream's snapshot does, though the
    download's own record holds its bytes only once it completes."""
    svc, lifecycle = service
    dl_id = await _add_download(lifecycle, server.url, tmp_path, "held.bin")
    await server.allow(FIRST_HOLD)
    await _until(lambda: server.holding_at(FIRST_HOLD), "the hold")
    await _until_shown(lifecycle, dl_id, CHUNKS * FIRST_HOLD)

    reply = await _request(lifecycle, "p", "PAUSE_DOWNLOAD", {"download_id": dl_id})
    assert reply["result"]["status"] == "paused"
    await _until(lambda: dl_id not in svc.download_tasks, "the paused task's end")

    stored = svc.database.get_download(dl_id)
    assert stored.status is DownloadStatus.PAUSED
    assert stored.downloaded_bytes == 0
    held = CHUNKS * FIRST_HOLD
    assert sum(c.downloaded_bytes for c in stored.chunks) == held
    [state] = [d for d in svc.stream_snapshot().downloads if d.id == dl_id]
    assert state.downloaded_bytes == held
    for shown in (await _listed(lifecycle, dl_id), await _record(lifecycle, dl_id)):
        assert shown["status"] == "paused"
        assert shown["downloaded_bytes"] == held
        assert shown["progress"] == pytest.approx(held / SIZE * 100)
    progress = await _request(
        lifecycle, "g", "GET_PROGRESS", {"download_id": dl_id}
    )
    assert progress["result"]["progress"]["downloaded_bytes"] == held


async def test_a_resume_counts_the_bytes_its_chunks_kept_from_its_start(
    service, server, tmp_path
):
    """#89: a download in chunks paused with every chunk part-way, then resumed
    with ``max_concurrent_chunks_per_file`` lowered from 4 to 2. Each unfinished
    chunk counted 0 bytes until it started again, so its kept bytes arrived as
    new: a speed many times the real one for about a second, and ``list`` and
    ``info`` short by the bytes of the chunks that wait for a place. While the
    resumed transfers send nothing yet, the download shows every kept byte and
    no speed."""
    svc, lifecycle = service
    dl_id = await _add_download(lifecycle, server.url, tmp_path, "held.bin")
    held = CHUNKS * FIRST_HOLD
    await server.allow(FIRST_HOLD)
    await _until(lambda: server.holding_at(FIRST_HOLD), "the hold")
    # The server has sent each chunk's bytes, but a chunk may not have read and
    # written its last slice yet: a pause now would keep less than the hold.
    await _until_shown(lifecycle, dl_id, held)
    reply = await _request(lifecycle, "p", "PAUSE_DOWNLOAD", {"download_id": dl_id})
    assert reply["result"]["status"] == "paused"
    await _until(lambda: dl_id not in svc.download_tasks, "the paused task's end")
    stored = svc.database.get_download(dl_id)
    assert sum(c.downloaded_bytes for c in stored.chunks) == held

    await server.allow(0)  # the resumed transfers send nothing until let go
    svc.config = DownloadConfig(max_concurrent_chunks_per_file=2)
    reply = await _request(lifecycle, "r", "RESUME_DOWNLOAD", {"download_id": dl_id})
    assert reply["result"]["status"] == "resumed"
    telemetry = svc._telemetry_collector
    await _until(
        lambda: sum(
            c.status == "downloading" for c in telemetry.chunks(dl_id).values()
        ) == 2,
        "two chunks started again",
    )

    assert telemetry.get(dl_id).speed_bytes_per_sec == 0
    listed, record = await _until_shown(lifecycle, dl_id, held)
    assert listed["status"] == record["status"] == "downloading"

    await server.allow(SIZE)
    await _until(lambda: dl_id not in svc.download_tasks, "the download's end")
    assert svc.database.get_download(dl_id).status is DownloadStatus.COMPLETED
    assert (tmp_path / "held.bin").read_bytes() == PAYLOAD


async def test_a_held_download_in_chunks_shows_no_speed(service, server, tmp_path):
    """#90: every chunk's transfer held part-way, its connection open and no
    byte sent: a second after the last bytes the stream sends the download's
    bytes with no speed, and ``download --watch``'s bar shows ``0 bytes/s``
    rather than the last speed, held for as long as the hold lasts."""
    _, lifecycle = service
    dl_id = await _add_download(lifecycle, server.url, tmp_path, "held.bin")
    sub = await Subscriber.open(lifecycle)  # as the watch, once it is added
    held = CHUNKS * FIRST_HOLD

    def update(message, done=None, moving=None) -> bool:
        if not _of(dl_id, EventType.PROGRESS)(message):
            return False
        data = message["data"]
        return (done is None or data["downloaded_bytes"] == done) and (
            moving is None or (data["speed_bytes_per_sec"] > 0) == moving
        )

    await server.allow(FIRST_HOLD)
    last = await sub.until(lambda m: update(m, held, moving=True), timeout=10.0)
    stalled = await sub.until(lambda m: update(m, moving=False), timeout=5.0)
    assert stalled["data"]["downloaded_bytes"] == held
    waited = stalled["data"]["sampled_at"] - last["data"]["sampled_at"]
    assert 0.9 <= waited <= 1.5, waited

    handler = WatchProgressHandler(Console(file=io.StringIO()), lifecycle.get_socket_path())
    [speed_column] = [
        c for c in handler.progress.columns if isinstance(c, ServiceSpeedColumn)
    ]
    for message in sub.messages:
        handler.handle_message(message, {dl_id})
    task = handler.progress.tasks[handler.download_tasks[dl_id]]
    assert task.completed == held
    assert speed_column.render(task).plain == "0 bytes/s"

    await server.allow(SIZE)
    await sub.until(lambda m: update(m, moving=True), timeout=10.0)
    await sub.until(_of(dl_id, EventType.COMPLETED, EventType.ERROR))
    await sub.close()
    assert (tmp_path / "held.bin").read_bytes() == PAYLOAD


async def test_the_watch_bar_and_speed_move_before_a_chunk_ends(
    service, server, tmp_path
):
    """``download --watch``: the bar's bytes and percentage rise to each hold
    while no chunk has ended, and its speed is never ``?`` once bytes
    arrive."""
    _, lifecycle = service
    dl_id = await _add_download(lifecycle, server.url, tmp_path, "held.bin")
    handler = WatchProgressHandler(Console(file=io.StringIO()), lifecycle.get_socket_path())
    handler.EVENT_WAIT = 0.2
    [speed_column] = [
        c for c in handler.progress.columns if isinstance(c, ServiceSpeedColumn)
    ]
    seen: list[tuple[float, float, str]] = []  # completed, percentage, speed
    handle = handler.handle_message

    def handle_and_record(message, download_ids):
        handle(message, download_ids)
        task_id = handler.download_tasks.get(dl_id)
        if task_id is not None and dl_id not in handler.finished_downloads:
            task = handler.progress.tasks[task_id]
            seen.append((task.completed, task.percentage, speed_column.render(task).plain))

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

    watching = asyncio.ensure_future(asyncio.to_thread(watch))
    for hold in (FIRST_HOLD, SECOND_HOLD):
        await server.allow(hold)
        await _until(
            lambda hold=hold: seen and seen[-1][0] == CHUNKS * hold,
            f"the bar at the hold at {hold}",
        )
        assert seen[-1][1] == pytest.approx(CHUNKS * hold / SIZE * 100)
    await server.allow(SIZE)
    await watching

    assert dl_id in handler.completed_downloads
    at_holds = [percentage for completed, percentage, _ in seen
                if completed in (CHUNKS * FIRST_HOLD, CHUNKS * SECOND_HOLD)]
    assert {round(p) for p in at_holds} == {25, 50}
    assert all(speed != "?" for completed, _, speed in seen if completed > 0), seen
    task = handler.progress.tasks[handler.download_tasks[dl_id]]
    assert task.completed == task.total == SIZE
