"""Tests of the progress updates' coalescing (#5).

- ``forgedl.service.coalescer``: one ``progress`` update per changed download
  per interval, its changed chunks inside it, nothing while nothing changes.
  These run on a fake clock: no test waits for the interval to pass.
- The service's side (``DownloadService``): its progress callbacks mark the
  changes, a download's record drops the changes it holds, the interval follows
  the config, and 50 simulated downloads each send at most one update an
  interval.

The real-time side (5 to 10 updates a second on a real transfer, and a change
reaching the client within 250 ms) is in ``test_progress_latency.py``.
"""

from __future__ import annotations

import asyncio
import random
import threading
from pathlib import Path

import pytest

from forgedl.database import DownloadDatabase
from forgedl.models import Download, DownloadConfig, DownloadStatus
from forgedl.progress import ChunkProgress, DownloadProgress
from forgedl.service import telemetry as telemetry_module
from forgedl.service.coalescer import ProgressCoalescer
from forgedl.service.download_handler import DownloadService
from forgedl.service.events import ChunkState, EventType, Progress
from forgedl.service.lifecycle import ServiceLifecycle


class _Timer:
    def __init__(self, when: float, callback) -> None:
        self.when = when
        self.callback = callback
        self.cancelled = False

    def cancel(self) -> None:
        self.cancelled = True


class FakeTime:
    """A clock and a timer queue that move only when the test says so."""

    def __init__(self, early: float = 0.0) -> None:
        self.now = 0.0
        self.timers: list[_Timer] = []
        self._early = early  # how much sooner than asked a timer fires

    def clock(self) -> float:
        return self.now

    def schedule(self, delay: float, callback) -> _Timer:
        if delay > 2 * self._early:  # a short wait is kept as asked
            delay -= self._early
        timer = _Timer(self.now + delay, callback)
        self.timers.append(timer)
        return timer

    @property
    def waiting(self) -> list[_Timer]:
        return [t for t in self.timers if not t.cancelled]

    def advance(self, seconds: float = 0.0) -> None:
        """Move the clock on, running each timer due on the way at its time."""
        end = self.now + seconds
        while True:
            due = [t for t in self.waiting if t.when <= end + 1e-12]
            if not due:
                break
            timer = min(due, key=lambda t: t.when)
            self.timers.remove(timer)
            self.now = max(self.now, timer.when)
            timer.callback()
        self.timers = self.waiting
        self.now = end


def _coalescer(fake: FakeTime, sent: list, interval: float = 0.1, build=None):
    def default_build(download_id, chunk_ids, sampled_at):
        chunks = tuple(ChunkState(c, 0, 10) for c in sorted(chunk_ids))
        return Progress(download_id, 0, 10, 0.0, 0.0, "downloading", chunks, sampled_at)

    return ProgressCoalescer(
        build or default_build,
        sent.append,
        interval,
        clock=fake.clock,
        schedule=fake.schedule,
    )


def _chunk_ids(update: Progress) -> list[int]:
    return [c.id for c in update.chunks]


# ---------------------------------------------------------------------------
# The coalescer
# ---------------------------------------------------------------------------
class TestCoalescer:
    def test_a_change_after_a_quiet_interval_goes_at_once(self) -> None:
        fake, sent = FakeTime(), []
        coalescer = _coalescer(fake, sent)
        fake.advance(5.0)
        coalescer.mark(1, 3)
        fake.advance()  # no time passes
        assert [(u.download_id, _chunk_ids(u), u.sampled_at) for u in sent] == [
            (1, [3], 5.0)
        ]

    def test_changes_in_an_interval_go_as_one_update_with_their_chunks(self) -> None:
        fake, sent = FakeTime(), []
        coalescer = _coalescer(fake, sent)
        coalescer.mark(1, 1)
        fake.advance()
        assert len(sent) == 1
        for at, chunk_id in ((0.01, 2), (0.03, 1), (0.05, None), (0.08, 2)):
            fake.advance(at - fake.now)
            coalescer.mark(1, chunk_id)
        fake.advance(0.099 - fake.now)
        assert len(sent) == 1  # the interval is not over
        fake.advance(0.001)
        assert len(sent) == 2
        assert _chunk_ids(sent[1]) == [1, 2]
        assert sent[1].sampled_at == pytest.approx(0.1)

    def test_each_download_sends_its_own_update(self) -> None:
        fake, sent = FakeTime(), []
        coalescer = _coalescer(fake, sent)
        coalescer.mark(1, 1)
        coalescer.mark(2, 7)
        coalescer.mark(1, 2)
        fake.advance()
        assert sorted((u.download_id, _chunk_ids(u)) for u in sent) == [
            (1, [1, 2]),
            (2, [7]),
        ]

    def test_nothing_changes_nothing_is_sent(self) -> None:
        """No timer runs while no change waits; after the last update the
        stream goes quiet."""
        fake, sent = FakeTime(), []
        coalescer = _coalescer(fake, sent)
        fake.advance(10.0)
        assert sent == [] and fake.waiting == []
        coalescer.mark(1, 1)
        fake.advance(0.05)
        coalescer.mark(1, 1)
        fake.advance(0.2)
        assert len(sent) == 2
        assert fake.waiting == [] and coalescer.pending == 0
        fake.advance(10.0)
        assert len(sent) == 2

    def test_a_record_sent_drops_the_changes_it_holds(self) -> None:
        """``completed``, ``paused`` or ``removed`` carries the whole download:
        its waiting changes are not sent after it."""
        fake, sent = FakeTime(), []
        coalescer = _coalescer(fake, sent)
        coalescer.mark(1, 1)
        fake.advance()
        coalescer.mark(1, 2)
        coalescer.mark(2, 1)
        coalescer.discard(1)
        fake.advance(0.1)
        assert [(u.download_id, _chunk_ids(u)) for u in sent] == [(1, [1]), (2, [1])]
        coalescer.mark(3, 1)
        coalescer.discard(3)
        assert fake.waiting == []  # nothing waits: no timer either

    def test_an_update_with_nothing_to_show_is_not_sent(self) -> None:
        fake, sent = FakeTime(), []
        coalescer = _coalescer(fake, sent, build=lambda *args: None)
        coalescer.mark(1, 1)
        fake.advance(1.0)
        assert sent == []

    def test_a_timer_that_fires_early_waits_for_the_interval(self) -> None:
        fake, sent = FakeTime(early=0.004), []
        coalescer = _coalescer(fake, sent)
        coalescer.mark(1, 1)
        fake.advance()
        coalescer.mark(1, 1)
        fake.advance(0.5)
        assert [u.sampled_at for u in sent] == [0.0, pytest.approx(0.1)]

    def test_the_interval_can_change(self) -> None:
        fake, sent = FakeTime(), []
        coalescer = _coalescer(fake, sent)
        coalescer.interval = 0.2
        coalescer.mark(1, 1)
        fake.advance()
        coalescer.mark(1, 1)
        fake.advance(0.15)
        assert len(sent) == 1
        fake.advance(0.05)
        assert [u.sampled_at for u in sent] == [0.0, pytest.approx(0.2)]

    def test_a_download_quiet_after_a_speed_gets_one_more_update(self) -> None:
        """#90: a stall sends no change. A download whose last update had a
        speed gets one more once it has been quiet for ``quiet`` seconds, with
        the speed it has then; each change puts it off, and an update with no
        speed asks for none."""
        fake, sent = FakeTime(), []
        speeds = {1: 5000.0}

        def build(download_id, chunk_ids, sampled_at):
            return Progress(
                download_id, 40, 100, 40.0, speeds[download_id], "downloading",
                (), sampled_at,
            )

        coalescer = _coalescer(fake, sent, build=build)
        assert coalescer.quiet == 1.0  # the telemetry's speed window
        coalescer.mark(1)
        fake.advance(0.5)
        coalescer.mark(1)  # it changed: the quiet update waits from here
        fake.advance(0.99)
        assert len(sent) == 2
        speeds[1] = 0.0  # the telemetry's speed once its window passed
        fake.advance(0.01)
        assert [(u.sampled_at, u.speed_bytes_per_sec) for u in sent] == [
            (0.0, 5000.0),
            (0.5, 5000.0),
            (pytest.approx(1.5), 0.0),
        ]
        assert fake.waiting == []
        fake.advance(10.0)
        assert len(sent) == 3

    def test_a_quiet_update_that_still_has_a_speed_waits_again(self) -> None:
        """A quiet update that still carries a speed (its timer fired a hair
        early, or the telemetry keeps the speed of bytes that come in bursts
        seconds apart) asks for one more, a ``quiet`` later."""
        fake, sent = FakeTime(), []
        speeds = iter([5000.0, 5000.0, 0.0])

        def build(download_id, chunk_ids, sampled_at):
            speed = next(speeds)
            return Progress(download_id, 40, 100, 40.0, speed, "downloading", (), sampled_at)

        coalescer = _coalescer(fake, sent, build=build)
        coalescer.mark(1)
        fake.advance(5.0)
        assert [(u.sampled_at, u.speed_bytes_per_sec) for u in sent] == [
            (0.0, 5000.0), (1.0, 5000.0), (2.0, 0.0),
        ]
        assert fake.waiting == []

    def test_a_record_sent_drops_the_quiet_update(self) -> None:
        """A download that ended (its record sent) or was dropped gets no quiet
        update; nor does any once the coalescer closes."""
        fake, sent = FakeTime(), []

        def build(download_id, chunk_ids, sampled_at):
            return Progress(download_id, 40, 100, 40.0, 5000.0, "downloading", (), sampled_at)

        coalescer = _coalescer(fake, sent, build=build)
        coalescer.mark(1)
        coalescer.mark(2)
        fake.advance()
        coalescer.discard(1)
        assert len(fake.waiting) == 1  # download 2's
        coalescer.close()
        assert fake.waiting == []
        fake.advance(5.0)
        assert len(sent) == 2

    async def test_on_the_service_loop_and_from_another_thread(self) -> None:
        """With no clock of its own it keeps the loop's time, and a change
        marked from another thread is handed to the loop."""
        sent: list[Progress] = []
        threads: set[int] = set()

        def build(download_id, chunk_ids, sampled_at):
            threads.add(threading.get_ident())
            return Progress(download_id, 0, None, 0.0, 0.0, "downloading", (), sampled_at)

        coalescer = ProgressCoalescer(build, sent.append, 0.1)
        loop = asyncio.get_running_loop()
        coalescer.mark(1)
        await asyncio.sleep(0.01)  # the first goes at once
        assert len(sent) == 1
        await asyncio.to_thread(coalescer.mark, 1, 4)
        await asyncio.sleep(0.25)
        assert len(sent) == 2
        assert sent[1].sampled_at - sent[0].sampled_at >= 0.1
        assert sent[1].sampled_at <= loop.time()
        assert threads == {threading.get_ident()}
        coalescer.close()


# ---------------------------------------------------------------------------
# The service's side
# ---------------------------------------------------------------------------
CHUNK_SIZE = 1024 * 1024
CHUNKS = 4


@pytest.fixture
def service(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """A DownloadService on a fake clock (its telemetry's too), its updates
    caught as they are sent."""
    svc = DownloadService(ServiceLifecycle(str(tmp_path / "rt")))
    svc.database = DownloadDatabase(tmp_path / "downloads.db")
    svc.database.connect()
    svc.config = DownloadConfig()
    fake = FakeTime()
    monkeypatch.setattr(telemetry_module.time, "monotonic", fake.clock)
    sent: list[Progress] = []
    svc.progress_updates = ProgressCoalescer(
        svc._progress_update, sent.append, clock=fake.clock, schedule=fake.schedule
    )
    published: list[EventType] = []
    svc.stream.publish = lambda event_type, body: published.append(event_type)
    yield svc, fake, sent, published
    svc.database.close()


def _add(svc: DownloadService, download_id: int, tmp_path: Path) -> None:
    svc.database.add_download(
        Download(
            id=download_id,
            url=f"http://127.0.0.1:9/{download_id}.bin",
            output_path=tmp_path / f"{download_id}.bin",
            status=DownloadStatus.DOWNLOADING,
            total_bytes=CHUNK_SIZE * CHUNKS,
        )
    )


def _chunk(chunk_id: int, done: int, status: str = "downloading") -> ChunkProgress:
    start = chunk_id * CHUNK_SIZE
    return ChunkProgress(
        chunk_id=chunk_id,
        start_byte=start,
        end_byte=start + CHUNK_SIZE,
        downloaded_bytes=done,
        status=status,
        retries=0,
        error=None,
        percentage=done / CHUNK_SIZE * 100,
    )


class TestService:
    def test_a_chunk_reporting_first_sends_its_download_from_its_record(
        self, service, tmp_path
    ) -> None:
        """A download in chunks reports its own bytes only when a chunk ends:
        its first updates carry the numbers of its record, and its chunks."""
        svc, fake, sent, _ = service
        _add(svc, 1, tmp_path)
        svc._on_chunk_progress(1, _chunk(0, 65536))
        fake.advance()
        (update,) = sent
        assert (update.download_id, update.status, update.total_bytes) == (
            1,
            "downloading",
            CHUNK_SIZE * CHUNKS,
        )
        assert [(c.id, c.downloaded_bytes) for c in update.chunks] == [(0, 65536)]

        # The download's own report then takes over its numbers.
        total = CHUNK_SIZE * CHUNKS
        svc._on_progress(
            DownloadProgress(1, "u", "1.bin", CHUNK_SIZE, total, "downloading", 25.0, 0.0)
        )
        fake.advance(0.1)
        assert sent[-1].downloaded_bytes == CHUNK_SIZE
        assert sent[-1].progress == 25.0
        assert sent[-1].chunks == ()

    def test_a_record_published_drops_the_waiting_changes(
        self, service, tmp_path
    ) -> None:
        svc, fake, sent, published = service
        _add(svc, 1, tmp_path)
        svc._on_chunk_progress(1, _chunk(0, 65536))
        fake.advance()
        svc._on_chunk_progress(1, _chunk(0, CHUNK_SIZE, "completed"))
        svc._publish_download(EventType.COMPLETED, 1)
        fake.advance(1.0)
        assert len(sent) == 1
        assert EventType.COMPLETED in published

    def test_a_stalled_download_sends_no_speed_a_second_after_its_last_bytes(
        self, service, tmp_path
    ) -> None:
        """#90: a download whose server stops sending and holds the connection
        reports nothing more. A second after its last report its update says
        so (its bytes, no speed), where the stream had sent its last speed and
        nothing after it. Its next bytes start the measurement again, as a
        download's first do (#103), and the bytes after them have a speed."""
        svc, fake, sent, _ = service
        _add(svc, 1, tmp_path)
        total = CHUNK_SIZE * CHUNKS

        def report(done: int) -> None:
            svc._on_progress(
                DownloadProgress(1, "u", "1.bin", done, total, "downloading", 0.0, 0.0)
            )

        for at, done in ((0.0, 0), (0.25, 250_000), (0.5, 500_000)):
            fake.advance(at - fake.now)
            report(done)
        fake.advance(0.99)
        assert [(u.downloaded_bytes, u.speed_bytes_per_sec) for u in sent] == [
            (0, 0.0), (250_000, 1_000_000.0), (500_000, 1_000_000.0),
        ]
        fake.advance(0.01)
        assert (sent[-1].downloaded_bytes, sent[-1].speed_bytes_per_sec) == (
            500_000, 0.0
        )
        assert sent[-1].sampled_at == pytest.approx(1.5)
        assert fake.waiting == []
        fake.advance(10.0)
        assert len(sent) == 4
        report(600_000)
        fake.advance(0.25)
        assert sent[-1].speed_bytes_per_sec == 0.0
        report(850_000)
        fake.advance()
        assert sent[-1].speed_bytes_per_sec == pytest.approx(1_000_000.0)

    def test_the_interval_follows_the_config(self, service) -> None:
        """#5: one setting, ``progress_interval_ms``: 100 to 200 accepted and
        applied at once; a value outside is refused with a message."""
        svc, _, _, _ = service
        assert svc.progress_updates.interval == 0.1
        assert svc.set_config({"progress_interval_ms": 200})["status"] == "updated"
        assert svc.progress_updates.interval == 0.2
        assert svc.config_manager.load_config().progress_interval_ms == 200
        for wrong in (99, 201, 0, "fast"):
            reply = svc.set_config({"progress_interval_ms": wrong})
            assert reply["error"]["code"] == 400
            assert "progress_interval_ms" in reply["error"]["message"]
            assert "100 to 200" in reply["error"]["message"]
            assert svc.progress_updates.interval == 0.2
        assert svc.get_config({})["config"]["progress_interval_ms"] == 200

    @pytest.mark.parametrize("interval_ms", [100, 200])
    def test_fifty_downloads_each_send_at_most_one_update_an_interval(
        self, service, tmp_path, interval_ms
    ) -> None:
        """#5: 50 simulated active downloads, their chunks changing every few
        milliseconds for 3 s: each download sends at most one update an
        interval, carrying exactly the chunks that changed since its last one,
        as they are when it is sent; and every change reaches the client."""
        svc, fake, sent, _ = service
        svc._apply_progress_interval(DownloadConfig(progress_interval_ms=interval_ms))
        interval = interval_ms / 1000
        downloads = range(1, 51)
        for download_id in downloads:
            _add(svc, download_id, tmp_path)

        rng = random.Random(5)
        done = {(d, c): 0 for d in downloads for c in range(CHUNKS)}
        changed: dict[int, set[int]] = {d: set() for d in downloads}
        checked: list[Progress] = []

        def check(update: Progress) -> None:
            # Exactly the chunks that changed since this download's last
            # update, each as it is now.
            assert {c.id for c in update.chunks} == changed[update.download_id]
            for chunk in update.chunks:
                assert chunk.downloaded_bytes == done[(update.download_id, chunk.id)]
            changed[update.download_id].clear()
            checked.append(update)

        svc.progress_updates._publish = check

        step = 0.005
        for n in range(1, 601):  # 3 s of 5 ms steps
            fake.advance(step)
            for download_id in downloads:
                for chunk_id in rng.sample(range(CHUNKS), rng.randint(0, 2)):
                    key = (download_id, chunk_id)
                    done[key] = min(CHUNK_SIZE, done[key] + 65536)
                    svc._on_chunk_progress(download_id, _chunk(chunk_id, done[key]))
                    changed[download_id].add(chunk_id)
                if n % 50 == download_id % 50:  # the download's own report
                    total = sum(done[(download_id, c)] for c in range(CHUNKS))
                    svc._on_progress(
                        DownloadProgress(
                            download_id, "u", "f", total, CHUNK_SIZE * CHUNKS,
                            "downloading", total / (CHUNK_SIZE * CHUNKS) * 100, 0.0,
                        )
                    )
        fake.advance(interval)  # what changed last goes out

        by_download: dict[int, list[float]] = {d: [] for d in downloads}
        for update in checked:
            by_download[update.download_id].append(update.sampled_at)
        for download_id, times in by_download.items():
            gaps = [b - a for a, b in zip(times, times[1:], strict=False)]
            assert min(gaps) >= interval - 1e-9, (download_id, min(gaps))
            assert len(times) <= 3.0 / interval + 2
            assert len(times) >= 3.0 / interval * 0.9  # changing all the time
        assert all(not c for c in changed.values()), "a change never went out"
        assert fake.waiting == []
        assert sent == []  # every update went through the check
