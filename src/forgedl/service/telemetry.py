"""Live telemetry of the downloads the service runs.

:class:`TelemetryCollector` holds what the progress callbacks report: each
running download's bytes, percentage and speed, and each of its chunks. It
feeds the event stream (:mod:`forgedl.service.stream`): the service builds its
``progress`` updates from it (at most one per download per interval, with the
chunks that changed), and lays it over the database's records in a
``snapshot``, so a subscriber sees the live numbers of a running download
rather than the last ones saved.

Architecture:
    DownloadManager --progress callbacks--> DownloadService
                                               |
                                      TelemetryCollector (live numbers)
                                               |
                                      ProgressCoalescer (one update an interval)
                                               |
                                      EventStream --> subscribers (IPC socket)
"""

import threading
import time
from collections import deque
from dataclasses import dataclass, field
from itertools import pairwise
from pathlib import Path

# A download's speed is the bytes it gained over the last SPEED_WINDOW seconds
# of its reports, divided by the time they took. A download in chunks reports
# after each block any of its chunks writes, often several within a
# millisecond, so the rate between two reports says nothing of its speed.
# A download that has reported nothing for SPEED_WINDOW has no speed: its
# bytes have stopped, as from a server that holds the connection and sends
# nothing, and a stall sends no report that would measure it again.
SPEED_WINDOW = 1.0
# One whose bytes come in bursts further apart than SPEED_WINDOW (a server that
# sends 16 KiB every 2 s) keeps its speed for this many times the longest wait
# between the reports its speed spans, so it has a speed between two bursts.
# A stall is not such a wait: a download that had a speed, measured over two
# reports or more, and lost it after reporting nothing for its stall time
# (TelemetryCollector._stall_after) has stalled, and its next report starts
# its measurement again, as its first does. So the stall's seconds are not in
# the speed of the bytes after it, and those bytes, as 256 KiB after a stall
# of 6 s, are not a burst whose speed is kept for twice that. A wait comes
# again where a stall does not: a burst shorter than SPEED_WINDOW, between a
# wait and one at most this many times as long, is one of bursts, as 128 KiB
# read in two reports every 2 s, and the wait after it is no stall
# (TelemetryCollector._stalled).
SPEED_STALL_FACTOR = 2.0
# The shortest time a speed is measured over: the bytes of a download's first
# reports, a few milliseconds apart, count as gained over this long, so its
# speed is set from its first bytes and never far above what arrives.
SPEED_MIN_SPAN = 0.1
# A report closer than this to the last one kept is not kept: within the
# window it adds nothing to the speed.
SPEED_SAMPLE_GAP = 0.05


@dataclass
class ChunkTelemetry:
    """Telemetry data for a single download chunk."""
    id: int
    start_byte: int
    end_byte: int
    downloaded_bytes: int = 0
    status: str = "pending"
    retries: int = 0
    error: str | None = None
    progress: float = 0.0


@dataclass
class DownloadTelemetry:
    """Telemetry data for a download."""
    id: int
    url: str
    output_path: str
    status: str
    downloaded_bytes: int = 0
    total_bytes: int | None = None
    error: str | None = None
    progress: float = 0.0
    speed_bytes_per_sec: float = 0.0
    chunks: list[ChunkTelemetry] = field(default_factory=list)
    timestamp: float = 0.0

    @property
    def remaining_bytes(self) -> int | None:
        if self.total_bytes is None:
            return None
        return max(0, self.total_bytes - self.downloaded_bytes)

    @property
    def filename(self) -> str:
        return Path(self.output_path).name


class TelemetryCollector:
    """Collects live telemetry from downloads.

    This component runs in the download manager's context and collects
    telemetry data directly from download progress callbacks.
    """

    def __init__(self):
        self._downloads: dict[int, DownloadTelemetry] = {}
        self._chunks: dict[tuple[int, int], ChunkTelemetry] = {}  # (download_id, chunk_id) -> telemetry
        # download_id -> the (time, bytes) of its reports its speed is measured
        # over, oldest first
        self._samples: dict[int, deque[tuple[float, int]]] = {}
        # download_id -> the time of the first report of its current burst
        # (its reports since it last reported nothing for SPEED_WINDOW), and
        # how long it reported nothing before it (None: its first burst)
        self._bursts: dict[int, tuple[float, float | None]] = {}
        self._lock = threading.Lock()

    def update_chunk(
        self,
        download_id: int,
        chunk_id: int,
        start_byte: int,
        end_byte: int,
        downloaded_bytes: int,
        status: str,
        retries: int = 0,
        error: str | None = None,
    ) -> ChunkTelemetry:
        """Update telemetry for a chunk; return the chunk's telemetry."""
        chunk_key = (download_id, chunk_id)

        chunk = ChunkTelemetry(
            id=chunk_id,
            start_byte=start_byte,
            end_byte=end_byte,
            downloaded_bytes=downloaded_bytes,
            status=status,
            retries=retries,
            error=error,
            progress=self._calculate_chunk_progress(start_byte, end_byte, downloaded_bytes),
        )

        with self._lock:
            self._chunks[chunk_key] = chunk
            self._sync_download_chunks(download_id)
        return chunk

    def update_download(
        self,
        download_id: int,
        url: str,
        output_path: str,
        status: str,
        downloaded_bytes: int,
        total_bytes: int | None,
        error: str | None = None,
    ) -> DownloadTelemetry:
        """Update telemetry for a download; return the download's telemetry.

        Its speed is measured over its last reports (:data:`SPEED_WINDOW`).
        """
        now = time.monotonic()

        with self._lock:
            speed = self._measure_speed(download_id, downloaded_bytes, now)

        download = DownloadTelemetry(
            id=download_id,
            url=url,
            output_path=output_path,
            status=status,
            downloaded_bytes=downloaded_bytes,
            total_bytes=total_bytes,
            error=error,
            progress=self._calculate_download_progress(downloaded_bytes, total_bytes),
            speed_bytes_per_sec=speed,
            chunks=[],
            timestamp=now,
        )

        with self._lock:
            # A download in chunks reports after each block a chunk writes:
            # its chunk list, which update_chunk keeps, is carried over rather
            # than gathered from every chunk again.
            previous = self._downloads.get(download_id)
            self._downloads[download_id] = download
            if previous is not None:
                download.chunks = previous.chunks
            else:
                self._sync_download_chunks(download_id)

        return download

    def track(
        self,
        download_id: int,
        url: str,
        output_path: str,
        status: str,
        downloaded_bytes: int,
        total_bytes: int | None,
    ) -> None:
        """Start a download's telemetry from its record, unless it has some.

        For a download whose chunks report before it does; its speed is
        measured from its own reports (:meth:`update_download`).
        """
        with self._lock:
            if download_id in self._downloads:
                return
            self._downloads[download_id] = DownloadTelemetry(
                id=download_id,
                url=url,
                output_path=output_path,
                status=status,
                downloaded_bytes=downloaded_bytes,
                total_bytes=total_bytes,
                progress=self._calculate_download_progress(
                    downloaded_bytes, total_bytes
                ),
                timestamp=time.monotonic(),
            )
            self._sync_download_chunks(download_id)

    def get(self, download_id: int) -> DownloadTelemetry | None:
        """The download's telemetry, or ``None`` when it has none.

        One that has reported nothing for :data:`SPEED_WINDOW` has no speed:
        the one measured at its last report is dropped, rather than held for
        as long as its bytes stay stopped. One whose reports come further
        apart keeps it longer (:meth:`_stall_after`)."""
        with self._lock:
            download = self._downloads.get(download_id)
            if (
                download is not None
                and download.speed_bytes_per_sec
                and time.monotonic() - download.timestamp
                >= self._stall_after(download_id)
            ):
                download.speed_bytes_per_sec = 0.0
            return download

    def chunk(self, download_id: int, chunk_id: int) -> ChunkTelemetry | None:
        """One chunk's telemetry, or ``None`` when it has none."""
        with self._lock:
            return self._chunks.get((download_id, chunk_id))

    def chunks(self, download_id: int) -> dict[int, ChunkTelemetry]:
        """The telemetry of the download's chunks, by chunk id."""
        with self._lock:
            return {
                chunk_id: chunk
                for (dl_id, chunk_id), chunk in self._chunks.items()
                if dl_id == download_id
            }

    def set_status(self, download_id: int, status: str, error: str | None = None) -> None:
        """Record a download's new status; one that is not running has no speed."""
        with self._lock:
            download = self._downloads.get(download_id)
            if download is None:
                return
            download.status = status
            if error is not None:
                download.error = error
            if status != "downloading":
                download.speed_bytes_per_sec = 0.0
                self._samples.pop(download_id, None)
                self._bursts.pop(download_id, None)

    def complete_download(self, download_id: int) -> None:
        """Mark a download as complete."""
        self.set_status(download_id, "completed")
        with self._lock:
            if download_id in self._downloads:
                self._downloads[download_id].progress = 100.0

    def error_download(self, download_id: int, error: str) -> None:
        """Mark a download as failed."""
        self.set_status(download_id, "failed", error)

    def pause_download(self, download_id: int) -> None:
        """Mark a download as paused."""
        self.set_status(download_id, "paused")

    def remove_download(self, download_id: int) -> None:
        """Remove a download from telemetry."""
        with self._lock:
            self._downloads.pop(download_id, None)
            self._samples.pop(download_id, None)
            self._bursts.pop(download_id, None)
            # Also remove associated chunks
            keys_to_remove = [k for k in self._chunks.keys() if k[0] == download_id]
            for k in keys_to_remove:
                self._chunks.pop(k)

    def _measure_speed(self, download_id: int, downloaded_bytes: int, now: float) -> float:
        """The download's speed at a report of ``downloaded_bytes`` at ``now``:
        the bytes gained since its oldest report in the window, over the time
        since (at least :data:`SPEED_MIN_SPAN`). Its first report has none.
        Bytes that fall (a chunk that starts its file over) start the
        measurement again from them, and so does a report after a stall
        (:meth:`_stalled`): the speed of a stream that goes on after a stall of
        4 s read far too low for a second, the stall's seconds in it (#103).
        Call it holding the lock."""
        samples = self._samples.setdefault(download_id, deque())
        stalled = bool(samples) and self._stalled(download_id, now)
        self._note_burst(download_id, now, first=not samples)
        if samples and (downloaded_bytes < samples[-1][1] or stalled):
            samples.clear()
        if not samples or now - samples[-1][0] >= SPEED_SAMPLE_GAP:
            samples.append((now, downloaded_bytes))
        # The oldest report kept is the last one at or before the window's
        # start, so the speed spans the whole window once it has run that long.
        while len(samples) > 1 and samples[1][0] <= now - SPEED_WINDOW:
            samples.popleft()
        since, base = samples[0]
        if since >= now:
            return 0.0
        return (downloaded_bytes - base) / max(now - since, SPEED_MIN_SPAN)

    def _stalled(self, download_id: int, now: float) -> bool:
        """Whether the download, reporting at ``now``, had stalled: it had a
        speed, measured over two reports or more, and has reported nothing
        since for its stall time (:meth:`_stall_after`), so it lost that speed.
        A wait after a single report, as after the first burst of a server
        that sends 16 KiB every 2 s, is a wait between bursts. So is one that
        comes again: a burst shorter than :data:`SPEED_WINDOW` that a wait
        came before, and that waited at most :data:`SPEED_STALL_FACTOR` times
        that long since. Bytes that come 128 KiB every 2 s, read in two
        reports, lost their speed a second after each burst, and kept it
        between none (#103); a stall, as 6 s after a stream, is the first such
        wait. Call it holding the lock."""
        last = self._downloads.get(download_id)
        if (
            last is None
            or len(self._samples.get(download_id, ())) < 2
            or now - last.timestamp < self._stall_after(download_id)
        ):
            return False
        started, waited = self._bursts.get(download_id, (last.timestamp, None))
        return (
            waited is None
            or last.timestamp - started >= SPEED_WINDOW
            or now - last.timestamp > SPEED_STALL_FACTOR * waited
        )

    def _note_burst(self, download_id: int, now: float, first: bool) -> None:
        """Note a report at ``now``: one after the download reported nothing
        for :data:`SPEED_WINDOW` starts a burst, after that wait; its
        ``first`` report, or its first since it stopped, starts one after
        none. Call it holding the lock, after :meth:`_stalled`."""
        last = self._downloads.get(download_id)
        if first or last is None:
            self._bursts[download_id] = (now, None)
        elif now - last.timestamp >= SPEED_WINDOW:
            self._bursts[download_id] = (now, now - last.timestamp)

    def _stall_after(self, download_id: int) -> float:
        """How long the download may report nothing before it has no speed:
        :data:`SPEED_WINDOW`, or :data:`SPEED_STALL_FACTOR` times the longest
        wait between the reports its speed spans when that is longer, as for
        bytes that come in bursts seconds apart. A stall is no such wait: the
        reports before it are dropped (:meth:`_measure_speed`), so a stream
        that stalls again within a second of a stall ending has no speed a
        second after its last bytes (#103). Call it holding the lock."""
        samples = self._samples.get(download_id, ())
        waits = (later[0] - earlier[0] for earlier, later in pairwise(samples))
        return max(SPEED_WINDOW, SPEED_STALL_FACTOR * max(waits, default=0.0))

    def _calculate_chunk_progress(
        self,
        start_byte: int,
        end_byte: int,
        downloaded_bytes: int,
    ) -> float:
        """Calculate chunk progress percentage."""
        size = end_byte - start_byte
        if size <= 0:
            return 0.0
        return min(100.0, (downloaded_bytes / size) * 100.0)

    def _calculate_download_progress(
        self,
        downloaded_bytes: int,
        total_bytes: int | None,
    ) -> float:
        """Calculate download progress percentage."""
        if total_bytes is None or total_bytes <= 0:
            return 0.0
        return min(100.0, (downloaded_bytes / total_bytes) * 100.0)

    def _sync_download_chunks(self, download_id: int) -> None:
        """Sync a download's chunk list from the chunk registry."""
        if download_id not in self._downloads:
            return

        chunks = [
            chunk for (dl_id, _), chunk in self._chunks.items()
            if dl_id == download_id
        ]
        chunks.sort(key=lambda c: c.id)

        self._downloads[download_id].chunks = chunks
