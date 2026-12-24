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
from dataclasses import dataclass, field
from pathlib import Path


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
        self._last_bytes: dict[int, int] = {}  # download_id -> last recorded bytes
        self._last_time: dict[int, float] = {}  # download_id -> last measurement time
        self._speed_cache: dict[int, float] = {}  # download_id -> cached speed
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

        The speed is a moving average of the bytes between updates.
        """
        now = time.monotonic()

        # Calculate speed from delta
        with self._lock:
            last_bytes = self._last_bytes.get(download_id, 0)
            last_time = self._last_time.get(download_id, now)

            time_delta = now - last_time
            bytes_delta = max(0, downloaded_bytes - last_bytes)

            if time_delta > 0:
                instant_speed = bytes_delta / time_delta
                # Apply exponential moving average (alpha=0.3)
                last_speed = self._speed_cache.get(download_id, instant_speed)
                alpha = 0.3
                speed = alpha * instant_speed + (1 - alpha) * last_speed
                self._speed_cache[download_id] = speed
            else:
                speed = self._speed_cache.get(download_id, 0.0)

            # Cache for next calculation
            self._last_bytes[download_id] = downloaded_bytes
            self._last_time[download_id] = now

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
            self._downloads[download_id] = download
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
        """The download's telemetry, or ``None`` when it has none."""
        with self._lock:
            return self._downloads.get(download_id)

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
                self._speed_cache.pop(download_id, None)
                self._last_time.pop(download_id, None)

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
            self._last_bytes.pop(download_id, None)
            self._last_time.pop(download_id, None)
            self._speed_cache.pop(download_id, None)
            # Also remove associated chunks
            keys_to_remove = [k for k in self._chunks.keys() if k[0] == download_id]
            for k in keys_to_remove:
                self._chunks.pop(k)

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
