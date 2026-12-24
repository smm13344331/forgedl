"""Progress tracking infrastructure for Forge-DL."""

import logging
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class DownloadProgress:
    """Immutable snapshot of download progress."""

    download_id: int
    url: str
    filename: str
    downloaded_bytes: int
    total_bytes: int | None
    status: str
    percentage: float
    speed_bytes_per_sec: float

    def __post_init__(self) -> None:
        """Validate progress values."""
        if self.downloaded_bytes < 0:
            raise ValueError("downloaded_bytes cannot be negative")
        if self.total_bytes is not None and self.total_bytes < 0:
            raise ValueError("total_bytes cannot be negative")
        if self.downloaded_bytes > 0 and self.total_bytes is not None:
            if self.downloaded_bytes > self.total_bytes:
                raise ValueError("downloaded_bytes cannot exceed total_bytes")


@dataclass(frozen=True)
class ChunkProgress:
    """Immutable snapshot of chunk progress."""

    chunk_id: int
    start_byte: int
    end_byte: int
    downloaded_bytes: int
    status: str
    retries: int
    error: str | None
    percentage: float

    def __post_init__(self) -> None:
        """Validate chunk progress values."""
        if self.start_byte < 0:
            raise ValueError("start_byte cannot be negative")
        if self.end_byte < self.start_byte:
            raise ValueError("end_byte must be >= start_byte")
        if self.downloaded_bytes < 0:
            raise ValueError("downloaded_bytes cannot be negative")
        if self.retries < 0:
            raise ValueError("retries cannot be negative")
        chunk_size = self.end_byte - self.start_byte
        if self.downloaded_bytes > chunk_size:
            raise ValueError("downloaded_bytes cannot exceed chunk size")


class ProgressCallbacks:
    """Callbacks for progress notifications.

    A callback that raises does not stop the download that called it: its
    error is logged with its traceback, and the download goes on.
    """

    def __init__(
        self,
        on_download_progress: Callable[[DownloadProgress], None] | None = None,
        on_download_complete: Callable[[int], None] | None = None,
        on_download_error: Callable[[int, str], None] | None = None,
        on_chunk_progress: Callable[[int, ChunkProgress], None] | None = None,
    ) -> None:
        self._on_download_progress = on_download_progress
        self._on_download_complete = on_download_complete
        self._on_download_error = on_download_error
        self._on_chunk_progress = on_chunk_progress

    def on_download_progress(self, progress: DownloadProgress) -> None:
        """Called when download progress updates."""
        if self._on_download_progress is not None:
            try:
                self._on_download_progress(progress)
            except Exception:
                logger.exception(
                    "The progress callback failed for download %s",
                    progress.download_id,
                )

    def on_download_complete(self, download_id: int) -> None:
        """Called when download completes."""
        if self._on_download_complete is not None:
            try:
                self._on_download_complete(download_id)
            except Exception:
                logger.exception(
                    "The completion callback failed for download %s", download_id
                )

    def on_download_error(self, download_id: int, error: str) -> None:
        """Called when download errors."""
        if self._on_download_error is not None:
            try:
                self._on_download_error(download_id, error)
            except Exception:
                logger.exception(
                    "The error callback failed for download %s", download_id
                )

    def on_chunk_progress(self, download_id: int, progress: ChunkProgress) -> None:
        """Called when chunk progress updates."""
        if self._on_chunk_progress is not None:
            try:
                self._on_chunk_progress(download_id, progress)
            except Exception:
                logger.exception(
                    "The chunk progress callback failed for download %s, chunk %s",
                    download_id,
                    progress.chunk_id,
                )


class SpeedCalculator:
    """Calculates smoothed download speed using a rolling window."""

    def __init__(self, window_size: int = 50, alpha: float = 0.3):
        """
        Initialize speed calculator.

        Args:
            window_size: Number of measurements to keep for speed calculation.
            alpha: Smoothing factor for exponential moving average (0 < alpha < 1).
        """
        self._window_size = window_size
        self._alpha = alpha
        self._history: dict[int, deque[tuple[float, int]]] = {}  # download_id -> deque of (time, bytes)
        self._last_speed: dict[int, float] = {}

    def record(self, download_id: int, downloaded_bytes: int) -> float:
        """
        Record a measurement and return the current smoothed speed.

        Uses exponential moving average for responsive but stable readings.

        Args:
            download_id: The download identifier.
            downloaded_bytes: Current total downloaded bytes.

        Returns:
            Smoothed speed in bytes/sec.
        """
        now = time.monotonic()

        if download_id not in self._history:
            self._history[download_id] = deque(maxlen=self._window_size)

        history = self._history[download_id]

        if not history:
            speed = 0.0
        else:
            # Get the last recorded value
            last_time, last_bytes = history[-1]

            # Calculate time delta
            time_delta = now - last_time

            if time_delta > 0:
                bytes_delta = downloaded_bytes - last_bytes
                # Only count positive deltas (actual downloads)
                instant_speed = max(0.0, bytes_delta) / time_delta

                # Apply exponential moving average for smoothness
                last_smoothed = self._last_speed.get(download_id, instant_speed)
                smoothed = self._alpha * instant_speed + (1 - self._alpha) * last_smoothed
                self._last_speed[download_id] = smoothed
                speed = smoothed
            else:
                speed = 0.0

        # Store current measurement
        history.append((now, downloaded_bytes))

        return speed


class ProgressTracker:
    """Tracks download and chunk progress."""

    def __init__(self, callbacks: ProgressCallbacks | None = None) -> None:
        self._callbacks = callbacks or ProgressCallbacks()
        self._downloads: dict[int, dict] = {}
        self._chunks: dict[int, dict] = {}
        self._start_times: dict[int, float] = {}
        self._last_updates: dict[int, float] = {}
        self._speed_calculator = SpeedCalculator()

    def start(self) -> None:
        """Start tracking."""
        pass  # No-op for now, but could initialize timing

    def update_download(
        self,
        download_id: int,
        url: str,
        filename: str,
        downloaded_bytes: int,
        total_bytes: int | None,
        status: str,
    ) -> None:
        """Update download progress with rolling window speed calculation."""
        now = time.monotonic()

        # Store or update download state
        if download_id not in self._downloads:
            self._downloads[download_id] = {
                "url": url,
                "filename": filename,
                "downloaded_bytes": downloaded_bytes,
                "total_bytes": total_bytes,
                "status": status,
            }
            self._start_times[download_id] = now
        else:
            self._downloads[download_id]["downloaded_bytes"] = downloaded_bytes
            self._downloads[download_id]["total_bytes"] = total_bytes
            self._downloads[download_id]["status"] = status

        self._last_updates[download_id] = now

        # Calculate percentage
        download_state = self._downloads[download_id]
        if download_state["total_bytes"] is not None and download_state["total_bytes"] > 0:
            percentage = (download_state["downloaded_bytes"] / download_state["total_bytes"]) * 100.0
        else:
            percentage = 0.0

        # Calculate smoothed speed using rolling window
        speed = self._speed_calculator.record(download_id, downloaded_bytes)

        # Create progress snapshot
        progress = DownloadProgress(
            download_id=download_id,
            url=url,
            filename=filename,
            downloaded_bytes=downloaded_bytes,
            total_bytes=total_bytes,
            status=status,
            percentage=percentage,
            speed_bytes_per_sec=speed,
        )

        # Dispatch callback
        self._callbacks.on_download_progress(progress)

    def update_chunk(
        self,
        download_id: int,
        chunk_id: int,
        start_byte: int,
        end_byte: int,
        downloaded_bytes: int,
        status: str,
        retries: int,
        error: str | None,
    ) -> None:
        """Update chunk progress."""
        # Calculate percentage
        chunk_size = end_byte - start_byte
        if chunk_size > 0:
            percentage = (downloaded_bytes / chunk_size) * 100.0
        else:
            percentage = 0.0

        # Create chunk progress snapshot
        chunk_progress = ChunkProgress(
            chunk_id=chunk_id,
            start_byte=start_byte,
            end_byte=end_byte,
            downloaded_bytes=downloaded_bytes,
            status=status,
            retries=retries,
            error=error,
            percentage=percentage,
        )

        # Dispatch callback
        self._callbacks.on_chunk_progress(download_id, chunk_progress)

    def complete(self, download_id: int) -> None:
        """Mark download as complete."""
        self._callbacks.on_download_complete(download_id)

    def error(self, download_id: int, error_message: str) -> None:
        """Mark download as errored."""
        self._callbacks.on_download_error(download_id, error_message)
