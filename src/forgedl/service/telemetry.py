"""Dedicated telemetry server for live download progress streaming.

This module provides a separate Unix domain socket for real-time telemetry
that is completely independent from the IPC command channel.

Architecture:
    Background Service
           |
       DownloadManager
           |
       TelemetryCollector <-- Live data from downloads
           |
       TelemetryServer    <-- Unix socket server
           |
       Interactive app    <-- Dedicated telemetry client

Its frames are the IPC socket's frames (:mod:`forgedl.service.framing`).
"""

import asyncio
import os
import socket
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

from .client import open_unix_socket
from .framing import (
    FrameError,
    FrameTimeout,
    decode_payload,
    encode_frame,
    read_frame,
)

# Message types for telemetry protocol
TELEMETRY_TYPE_SNAPSHOT = 1
TELEMETRY_TYPE_UPDATE = 2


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

    def to_dict(self) -> dict:
        result = {
            "id": self.id,
            "start_byte": self.start_byte,
            "end_byte": self.end_byte,
            "downloaded_bytes": self.downloaded_bytes,
            "status": self.status,
            "retries": self.retries,
            "error": self.error,
            "progress": self.progress,
        }
        return result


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

    def to_dict(self) -> dict:
        result = {
            "id": self.id,
            "url": self.url,
            "output_path": self.output_path,
            "status": self.status,
            "downloaded_bytes": self.downloaded_bytes,
            "total_bytes": self.total_bytes,
            "error": self.error,
            "progress": self.progress,
            "speed_bytes_per_sec": self.speed_bytes_per_sec,
            "chunks": [c.to_dict() for c in self.chunks],
            "timestamp": self.timestamp,
        }
        if self.remaining_bytes is not None:
            result["remaining_bytes"] = self.remaining_bytes
        return result


@dataclass
class TelemetrySnapshot:
    """Complete snapshot of all download telemetry."""
    downloads: list[DownloadTelemetry] = field(default_factory=list)
    timestamp: float = 0.0

    def to_dict(self) -> dict:
        return {
            "downloads": [d.to_dict() for d in self.downloads],
            "timestamp": self.timestamp,
        }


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
    ) -> None:
        """Update telemetry for a chunk."""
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

    def update_download(
        self,
        download_id: int,
        url: str,
        output_path: str,
        status: str,
        downloaded_bytes: int,
        total_bytes: int | None,
        error: str | None = None,
    ) -> float:
        """
        Update telemetry for a download.

        Returns:
            Calculated speed in bytes/sec.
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

        return speed

    def add_download(
        self,
        download_id: int,
        url: str,
        output_path: str,
    ) -> None:
        """Register a new download for telemetry."""
        with self._lock:
            if download_id not in self._downloads:
                self._downloads[download_id] = DownloadTelemetry(
                    id=download_id,
                    url=url,
                    output_path=output_path,
                    status="pending",
                    downloaded_bytes=0,
                    total_bytes=None,
                    error=None,
                    progress=0.0,
                    speed_bytes_per_sec=0.0,
                )

    def complete_download(self, download_id: int) -> None:
        """Mark a download as complete."""
        with self._lock:
            if download_id in self._downloads:
                self._downloads[download_id].status = "completed"
                self._downloads[download_id].progress = 100.0

    def error_download(self, download_id: int, error: str) -> None:
        """Mark a download as failed."""
        with self._lock:
            if download_id in self._downloads:
                self._downloads[download_id].status = "failed"
                self._downloads[download_id].error = error

    def pause_download(self, download_id: int) -> None:
        """Mark a download as paused."""
        with self._lock:
            if download_id in self._downloads:
                self._downloads[download_id].status = "paused"

    def remove_download(self, download_id: int) -> None:
        """Remove a download from telemetry."""
        with self._lock:
            self._downloads.pop(download_id, None)
            # Also remove associated chunks
            keys_to_remove = [k for k in self._chunks.keys() if k[0] == download_id]
            for k in keys_to_remove:
                self._chunks.pop(k)

    def get_snapshot(self) -> TelemetrySnapshot:
        """Get a snapshot of all current telemetry."""
        with self._lock:
            downloads = list(self._downloads.values())
            # Ensure chunks are synced
            for dl in downloads:
                self._sync_download_chunks(dl.id)
            return TelemetrySnapshot(
                downloads=downloads,
                timestamp=time.monotonic(),
            )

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


class TelemetryServer:
    """Unix domain socket server for telemetry streaming."""

    def __init__(
        self,
        socket_path: Path,
        collector: TelemetryCollector,
        update_interval: float = 1.0,
    ):
        """
        Initialize telemetry server.

        Args:
            socket_path: Path to the Unix domain socket.
            collector: TelemetryCollector instance for live data.
            update_interval: Seconds between periodic snapshots.
        """
        self.socket_path = socket_path
        self.collector = collector
        self.update_interval = update_interval
        self._server: asyncio.Server | None = None
        self._running = False
        self._writers: dict[int, asyncio.StreamWriter] = {}
        self._writer_lock = asyncio.Lock()
        self._next_writer_id = 0

    async def start(self) -> None:
        """Start the telemetry server."""
        if self.socket_path.exists():
            try:
                self.socket_path.unlink()
            except OSError:
                pass

        self.socket_path.parent.mkdir(parents=True, exist_ok=True)

        self._server = await asyncio.start_unix_server(
            self._handle_client,
            path=str(self.socket_path),
        )

        os.chmod(str(self.socket_path), 0o600)
        self._running = True

        print(f"[Telemetry] Server started on {self.socket_path}")

    def stop(self) -> None:
        """Stop the telemetry server."""
        self._running = False
        if self._server:
            self._server.close()
        try:
            self.socket_path.unlink()
        except OSError:
            pass

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        """Handle a telemetry client connection."""
        async with self._writer_lock:
            writer_id = self._next_writer_id
            self._next_writer_id += 1
            self._writers[writer_id] = writer

        try:
            # Send initial snapshot
            await self._send_snapshot(writer)

            # Keep connection alive and send periodic updates
            while self._running:
                try:
                    # Wait for update interval
                    await asyncio.sleep(self.update_interval)

                    # Send snapshot
                    await self._send_snapshot(writer)

                    # Check if client is still connected
                    if writer.is_closing():
                        break

                except asyncio.CancelledError:
                    break
                except Exception:
                    break

        except Exception:
            pass
        finally:
            async with self._writer_lock:
                self._writers.pop(writer_id, None)
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    async def _send_snapshot(
        self,
        writer: asyncio.StreamWriter,
    ) -> None:
        """Send telemetry snapshot to a client."""
        if writer.is_closing():
            return

        snapshot = self.collector.get_snapshot()

        frame = encode_frame(TELEMETRY_TYPE_SNAPSHOT, snapshot.to_dict())

        writer.write(frame)

        try:
            await asyncio.wait_for(
                writer.drain(),
                timeout=5.0,
            )
        except (asyncio.TimeoutError, ConnectionResetError):
            pass


class TelemetryClient:
    """Client for connecting to the telemetry server.

    This runs in the interactive app's process and connects to the dedicated
    telemetry socket for real-time telemetry updates.
    """

    def __init__(self, socket_path: Path):
        """Initialize telemetry client.

        Args:
            socket_path: Path to the telemetry Unix domain socket.
        """
        self.socket_path = socket_path
        self._socket: socket.socket | None = None
        self._connected = False
        self._lock = threading.Lock()

    def connect(self, timeout: float = 5.0) -> bool:
        """Connect to the telemetry server."""
        if not self.socket_path.exists():
            return False

        try:
            self._socket = open_unix_socket(self.socket_path, timeout)
            self._connected = True
            return True
        except OSError:
            self._connected = False
            return False

    def disconnect(self) -> None:
        """Disconnect from the telemetry server."""
        if self._socket:
            try:
                self._socket.close()
            except OSError:
                pass
            self._socket = None
        self._connected = False

    def is_connected(self) -> bool:
        """Check if connected to telemetry server."""
        return self._connected and self._socket is not None

    def read_snapshot(self, timeout: float = 1.0) -> dict | None:
        """Read a telemetry snapshot from the socket.

        Returns:
            Dictionary with telemetry data or None if read failed.
        """
        if self._socket is None:
            return None

        try:
            msg_type, payload = read_frame(self._socket, timeout)
        except FrameTimeout:
            return None  # no snapshot in time; the stream is still in step
        except (FrameError, OSError):
            self._connected = False  # closed, failed or out of step
            return None

        if msg_type != TELEMETRY_TYPE_SNAPSHOT:
            return None

        try:
            return decode_payload(payload)
        except FrameError:
            self._connected = False
            return None
