"""Immutable download state + thread-safe pub/sub bus.

The command interface and the dashboard renderer must both see a consistent
view of the downloads without ever mutating shared objects. This module
provides:

- :class:`AppSnapshot` -- an **immutable** point-in-time view of all
  downloads. Nothing in here changes once built; rendering and commands both
  receive references to a snapshot and read from it.
- :class:`AppSnapshotBuilder` -- a single-writer helper that produces new
  snapshots from IPC/telemetry updates.
- :class:`AppState` -- the process-owned state. It holds the current
  :class:`AppSnapshot` under a lock and notifies subscribers whenever a new
  snapshot is published. Producers never touch the renderer; the renderer
  never touches IPC/telemetry.

The command-input UI state (buffer, history, cursor) lives in
:mod:`forgedl.interactive.command_interface`; it is intentionally kept
separate from this dashboard state.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Optional


# ---------------------------------------------------------------------------
# Immutable snapshot
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class DownloadView:
    """Immutable snapshot of a single download."""

    id: int
    url: str
    output_path: str
    status: str
    downloaded_bytes: int
    total_bytes: Optional[int]
    error: Optional[str]
    progress: float
    speed_bytes_per_sec: float = 0.0
    created_at: float = field(default=0.0)
    updated_at: float = field(default=0.0)
    chunks: tuple[ChunkView, ...] = ()

    @property
    def filename(self) -> str:
        return self.output_path.rsplit("/", 1)[-1] if self.output_path else ""

    @property
    def remaining_bytes(self) -> Optional[int]:
        if self.total_bytes is None:
            return None
        return max(0, self.total_bytes - self.downloaded_bytes)


@dataclass(frozen=True)
class ChunkView:
    """Immutable snapshot of a single download chunk."""

    id: int
    start_byte: int
    end_byte: int
    downloaded_bytes: int
    status: str
    retries: int = 0
    error: Optional[str] = None


@dataclass(frozen=True)
class ConnectionStatus:
    """Service/telemetry connectivity snapshot."""

    service_connected: bool = False
    telemetry_connected: bool = False
    last_error: Optional[str] = None


@dataclass(frozen=True)
class AppSnapshot:
    """Immutable, thread-safe snapshot of the entire dashboard state.

    Rendering and command handling both operate on a reference to an
    :class:`AppSnapshot`. Because it is immutable, a snapshot can be read from
    any thread without locking, and no reader can observe a partially-updated
    download.
    """

    downloads: tuple[DownloadView, ...] = ()
    connection: ConnectionStatus = field(default_factory=ConnectionStatus)

    def download(self, download_id: int) -> Optional[DownloadView]:
        for dl in self.downloads:
            if dl.id == download_id:
                return dl
        return None

    @property
    def download_count(self) -> int:
        return len(self.downloads)


# ---------------------------------------------------------------------------
# Builder (single writer of snapshots)
# ---------------------------------------------------------------------------
class AppSnapshotBuilder:
    """Builds new :class:`AppSnapshot` instances from raw update dicts.

    The builder merges ``list``/``telemetry`` update payloads into a fresh
    ``AppSnapshot``. It is intentionally pure with respect to global state: it
    returns a new snapshot and lets :class:`AppState` decide when to publish it.
    """

    @staticmethod
    def from_list_payload(payload: dict) -> AppSnapshot:
        """Build a snapshot from an ``LIST_DOWNLOADS`` response payload."""
        downloads = _downloads_from_dicts(payload.get("downloads", []))
        return AppSnapshot(downloads=downloads)

    @staticmethod
    def from_telemetry_payload(payload: dict) -> AppSnapshot:
        """Build a snapshot from a telemetry ``snapshot`` payload."""
        downloads = _downloads_from_dicts(payload.get("downloads", []))
        return AppSnapshot(downloads=downloads)

    @staticmethod
    def from_downloads_dicts(downloads: list[dict]) -> AppSnapshot:
        """Build a snapshot directly from a list of download dicts."""
        return AppSnapshot(downloads=_downloads_from_dicts(downloads))


def _downloads_from_dicts(downloads: list[dict]) -> tuple[DownloadView, ...]:
    views: list[DownloadView] = []
    for dl in downloads:
        chunk_dicts = dl.get("chunks", []) or []
        chunks: list[ChunkView] = []
        for c in chunk_dicts:
            chunks.append(
                ChunkView(
                    id=c.get("id", 0),
                    start_byte=c.get("start_byte", 0),
                    end_byte=c.get("end_byte", 0),
                    downloaded_bytes=c.get("downloaded_bytes", 0),
                    status=c.get("status", "pending"),
                    retries=c.get("retries", 0),
                    error=c.get("error"),
                )
            )
        views.append(
            DownloadView(
                id=dl.get("id", 0),
                url=dl.get("url", ""),
                output_path=dl.get("output_path", ""),
                status=dl.get("status", "pending"),
                downloaded_bytes=dl.get("downloaded_bytes", 0),
                total_bytes=dl.get("total_bytes"),
                error=dl.get("error"),
                progress=dl.get("progress", 0.0),
                speed_bytes_per_sec=dl.get("speed_bytes_per_sec", 0.0),
                created_at=dl.get("created_at", 0.0),
                updated_at=dl.get("updated_at", 0.0),
                chunks=tuple(chunks),
            )
        )
    return tuple(views)


# ---------------------------------------------------------------------------
# Command feedback (formatted output produced by the command interface)
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class CommandFeedback:
    """A single formatted line of command output.

    ``style`` is a Rich style string (e.g. ``"green"``) or ``None``.
    """

    text: str
    style: Optional[str] = None


# ---------------------------------------------------------------------------
# AppState -- the owner of the current snapshot + pub/sub bus
# ---------------------------------------------------------------------------
class AppState:
    """Process-owned current snapshot + thread-safe subscriber bus.

    A producer (IPC/telemetry) calls :meth:`publish` with a new snapshot; the
    renderer subscribes via :meth:`subscribe` and gets a callback with the new
    snapshot. The renderer never calls into IPC. Commands and rendering both
    read :meth:`snapshot`.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._snapshot: AppSnapshot = AppSnapshot()
        self._subscribers: list[Callable[[AppSnapshot], None]] = []
        self._next_seq = 0

    # -- readers ---------------------------------------------------------
    @property
    def snapshot(self) -> AppSnapshot:
        """Return the current immutable snapshot."""
        with self._lock:
            return self._snapshot

    def subscribe(self, callback: Callable[[AppSnapshot], None]) -> None:
        """Register a render callback invoked on every new snapshot."""
        with self._lock:
            self._subscribers.append(callback)
            # Deliver the latest snapshot immediately so the first render is
            # up to date even before the next producer update.
            last = self._snapshot
        callback(last)

    def unsubscribe(self, callback: Callable[[AppSnapshot], None]) -> None:
        with self._lock:
            if callback in self._subscribers:
                self._subscribers.remove(callback)

    # -- producers -------------------------------------------------------
    def publish(self, snapshot: AppSnapshot) -> AppSnapshot:
        """Publish a new snapshot and notify all subscribers.

        Returns the snapshot that was stored (may be the same object).
        """
        with self._lock:
            self._snapshot = snapshot
            self._next_seq += 1
            subscribers = list(self._subscribers)
        for cb in subscribers:
            try:
                cb(snapshot)
            except Exception:
                # A bad subscriber must never break the producer.
                pass
        return snapshot

    def set_connection(self, *, service_connected: bool,
                       telemetry_connected: bool,
                       last_error: Optional[str] = None) -> None:
        """Publish a snapshot that only changes the connection status."""
        with self._lock:
            current = self._snapshot
            new = AppSnapshot(
                downloads=current.downloads,
                connection=ConnectionStatus(
                    service_connected=service_connected,
                    telemetry_connected=telemetry_connected,
                    last_error=last_error,
                ),
            )
            self._snapshot = new
            subscribers = list(self._subscribers)
        for cb in subscribers:
            try:
                cb(new)
            except Exception:
                pass
