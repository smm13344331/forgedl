"""Immutable download state + the app's pub/sub bus.

The command interface and the dashboard renderer must both see a consistent
view of the downloads without ever mutating shared objects. This module
provides:

- :class:`AppSnapshot` -- an **immutable** point-in-time view of all
  downloads. Nothing in here changes once built; rendering and commands both
  receive references to a snapshot and read from it.
- :class:`AppSnapshotBuilder` -- a single-writer helper that produces new
  snapshots from the service's event stream.
- :class:`AppState` -- the process-owned state. It holds the current
  :class:`AppSnapshot` and notifies subscribers whenever a new snapshot is
  published. Producers never touch the renderer; the renderer never touches
  the service.

The app runs on one asyncio loop (prompt_toolkit's), and the state is changed
only there: by the producer's stream task (:mod:`forgedl.interactive.producer`).
No thread shares it, so it needs no lock.

The command-input UI state (buffer, history, cursor) lives in
:mod:`forgedl.interactive.command_interface`; it is intentionally kept
separate from this dashboard state.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field

from ..service.events import DownloadState

logger = logging.getLogger(__name__)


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
    total_bytes: int | None
    error: str | None
    progress: float
    speed_bytes_per_sec: float = 0.0
    created_at: float = field(default=0.0)
    updated_at: float = field(default=0.0)
    chunks: tuple[ChunkView, ...] = ()

    @property
    def filename(self) -> str:
        return self.output_path.rsplit("/", 1)[-1] if self.output_path else ""

    @property
    def remaining_bytes(self) -> int | None:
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
    error: str | None = None


@dataclass(frozen=True)
class ConnectionStatus:
    """Whether the app holds a live stream from the service, and why not;
    ``service_stopping`` when the stream says a stop waits."""

    service_connected: bool = False
    last_error: str | None = None
    service_stopping: bool = False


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

    def download(self, download_id: int) -> DownloadView | None:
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
    """Builds new :class:`AppSnapshot` instances from the event stream.

    It is intentionally pure with respect to global state: it returns a new
    snapshot and lets :class:`AppState` decide when to publish it.
    """

    @staticmethod
    def from_stream(
        downloads: Iterable[DownloadState],
        connection: ConnectionStatus | None = None,
    ) -> AppSnapshot:
        """Build a snapshot from the stream's downloads (in the given order)."""
        return AppSnapshot(
            downloads=tuple(_view(d) for d in downloads),
            connection=connection or ConnectionStatus(),
        )


def _view(download: DownloadState) -> DownloadView:
    return DownloadView(
        id=download.id,
        url=download.url,
        output_path=download.output_path,
        status=download.status,
        downloaded_bytes=download.downloaded_bytes,
        total_bytes=download.total_bytes,
        error=download.error,
        progress=download.progress,
        speed_bytes_per_sec=download.speed_bytes_per_sec,
        created_at=download.created_at,
        updated_at=download.updated_at,
        chunks=tuple(
            ChunkView(
                id=c.id,
                start_byte=c.start_byte,
                end_byte=c.end_byte,
                downloaded_bytes=c.downloaded_bytes,
                status=c.status,
                retries=c.retries,
                error=c.error,
            )
            for c in download.chunks
        ),
    )


# ---------------------------------------------------------------------------
# Command feedback (formatted output produced by the command interface)
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class CommandFeedback:
    """A single formatted line of command output.

    ``style`` is a Rich style string (e.g. ``"green"``) or ``None``.
    """

    text: str
    style: str | None = None


# ---------------------------------------------------------------------------
# AppState -- the owner of the current snapshot + pub/sub bus
# ---------------------------------------------------------------------------
class AppState:
    """Process-owned current snapshot + subscriber bus, used on the app's loop.

    A producer (the service's stream) calls :meth:`publish` with a new snapshot; the
    renderer subscribes via :meth:`subscribe` and gets a callback with the new
    snapshot. The renderer never calls into IPC. Commands and rendering both
    read :meth:`snapshot`. Every call is made on the app's one loop.
    """

    def __init__(self) -> None:
        self._snapshot: AppSnapshot = AppSnapshot()
        self._subscribers: list[Callable[[AppSnapshot], None]] = []
        self._next_seq = 0

    # -- readers ---------------------------------------------------------
    @property
    def snapshot(self) -> AppSnapshot:
        """Return the current immutable snapshot."""
        return self._snapshot

    def subscribe(self, callback: Callable[[AppSnapshot], None]) -> None:
        """Register a render callback invoked on every new snapshot."""
        self._subscribers.append(callback)
        # Deliver the latest snapshot immediately so the first render is up to
        # date even before the next producer update.
        callback(self._snapshot)

    def unsubscribe(self, callback: Callable[[AppSnapshot], None]) -> None:
        if callback in self._subscribers:
            self._subscribers.remove(callback)

    # -- producers -------------------------------------------------------
    def publish(self, snapshot: AppSnapshot) -> AppSnapshot:
        """Publish a new snapshot and notify all subscribers.

        Returns the snapshot that was stored (may be the same object).
        """
        self._snapshot = snapshot
        self._next_seq += 1
        self._notify(snapshot)
        return snapshot

    def set_connection(self, *, service_connected: bool,
                       last_error: str | None = None) -> None:
        """Publish a snapshot that only changes the connection status."""
        self._snapshot = AppSnapshot(
            downloads=self._snapshot.downloads,
            connection=ConnectionStatus(
                service_connected=service_connected,
                last_error=last_error,
            ),
        )
        self._notify(self._snapshot)

    def _notify(self, snapshot: AppSnapshot) -> None:
        for cb in list(self._subscribers):
            try:
                cb(snapshot)
            except Exception:
                # A bad subscriber must never break the producer.
                logger.exception("A subscriber to the app's state failed")
