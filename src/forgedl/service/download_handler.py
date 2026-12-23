"""Download service integration with IPC and DownloadManager.

This module provides the core service functionality for handling
download operations, progress broadcasting, and state management.

Configuration Semantics:
- chunk_size, min_file_size, min_chunk_size: Apply immediately to new downloads
- max_concurrent_files, max_concurrent_chunks_per_file: Apply to new downloads
- max_http_requests, timeout: Apply immediately to new downloads
- retry_attempts, retry_backoff_base, retry_backoff_max: Apply to new downloads
- max_redirects: Apply immediately to new downloads
- bandwidth_limit: Apply to new downloads, requires service restart to affect
  existing running downloads
"""

import asyncio
import hashlib
import json
import os
import time
from collections import OrderedDict
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Optional, TypeVar

T = TypeVar("T")

from .lifecycle import ServiceLifecycle
from .ipc import IPCProtocol, IPCServer
from .telemetry import TelemetryCollector, TelemetryServer
from ..config import ConfigManager
from ..database import DownloadDatabase
from ..cli import get_database_path
from ..downloader import DownloadManager
from ..models import Download, DownloadConfig, DownloadStatus, ChunkStatus
from ..progress import ProgressCallbacks, DownloadProgress, ChunkProgress


# Event type constants
EVENT_DOWNLOAD_PROGRESS = "DOWNLOAD_PROGRESS"
EVENT_DOWNLOAD_COMPLETE = "DOWNLOAD_COMPLETE"
EVENT_DOWNLOAD_ERROR = "DOWNLOAD_ERROR"
EVENT_DOWNLOAD_PAUSED = "DOWNLOAD_PAUSED"

# Critical lifecycle events that must never be dropped
CRITICAL_EVENTS = {
    EVENT_DOWNLOAD_COMPLETE,
    EVENT_DOWNLOAD_ERROR,
    EVENT_DOWNLOAD_PAUSED,
}


class DownloadService:
    """Main service class integrating DownloadManager with IPC."""

    # Maximum queue size for event broadcasting (bounded to prevent memory issues)
    EVENT_QUEUE_MAX_SIZE = 500
    
    # Maximum queue size for lifecycle events (critical events: COMPLETE, ERROR, PAUSED)
    LIFECYCLE_QUEUE_MAX_SIZE = 10

    # Maximum number of progress events to coalesce per download
    MAX_COALESCED_EVENTS = 10

    # Bound on the reconciliation event log. Entries are evicted oldest-first
    # so a single download cannot grow the log without bound.
    MAX_EVENT_LOG_SIZE = 1000

    # How long a lifecycle put may block before we give up and reconcile
    # already-connected clients instead of stalling the download thread.
    LIFECYCLE_PUT_TIMEOUT = 5.0

    def __init__(self, lifecycle: ServiceLifecycle, config_dir: Optional[Path] = None):
        """Initialize the download service."""
        self.lifecycle = lifecycle
        self.config_dir = config_dir
        self.config_manager = ConfigManager()

        # Database connection - owned by service
        self.database: Optional[DownloadDatabase] = None

        # Download manager - owned by service, exists for lifetime
        self.download_manager: Optional[DownloadManager] = None

        # Active download tasks
        self.download_tasks: dict[int, asyncio.Task] = {}

        # IPC server reference for broadcasting
        self._ipc_server: Optional[IPCServer] = None

        # Telemetry server for dedicated real-time telemetry (separate from IPC)
        self._telemetry_collector: Optional[TelemetryCollector] = None
        self._telemetry_server: Optional[TelemetryServer] = None

        # Bounded event queue for broadcasting
        self._event_queue: "asyncio.Queue[dict]" = None
        # Separate bounded queue for lifecycle events (COMPLETE, ERROR, PAUSED)
        self._lifecycle_queue: "asyncio.Queue[dict]" = None
        self._broadcast_task: Optional[asyncio.Task] = None

        # Store last progress state per download for reconnection sync
        self._download_states: dict[int, dict] = {}

        # Track downloads with lifecycle events for recovery
        # OrderedDict lets us evict oldest entries so the log stays bounded.
        # Stores {download_id: {event, [error], timestamp}}
        self._event_log: "OrderedDict[int, dict]" = OrderedDict()

        # Timestamp of last snapshot update for consistency
        self._snapshot_timestamp: float = 0.0

        # Configuration
        self.config: Optional[DownloadConfig] = None

        # Running flag
        self.running = True

    async def initialize(self) -> None:
        """Initialize the service components.

        This method is called from main() AFTER acquiring the singleton lock.
        It acquires the exclusive database coordination lock before recovery
        to ensure no other process (like CLI flush) is modifying the database.
        """
        # Create bounded event queue
        self._event_queue = asyncio.Queue(maxsize=self.EVENT_QUEUE_MAX_SIZE)
        # Create separate bounded lifecycle event queue (smaller size, critical events)
        self._lifecycle_queue = asyncio.Queue(maxsize=self.LIFECYCLE_QUEUE_MAX_SIZE)

        # Connect to the canonical application database. The service must use
        # exactly the same database path the CLI resolves (via
        # `cli.get_database_path`) so that restarts preserve access to every
        # existing download record. Using an isolated per-runtime path would
        # make the service open an empty database after a restart, so the
        # records previously created by the CLI would become invisible.
        db_path = get_database_path()
        self.database = DownloadDatabase(db_path)
        self.database.connect()

        # Acquire exclusive database lock BEFORE recovery
        # This prevents conflicts with CLI flush and other exclusive operations
        if not self.lifecycle.acquire_database_exclusive_lock():
            raise RuntimeError(
                "Failed to acquire exclusive database lock for recovery. "
                "Another process may be holding it."
            )

        try:
            # Recover interrupted downloads from database
            recovered = []
            if self.database:
                recovered = self.database.recover_interrupted_downloads()
                for download in recovered:
                    print(f"[Service] Recovered download {download.id}")

            # Load configuration
            self.config = self.config_manager.load_config()

            # Create download manager with progress callbacks
            self.download_manager = DownloadManager(
                progress_callback=self._create_progress_callbacks(),
                database=self.database
            )

            # Configure parallel-chunk downloads from the loaded config so
            # ``DownloadManager.download`` dispatches to the chunk path and
            # produces per-chunk telemetry. This must run after the config is
            # loaded so the service respects the operator's setting.
            self._configure_download_manager()

            # Initialize telemetry collector for live updates
            self._telemetry_collector = TelemetryCollector()

            # Start event broadcaster task
            self._broadcast_task = asyncio.create_task(self._broadcast_events())
        finally:
            # Release exclusive lock after recovery and initialization
            # Normal operations will use the database directly with WAL mode
            self.lifecycle.release_database_lock()

        print(f"[Service] Initialized with {len(recovered)} recovered downloads")

    def _configure_download_manager(self) -> None:
        """Apply the loaded config to the active download manager.

        The download manager must know how many chunks may run in parallel
        before any download is scheduled, because ``DownloadManager.download``
        dispatches to the parallel-chunk path based on that setting. This keeps
        per-chunk telemetry reachable for every download the service runs.
        """
        if self.download_manager is None:
            return

        max_chunks = (
            self.config.max_concurrent_chunks_per_file
            if self.config is not None
            else DownloadConfig().max_concurrent_chunks_per_file
        )
        self.download_manager.set_max_concurrent_chunks(max_chunks)

    async def _broadcast_events(self) -> None:
        """Background task to broadcast events from both queues.

        Priority:
        1. Life events (COMPLETE, ERROR, PAUSED) - critical, must not be dropped
        2. Progress events - can be dropped if queue full
        """
        while self.running:
            try:
                # Check lifecycle queue first (priority)
                if not self._lifecycle_queue.empty():
                    event = await self._lifecycle_queue.get()
                    if self._ipc_server and event:
                        try:
                            await self._ipc_server.broadcast_event(event)
                        except Exception:
                            pass
                    self._lifecycle_queue.task_done()
                    continue

                # Then check progress queue
                event = await asyncio.wait_for(
                    self._event_queue.get(),
                    timeout=0.1
                )
                if self._ipc_server and event:
                    try:
                        await self._ipc_server.broadcast_event(event)
                    except Exception:
                        pass
                self._event_queue.task_done()
            except asyncio.CancelledError:
                break
            except asyncio.TimeoutError:
                # No progress event available, loop back to check lifecycle queue
                pass
            except Exception:
                pass

    def _create_progress_callbacks(self) -> ProgressCallbacks:
        """Create progress callbacks for broadcasting events."""
        return ProgressCallbacks(
            on_download_progress=self._enqueue_progress,
            on_download_complete=self._enqueue_complete,
            on_download_error=self._enqueue_error,
            on_chunk_progress=self._enqueue_chunk_progress,
        )

    def set_ipc_server(self, ipc_server: IPCServer) -> None:
        """Set the IPC server reference for broadcasting events."""
        self._ipc_server = ipc_server

    def _enqueue_progress(self, progress: DownloadProgress) -> None:
        """Enqueue progress event for broadcasting (sync callback)."""
        loop = asyncio.get_running_loop()
        event = {
            "event": EVENT_DOWNLOAD_PROGRESS,
            "data": {
                "download_id": progress.download_id,
                "filename": progress.filename,
                "downloaded_bytes": progress.downloaded_bytes,
                "total_bytes": progress.total_bytes,
                "status": progress.status,
                "percentage": progress.percentage,
                "speed_bytes_per_sec": progress.speed_bytes_per_sec,
            }
        }

        # Update download state for reconnection sync
        self._download_states[progress.download_id] = {
            "downloaded_bytes": progress.downloaded_bytes,
            "total_bytes": progress.total_bytes,
            "status": progress.status,
            "percentage": progress.percentage,
            "filename": progress.filename,
        }

        # Also update telemetry collector for live streaming
        if self._telemetry_collector is not None:
            loop.call_soon_threadsafe(
                lambda: self._telemetry_collector.update_download(
                    download_id=progress.download_id,
                    url=progress.url,
                    output_path=progress.filename,
                    status=progress.status,
                    downloaded_bytes=progress.downloaded_bytes,
                    total_bytes=progress.total_bytes,
                )
            )

        # Coalesce events - check if we have a recent event for this download
        def do_put():
            try:
                # Drop oldest coalesced event if queue is full
                if self._event_queue.full():
                    try:
                        self._event_queue.get_nowait()
                        self._event_queue.task_done()
                    except asyncio.QueueEmpty:
                        pass
                self._event_queue.put_nowait(event)
            except asyncio.QueueFull:
                pass  # Skip if still full

        loop.call_soon_threadsafe(do_put)

    def _enqueue_complete(self, download_id: int) -> None:
        """Enqueue completion event (sync callback).

        LIFECYCLE EVENT - state change is authoritative in the database. We
        update the database first, then try to notify connected clients. If the
        notification queue saturates, already-connected clients reconcile via
        the event log instead of the download thread stalling.
        """
        self._record_lifecycle(
            download_id=download_id,
            event=EVENT_DOWNLOAD_COMPLETE,
            data={"download_id": download_id},
            status=DownloadStatus.COMPLETED,
        )

        # Update telemetry collector
        if self._telemetry_collector is not None:
            loop = asyncio.get_running_loop()
            loop.call_soon_threadsafe(
                lambda: self._telemetry_collector.complete_download(download_id)
            )

        loop = asyncio.get_running_loop()
        loop.call_soon_threadsafe(self._notify_lifecycle, EVENT_DOWNLOAD_COMPLETE, download_id)

    def _enqueue_error(self, download_id: int, error: str) -> None:
        """Enqueue error event (sync callback).

        LIFECYCLE EVENT - state change is authoritative in the database.
        """
        self._record_lifecycle(
            download_id=download_id,
            event=EVENT_DOWNLOAD_ERROR,
            data={"download_id": download_id, "error": error},
            status=DownloadStatus.FAILED,
            extra={"error": error},
        )

        # Update telemetry collector
        if self._telemetry_collector is not None:
            loop = asyncio.get_running_loop()
            loop.call_soon_threadsafe(
                lambda: self._telemetry_collector.error_download(download_id, error)
            )

        loop = asyncio.get_running_loop()
        loop.call_soon_threadsafe(self._notify_lifecycle, EVENT_DOWNLOAD_ERROR, download_id)

    def _enqueue_pause(self, download_id: int) -> None:
        """Enqueue pause event (sync callback).

        LIFECYCLE EVENT - state change is authoritative in the database.
        """
        self._record_lifecycle(
            download_id=download_id,
            event=EVENT_DOWNLOAD_PAUSED,
            data={"download_id": download_id},
            status=DownloadStatus.PAUSED,
        )

        # Update telemetry collector
        if self._telemetry_collector is not None:
            loop = asyncio.get_running_loop()
            loop.call_soon_threadsafe(
                lambda: self._telemetry_collector.pause_download(download_id)
            )

        loop = asyncio.get_running_loop()
        loop.call_soon_threadsafe(self._notify_lifecycle, EVENT_DOWNLOAD_PAUSED, download_id)

    def _enqueue_chunk_progress(self, download_id: int, chunk_progress: ChunkProgress) -> None:
        """Enqueue chunk progress event for broadcasting."""
        loop = asyncio.get_running_loop()
        event = {
            "event": "CHUNK_PROGRESS",
            "data": {
                "download_id": download_id,
                "chunk_id": chunk_progress.chunk_id,
                "start_byte": chunk_progress.start_byte,
                "end_byte": chunk_progress.end_byte,
                "downloaded_bytes": chunk_progress.downloaded_bytes,
                "status": chunk_progress.status,
                "retries": chunk_progress.retries,
                "error": chunk_progress.error,
                "percentage": chunk_progress.percentage,
            }
        }
        
        # Also update telemetry collector for live streaming
        if self._telemetry_collector is not None:
            loop.call_soon_threadsafe(
                lambda: self._telemetry_collector.update_chunk(
                    download_id=download_id,
                    chunk_id=chunk_progress.chunk_id,
                    start_byte=chunk_progress.start_byte,
                    end_byte=chunk_progress.end_byte,
                    downloaded_bytes=chunk_progress.downloaded_bytes,
                    status=chunk_progress.status,
                    retries=chunk_progress.retries,
                    error=chunk_progress.error,
                )
            )
        
        def do_put():
            try:
                # Drop oldest coalesced event if queue is full
                if self._event_queue.full():
                    try:
                        self._event_queue.get_nowait()
                        self._event_queue.task_done()
                    except asyncio.QueueEmpty:
                        pass
                self._event_queue.put_nowait(event)
            except asyncio.QueueFull:
                pass

        loop.call_soon_threadsafe(do_put)

    def _record_lifecycle(
        self,
        download_id: int,
        event: str,
        data: dict,
        status: DownloadStatus,
        extra: Optional[dict] = None,
    ) -> None:
        """Authoritatively record a lifecycle state change.

        This runs on the event loop thread (the progress callbacks are dispatched
        there). It:

        1. Persists the new status to the database (authoritative state).
        2. Updates the in-memory last-known state used for snapshot delivery.
        3. Appends the event to a bounded, ordered reconciliation log.

        The database write happens first so a client can always reconcile from the
        database even if no live event was delivered.

        The write also takes a *shared* database coordination lock (Scope A) so
        it cannot proceed while another process holds the exclusive lock
        (flush, startup recovery), and so it is serialized with concurrent
        readers. Acquiring the shared lock is nested-safe: if this object already
        owns a lock (e.g. an exclusive lock during shutdown), we run the write
        directly instead of re-f locking the same descriptor, which would
        deadlock. The lock is released on every path.
        """
        def do_record():
            downloaded_bytes = 0
            total_bytes = None
            
            if self.database is not None:
                download = self.database.get_download(download_id)
                if download is not None:
                    download.status = status
                    if download.status == DownloadStatus.FAILED and extra:
                        download.error = extra.get("error")
                    elif download.status == DownloadStatus.COMPLETED:
                        download.error = None
                    self.database.update_download(download)

                    # Use the persisted values after database update
                    downloaded_bytes = download.downloaded_bytes
                    total_bytes = download.total_bytes

            # Refresh the in-memory last-known state (authoritative in-memory copy).
            # Use the actual downloaded_bytes from the database after it was updated.
            self._download_states[download_id] = {
                "downloaded_bytes": downloaded_bytes,
                "total_bytes": total_bytes,
                "status": status.value,
                "percentage": 0.0 if status != DownloadStatus.COMPLETED else 100.0,
            }
            if extra:
                self._download_states[download_id]["error"] = extra.get("error")

            # Persist the authoritative totals into the reconciliation log so the
            # lifecycle event (COMPLETE/PAUSED/ERROR) carries them. Without this a
            # client that missed all DOWNLOAD_PROGRESS frames -- e.g. a client
            # that connected after the download finished -- receives a COMPLETE
            # event with only ``download_id`` and no byte counts, leaving its
            # store at zero.
            log_entry = {"event": event, "timestamp": time.time()}
            if status == DownloadStatus.COMPLETED:
                if total_bytes is not None:
                    log_entry["total_bytes"] = total_bytes
                if downloaded_bytes:
                    log_entry["downloaded_bytes"] = downloaded_bytes
            log_entry.update(extra or {})
            self._event_log[download_id] = log_entry
            self._enforce_event_log_bounds()
            self._snapshot_timestamp = time.time()

        self._with_shared_lock(do_record)

    def _enforce_event_log_bounds(self) -> None:
        """Evict oldest reconciliation-log entries when the limit is exceeded."""
        while len(self._event_log) > self.MAX_EVENT_LOG_SIZE:
            self._event_log.popitem(last=False)

    def _with_shared_lock(self, func: Callable[[], T]) -> T:
        """Run a normal database operation under a shared coordination lock.

        The lifecycle coordination system (Scope A) requires that every normal
        service database operation take a *shared* lock so multiple readers can
        proceed concurrently while an exclusive operation (flush, startup
        recovery) can still make progress once those readers release.

        Acquiring the shared lock is nested-safe: if this object already holds a
        lock (shared or, defensively, an exclusive one during shutdown), we run
        the callable directly instead of re-locking the same descriptor, which
        would deadlock. The lock is always released on the success and failure
        paths.
        """
        if self.lifecycle is None:
            return func()

        # Nested acquisition guard: don't re-lock an already-locked descriptor.
        if self.lifecycle.get_database_lock_type() is not None:
            return func()

        acquired = self.lifecycle.acquire_database_shared_lock()
        try:
            return func()
        finally:
            if acquired:
                self.lifecycle.release_database_lock()

    def _notify_lifecycle(self, event: str, download_id: int) -> None:
        """Best-effort delivery of a lifecycle event to connected clients.

        Runs on the event loop thread via ``call_soon_threadsafe``. The state
        change is already authoritative in the database; this only tries to push
        the live event through the bounded lifecycle queue, which the broadcaster
        task drains. If the queue saturates we do not stall a download thread;
        instead we reconcile *already-connected* clients directly (via a fresh
        INITIAL_SYNC) so they discover the missed transition without waiting for
        a reconnect or a manual GET_DOWNLOAD.
        """
        if self._ipc_server is None:
            return

        event_data = self._event_log.get(download_id)
        if event_data is None:
            return

        event = {
            "event": event_data["event"],
            "data": {"download_id": download_id, **{
                k: v for k, v in event_data.items()
                if k not in ("event", "timestamp")
            }},
        }

        try:
            self._lifecycle_queue.put_nowait(event)
            return
        except asyncio.QueueFull:
            pass

        # The lifecycle queue is full (a slow client is likely blocking the
        # broadcaster). Do not block the download thread. Schedule the reconcile
        # on the event loop so it never starves unrelated clients.
        loop = asyncio.get_running_loop()

        async def _reconcile() -> None:
            try:
                await self._ipc_server.reconcile_connected_clients([download_id])
            except Exception:
                pass

        loop.create_task(_reconcile())

    def _reconcile_connected_clients(self, download_ids: list[int]) -> None:
        """Push missed transitions to currently connected clients.

        Called when a lifecycle event cannot enter the notification queue. Rather
        than relying on the client to reconnect, we give each connected client a
        fresh INITIAL_SYNC so it can pick up the authoritative database state.
        """
        if self._ipc_server is None:
            return
        try:
            # The IPC server exposes a broadcast-style reconcile; if it does not
            # support per-client sync, a full INITIAL_SYNC broadcast is the safe
            # fallback so no connected client shows stale state.
            reconcile = getattr(self._ipc_server, "reconcile_connected_clients", None)
            if callable(reconcile):
                reconcile(download_ids)
        except Exception:
            pass

    async def get_snapshot_async(self) -> dict:
        """Get current state snapshot for reconnection sync (async version).

        This method runs database operations in an executor to avoid
        blocking the event loop.
        """
        if not self.database:
            return {"downloads": [], "active": {}, "timestamp": 0.0, "dirty_downloads": {}}

        loop = asyncio.get_running_loop()

        def _read_snapshots():
            downloads = self.database.list_downloads()
            download_list = [self._download_to_dict(d) for d in downloads]
            return {
                "downloads": download_list,
                "active": dict((did, state) for did, state in self._download_states.items()
                              if did in self.download_tasks),
                "timestamp": self._snapshot_timestamp,
                "dirty_downloads": dict(self._event_log)
            }

        return await loop.run_in_executor(None, _read_snapshots)

    def get_snapshot(self, client_id: int = 0) -> dict:
        """Get current state snapshot for reconnection sync.

        This is the synchronous version used by IPC state provider.
        For async contexts, use get_snapshot_async().
        """
        if not self.database:
            return {"downloads": [], "active": {}, "timestamp": 0.0, "dirty_downloads": {}}

        downloads = self.database.list_downloads()
        download_list = [self._download_to_dict(d) for d in downloads]

        return {
            "downloads": download_list,
            "active": dict((did, state) for did, state in self._download_states.items()
                          if did in self.download_tasks),
            "timestamp": self._snapshot_timestamp,
            "dirty_downloads": dict(self._event_log)
        }

    def health(self, params: dict) -> dict:
        """Handle HEALTH request."""
        return {
            "running": self.running,
            "pid": os.getpid(),
            "lock_fd": self.lifecycle.get_lock_fd() is not None,
            "active_downloads": len(self.download_tasks),
        }

    def list_downloads(self, params: dict) -> dict:
        """Handle LIST_DOWNLOADS request."""
        if not self.database:
            return {"downloads": []}

        def do_list():
            downloads = self.database.list_downloads()
            if params.get("statuses"):
                statuses = [DownloadStatus(s) for s in params["statuses"]]
                downloads = [d for d in downloads if d.status in statuses]
            return {"downloads": [self._download_to_dict(d) for d in downloads]}

        # In-service reads must use the shared coordination lock so a CLI flush
        # (exclusive) or another reader sees a consistent snapshot.
        return self._with_shared_lock(do_list)

    def _download_to_dict(self, download: Download) -> dict:
        """Convert a Download to dictionary for IPC response."""
        chunks_data = []
        for chunk in download.chunks:
            chunks_data.append({
                "id": chunk.id,
                "start_byte": chunk.start_byte,
                "end_byte": chunk.end_byte,
                "downloaded_bytes": chunk.downloaded_bytes,
                "status": chunk.status.value,
                "retries": chunk.retries,
                "error": chunk.error,
                "progress": chunk.progress,
            })
        
        result = {
            "id": download.id,
            "url": download.url,
            "output_path": str(download.output_path),
            "status": download.status.value,
            "downloaded_bytes": download.downloaded_bytes,
            "total_bytes": download.total_bytes,
            "error": download.error,
            "progress": download.progress,
            "created_at": download.created_at,
            "updated_at": download.updated_at,
            # Chunks information for detailed progress tracking
            "chunks": chunks_data,
            # Verification fields
            "actual_size": download.actual_size,
            "verified_size": download.verified_size,
            "sha256": download.sha256,
            "expected_sha256": download.expected_sha256,
            "verified_at": download.verified_at,
            "verification_error": download.verification_error,
        }
        return result

    def get_download(self, params: dict) -> dict:
        """Handle GET_DOWNLOAD request."""
        download_id = params.get("download_id")
        if download_id is None:
            return {"error": {"code": 400, "message": "Missing download_id parameter"}}

        if not self.database:
            return {"error": {"code": 500, "message": "Database not initialized"}}

        download = self.database.get_download(download_id)
        if download is None:
            return {"error": {"code": 404, "message": f"Download {download_id} not found"}}

        return {"download": self._download_to_dict(download)}

    def add_download(self, params: dict) -> dict:
        """Handle ADD_DOWNLOAD request.

        Creates and schedules a new download as a background task.
        Returns immediately without waiting for completion.
        """
        url = params.get("url")
        if not url:
            return {"error": {"code": 400, "message": "Missing URL"}}

        output_path = Path(params.get("output_path", ""))
        if not output_path:
            from ..cli import filename_from_url
            output_path = Path(filename_from_url(url))

        from ..cli import get_next_download_id

        if not self.database:
            return {"error": {"code": 500, "message": "Database not initialized"}}

        next_id = get_next_download_id(self.database)

        download = Download(
            id=next_id,
            url=url,
            output_path=output_path,
            total_bytes=None,
        )

        self.database.add_download(download)


        config = self.config or DownloadConfig()

        async def run_download():
            try:
                await self.download_manager.download(download, config)
            except asyncio.CancelledError:
                if self.database and download.id in self.download_tasks:
                    download.status = DownloadStatus.PAUSED
                    self.database.update_download(download)
            except Exception as e:
                if self.database and download.id in self.download_tasks:
                    download.status = DownloadStatus.FAILED
                    download.error = str(e)
                    self.database.update_download(download)
            finally:
                if download.id in self.download_tasks:
                    del self.download_tasks[download.id]

        task = asyncio.create_task(run_download())
        self.download_tasks[download.id] = task

        return {
            "download_id": download.id,
            "status": download.status.value,
        }

    def pause_download(self, params: dict) -> dict:
        """Handle PAUSE_DOWNLOAD request."""
        download_id = params.get("download_id")
        if download_id is None:
            return {"error": {"code": 400, "message": "Missing download_id"}}

        if download_id in self.download_tasks:
            task = self.download_tasks[download_id]
            task.cancel()

        if self.database:
            download = self.database.get_download(download_id)
            if download:
                download.status = DownloadStatus.PAUSED
                self.database.update_download(download)

        return {"status": "paused"}

    def resume_download(self, params: dict) -> dict:
        """Handle RESUME_DOWNLOAD request."""
        download_id = params.get("download_id")
        if download_id is None:
            return {"error": {"code": 400, "message": "Missing download_id"}}

        if not self.database:
            return {"error": {"code": 500, "message": "Database not initialized"}}

        download = self.database.get_download(download_id)
        if download is None:
            return {"error": {"code": 404, "message": f"Download {download_id} not found"}}

        if download.status != DownloadStatus.PAUSED:
            return {
                "error": {
                    "code": 400,
                    "message": f"Cannot resume download in {download.status.value} state"
                }
            }

        config = self.config or DownloadConfig()

        async def run_download():
            try:
                await self.download_manager.download(download, config)
            except asyncio.CancelledError:
                if self.database:
                    download.status = DownloadStatus.PAUSED
                    self.database.update_download(download)
            except Exception as e:
                if self.database:
                    download.status = DownloadStatus.FAILED
                    download.error = str(e)
                    self.database.update_download(download)
            finally:
                if download.id in self.download_tasks:
                    del self.download_tasks[download.id]

        task = asyncio.create_task(run_download())
        self.download_tasks[download.id] = task

        download.status = DownloadStatus.DOWNLOADING
        self.database.update_download(download)

        return {"status": "resumed"}

    def cancel_download(self, params: dict) -> dict:
        """Handle CANCEL_DOWNLOAD request."""
        download_id = params.get("download_id")
        if download_id is None:
            return {"error": {"code": 400, "message": "Missing download_id"}}

        if download_id in self.download_tasks:
            task = self.download_tasks[download_id]
            task.cancel()

        if self.database:
            download = self.database.get_download(download_id)
            if download:
                download.status = DownloadStatus.CANCELLED
                download.error = "Cancelled by user"
                self.database.update_download(download)

        return {"status": "cancelled"}

    def retry_download(self, params: dict) -> dict:
        """Handle RETRY_DOWNLOAD request."""
        download_id = params.get("download_id")
        if download_id is None:
            return {"error": {"code": 400, "message": "Missing download_id"}}

        if not self.database:
            return {"error": {"code": 500, "message": "Database not initialized"}}

        download = self.database.get_download(download_id)
        if download is None:
            return {"error": {"code": 404, "message": f"Download {download_id} not found"}}

        if download.status not in (DownloadStatus.FAILED, DownloadStatus.CANCELLED):
            return {
                "error": {
                    "code": 400,
                    "message": f"Cannot retry download in {download.status.value} state"
                }
            }

        # Check if destination file exists and cannot be safely resumed
        # A download cannot be retried if:
        # - The output file exists
        # - The file is not empty
        # - There is no etag or last_modified to validate against
        if download.output_path and download.output_path.exists():
            if download.output_path.stat().st_size > 0:
                if not download.etag and not download.last_modified:
                    return {
                        "error": {
                            "code": 409,  # Conflict
                            "message": f"Cannot retry: destination file '{download.output_path.name}' exists and cannot be safely resumed. Delete or rename the file to retry."
                        }
                    }

        # Reset status to allow retry
        download.status = DownloadStatus.PENDING
        download.error = None
        self.database.update_download(download)

        config = self.config or DownloadConfig()

        async def run_download():
            try:
                await self.download_manager.download(download, config)
            except asyncio.CancelledError:
                if self.database:
                    download.status = DownloadStatus.PAUSED
                    self.database.update_download(download)
            except Exception as e:
                if self.database:
                    download.status = DownloadStatus.FAILED
                    download.error = str(e)
                    self.database.update_download(download)
            finally:
                if download.id in self.download_tasks:
                    del self.download_tasks[download.id]

        task = asyncio.create_task(run_download())
        self.download_tasks[download.id] = task

        return {"status": "scheduled"}

    def get_progress(self, params: dict) -> dict:
        """Handle GET_PROGRESS request."""
        download_id = params.get("download_id")
        if download_id is None:
            return {"error": {"code": 400, "message": "Missing download_id"}}

        if self.database:
            download = self.database.get_download(download_id)
            if download:
                progress = {
                    "download_id": download.id,
                    "status": download.status.value,
                    "downloaded_bytes": download.downloaded_bytes,
                    "total_bytes": download.total_bytes,
                    "percentage": download.progress,
                }
                return {"progress": progress}

        return {"error": {"code": 404, "message": f"Download {download_id} not found"}}

    def get_config(self, params: dict) -> dict:
        """Handle GET_CONFIG request."""
        if self.config:
            return {"config": self._config_to_dict(self.config)}
        return {"config": {}}

    def _config_to_dict(self, config: DownloadConfig) -> dict:
        """Convert DownloadConfig to dictionary."""
        return {
            "chunk_size": config.chunk_size,
            "min_file_size": config.min_file_size,
            "min_chunk_size": config.min_chunk_size,
            "max_concurrent_files": config.max_concurrent_files,
            "max_concurrent_chunks_per_file": config.max_concurrent_chunks_per_file,
            "max_http_requests": config.max_http_requests,
            "timeout": config.timeout,
            "retry_attempts": config.retry_attempts,
            "retry_backoff_base": config.retry_backoff_base,
            "retry_backoff_max": config.retry_backoff_max,
            "max_redirects": config.max_redirects,
            "bandwidth_limit": config.bandwidth_limit,
        }

    def set_config(self, params: dict) -> dict:
        """Handle SET_CONFIG request."""
        if not self.config:
            return {"error": {"code": 500, "message": "Config not loaded"}}

        config_dict = self._config_to_dict(self.config)
        config_dict.update(params)

        try:
            new_config = DownloadConfig(**config_dict)
        except ValueError as e:
            return {"error": {"code": 400, "message": str(e)}}

        # Validate and persist the new configuration first.
        # The runtime limit is only updated after successful persistence
        # so that persistence failure does not leave runtime state
        # inconsistent with persisted state.
        try:
            self.config_manager.save_config(new_config)
        except OSError as e:
            return {"error": {"code": 500, "message": str(e)}}

        # Update runtime state only after successful persistence.
        if self.download_manager is not None:
            self.download_manager.set_http_limit(
                new_config.max_http_requests
            )

        self.config = new_config

        return {"status": "updated", "config": self._config_to_dict(new_config)}

    def get_history(self, params: dict) -> dict:
        """Handle GET_HISTORY request."""
        if not self.database:
            return {"downloads": []}

        statuses = params.get("statuses", [
            DownloadStatus.COMPLETED.value,
            DownloadStatus.FAILED.value,
            DownloadStatus.CANCELLED.value,
        ])

        downloads = self.database.list_downloads()
        if statuses:
            status_enums = [DownloadStatus(s) for s in statuses]
            downloads = [d for d in downloads if d.status in status_enums]

        return {"downloads": [self._download_to_dict(d) for d in downloads]}

    def delete_history(self, params: dict) -> dict:
        """Handle DELETE_HISTORY request."""
        download_ids = params.get("download_ids", [])
        if not download_ids:
            return {"error": {"code": 400, "message": "Missing download_ids"}}

        if not self.database:
            return {"error": {"code": 500, "message": "Database not initialized"}}

        deleted = self.database.delete_downloads(download_ids)
        return {"deleted": deleted}

    async def shutdown(self, timeout: float = 30.0) -> dict:
        """Handle graceful shutdown."""
        print(f"[Service] Shutdown initiated, {len(self.download_tasks)} active downloads")

        self.running = False

        # Stop the broadcast task
        if self._broadcast_task:
            self._broadcast_task.cancel()
            try:
                await self._broadcast_task
            except asyncio.CancelledError:
                pass
            except Exception:
                pass

        # Wait for active downloads.
        #
        # PAUSED status is written to the database while the event loop is
        # running, so these writes must be coordinated with exclusive
        # operations (CLI flush, startup recovery) using the database's
        # exclusive lock.
        if self.download_tasks:
            acquire_ok = True
            if self.database is not None and self.lifecycle is not None:
                acquire_ok = self.lifecycle.acquire_database_exclusive_lock()

            try:
                try:
                    await asyncio.wait_for(
                        asyncio.gather(*list(self.download_tasks.values()),
                                       return_exceptions=True),
                        timeout=timeout
                    )
                except asyncio.TimeoutError:
                    print("[Service] Timeout waiting for downloads, cancelling remaining")
                    for task in self.download_tasks.values():
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(*self.download_tasks.values(), return_exceptions=True)
            finally:
                # Release the exclusive lock on every path.
                if self.database is not None and self.lifecycle is not None and acquire_ok:
                    self.lifecycle.release_database_lock()

        return {"status": "shutdown_complete"}
    def verify_download(self, params: dict) -> dict:
        """Handle VERIFY_DOWNLOAD request.

        Truthfully verifies an existing destination file and persists the
        result. This is the sole owner of download state, so the download
        record (status, integrity fields, verification timestamp, and the
        original failure reason) is updated in the database here, not in the
        caller.

        Contract:
        1. Validate the download ID.
        2. Resolve and validate the destination file.
        3. Determine whether the file is eligible for verification.
        4. Verify the actual existing file, even when the original download is
           in a FAILED state (a failed download never clears the destination
           file that the user still holds on disk).
        5. Record the verification result and relevant metadata.
        6. Preserve the original download failure reason separately from any
           verification failure via ``verification_error``.
        7. Report the outcome through the standard response shape so the CLI
           can distinguish request, acceptance, success, and failure.

        ``verification_in_progress`` is informational and only present for the
        (currently unavailable) async path. Verification is performed
        synchronously so the result returned here is authoritative.
        """
        download_id = params.get("download_id")
        if download_id is None:
            return {"error": {"code": 400, "message": "Missing download_id"}}

        if not self.database:
            return {"error": {"code": 500, "message": "Database not initialized"}}

        download = self.database.get_download(download_id)
        if download is None:
            return {"error": {"code": 404, "message": f"Download {download_id} not found"}}

        original_error = download.error
        expected = params.get("expected_sha256")

        # Reject malformed expected checksums early - a SHA-256 must be exactly
        # 64 lowercase hex characters. Anything else is a caller error and must
        # not overwrite the download's stored failure reason.
        if expected is not None:
            expected_stripped = expected.strip().lower()
            if (
                len(expected_stripped) != 64
                or any(c not in "0123456789abcdef" for c in expected_stripped)
            ):
                return {
                    "error": {
                        "code": 400,
                        "message": "Invalid expected_sha256: must be 64 lowercase hex characters",
                    }
                }
            download.expected_sha256 = expected_stripped

        # Do not verify a download that is still in an active state. Verifying a
        # file that is mid-transfer would validate a partial and could mask a
        # real failure. FAILED downloads are explicitly allowed: the destination
        # file the user still holds on disk may be complete and verifiable even
        # though the download itself failed.
        if download.status in (
            DownloadStatus.PENDING,
            DownloadStatus.DOWNLOADING,
            DownloadStatus.VERIFYING,
        ):
            return {
                "error": {
                    "code": 400,
                    "message": f"Cannot verify download in {download.status.value} state; "
                    "verify the on-disk file once the download is finished or failed",
                }
            }

        if not self.download_manager:
            return {"error": {"code": 500, "message": "Download manager not initialized"}}

        destination = Path(download.output_path)
        try:
            exists = destination.exists()
            stat_result = destination.stat() if exists else None
            size = stat_result.st_size if stat_result else None
        except OSError as exc:
            download.verification_error = f"Cannot access destination file: {exc}"
            download.status = DownloadStatus.FAILED
            self._persist_verification(download)
            return {
                "verified": False,
                "verification_error": download.verification_error,
                "existing_download_error": original_error,
                "download_id": download_id,
            }

        if not exists:
            download.verification_error = f"Destination file does not exist: {destination}"
            download.status = DownloadStatus.FAILED
            self._persist_verification(download)
            return {
                "verified": False,
                "verification_error": download.verification_error,
                "existing_download_error": original_error,
                "download_id": download_id,
            }

        if size == 0:
            download.verification_error = "Destination file is empty"
            download.status = DownloadStatus.FAILED
            self._persist_verification(download)
            return {
                "verified": False,
                "verification_error": download.verification_error,
                "existing_download_error": original_error,
                "download_id": download_id,
            }

        # Verify the existing file against the criteria we can actually check.
        checksum_result = None
        try:
            checksum_result = self._sha256_stream(destination, size)
        except OSError as exc:
            download.verification_error = f"Cannot read destination file for verification: {exc}"
            download.status = DownloadStatus.FAILED
            self._persist_verification(download)
            return {
                "verified": False,
                "download_id": download_id,
                "actual_size": size,
                "verification_error": download.verification_error,
                "existing_download_error": original_error,
            }

        if download.expected_sha256:
            if checksum_result != download.expected_sha256:
                download.verification_error = "SHA-256 checksum mismatch"
                download.status = DownloadStatus.FAILED
                self._persist_verification(download)
                return {
                    "verified": False,
                    "download_id": download_id,
                    "actual_size": size,
                    "sha256": checksum_result,
                    "expected_sha256": download.expected_sha256,
                    "verification_error": download.verification_error,
                    "existing_download_error": original_error,
                }

        download.actual_size = size
        download.downloaded_bytes = size
        download.sha256 = checksum_result
        download.verified_at = int(time.time())
        download.status = DownloadStatus.VERIFIED
        download.verification_error = None
        # The original download failure reason (if any) is preserved in the
        # response via ``existing_download_error`` and must not be clobbered.

        note = None
        if not download.expected_sha256:
            note = (
                "No expected SHA-256: verified against available integrity "
                "criteria (file readability + size only, no checksum validation)"
            )

        self._persist_verification(download)

        return {
            "verified": True,
            "download_id": download_id,
            "status": "verified",
            "sha256": download.sha256,
            "expected_sha256": download.expected_sha256,
            "actual_size": size,
            "verified_at": download.verified_at,
            "verification_note": note,
            "existing_download_error": original_error,
        }

    def _persist_verification(self, download: Download) -> None:
        """Persist a download record, coalescing reads for repeat verification.

        The download record is the authoritative source of truth, so this is the
        only place that writes verification results. The ``update_at`` timestamp
        is bumped only when a verification value actually changes so repeated
        verifications of an already-verified file are idempotent reads rather
        than redundant writes.
        """
        if not self.database:
            return

        # Avoid redundant writes when re-verifying an already verified file.
        if download.status == DownloadStatus.VERIFIED and download.verified_at is not None:
            current = self.database.get_download(download.id)
            if current is not None and current.verified_at == download.verified_at:
                return

        self._with_shared_lock(lambda: self.database.update_download(download))

    def _sha256_stream(self, destination: Path, size: int) -> str:
        """Compute the SHA-256 of a file, streaming bounded chunks."""
        sha256_hash = hashlib.sha256()
        with destination.open("rb") as handle:
            for chunk in iter(lambda: handle.read(8192), b""):
                sha256_hash.update(chunk)
        return sha256_hash.hexdigest()

    # === Bulk Operations ===

    def bulk_retry_downloads(self, params: dict) -> dict:
        """Handle BULK_RETRY_DOWNLOADS request.

        Retry all eligible failed/cancelled downloads that have valid source info.
        Does NOT start downloads without url or with missing destination conflicts.
        """
        if not self.database:
            return {"error": {"code": 500, "message": "Database not initialized"}}

        results = []
        eligible = 0
        submitted = 0
        skipped = 0
        failed = 0

        # Get all downloads in FAILED or CANCELLED state
        downloads = self.database.list_downloads()
        retryable_statuses = {DownloadStatus.FAILED.value, DownloadStatus.CANCELLED.value}
        candidates = [d for d in downloads if d.status in retryable_statuses]

        for download in candidates:
            eligible += 1

            # Check if the download has valid source information
            if not download.url:
                results.append({
                    "download_id": download.id,
                    "status": "failed",
                    "reason": "missing source URL",
                })
                failed += 1
                continue

            # Check if destination file exists and cannot be safely resumed
            if download.output_path and download.output_path.exists():
                if download.output_path.stat().st_size > 0:
                    if not download.etag and not download.last_modified:
                        results.append({
                            "download_id": download.id,
                            "status": "skipped",
                            "reason": "destination file exists and cannot be safely resumed",
                        })
                        skipped += 1
                        continue

            # Try to schedule retry - check for active download first
            if download.id in self.download_tasks:
                results.append({
                    "download_id": download.id,
                    "status": "skipped",
                    "reason": "already active",
                })
                skipped += 1
                continue

            # Reset status and schedule download
            try:
                download.status = DownloadStatus.PENDING
                download.error = None
                self.database.update_download(download)

                config = self.config or DownloadConfig()

                async def run_retry():
                    try:
                        await self.download_manager.download(download, config)
                    except asyncio.CancelledError:
                        if self.database:
                            download.status = DownloadStatus.PAUSED
                            self.database.update_download(download)
                    except Exception as e:
                        if self.database:
                            download.status = DownloadStatus.FAILED
                            download.error = str(e)
                            self.database.update_download(download)
                    finally:
                        if download.id in self.download_tasks:
                            del self.download_tasks[download.id]

                task = asyncio.create_task(run_retry())
                self.download_tasks[download.id] = task

                results.append({
                    "download_id": download.id,
                    "status": "submitted",
                })
                submitted += 1
            except Exception as e:
                results.append({
                    "download_id": download.id,
                    "status": "failed",
                    "reason": str(e),
                })
                failed += 1

        return {
            "results": results,
            "summary": {
                "eligible": eligible,
                "submitted": submitted,
                "skipped": skipped,
                "failed": failed,
            }
        }

    def bulk_resume_downloads(self, params: dict) -> dict:
        """Handle BULK_RESUME_DOWNLOADS request.

        Resume all eligible PAUSED downloads that have valid resume state.
        """
        if not self.database:
            return {"error": {"code": 500, "message": "Database not initialized"}}

        results = []
        eligible = 0
        resumed = 0
        skipped = 0
        failed = 0

        # Get all downloads in PAUSED state
        downloads = self.database.list_downloads()
        paused_downloads = [d for d in downloads if d.status == DownloadStatus.PAUSED.value]

        for download in paused_downloads:
            eligible += 1

            # Check if the download is already active
            if download.id in self.download_tasks:
                results.append({
                    "download_id": download.id,
                    "status": "skipped",
                    "reason": "already active",
                })
                skipped += 1
                continue

            # Check if destination file exists for resumability
            if download.output_path and download.output_path.exists():
                try:
                    stat_result = download.output_path.stat()
                    if stat_result.st_size == 0:
                        # Empty file can still be resumed
                        pass
                except OSError:
                    results.append({
                        "download_id": download.id,
                        "status": "skipped",
                        "reason": "destination file inaccessible",
                    })
                    skipped += 1
                    continue

            # Try to schedule resume
            try:
                config = self.config or DownloadConfig()

                async def run_resume():
                    try:
                        await self.download_manager.download(download, config)
                    except asyncio.CancelledError:
                        if self.database:
                            download.status = DownloadStatus.PAUSED
                            self.database.update_download(download)
                    except Exception as e:
                        if self.database:
                            download.status = DownloadStatus.FAILED
                            download.error = str(e)
                            self.database.update_download(download)
                    finally:
                        if download.id in self.download_tasks:
                            del self.download_tasks[download.id]

                task = asyncio.create_task(run_resume())
                self.download_tasks[download.id] = task

                download.status = DownloadStatus.DOWNLOADING
                self.database.update_download(download)

                results.append({
                    "download_id": download.id,
                    "status": "resumed",
                })
                resumed += 1
            except Exception as e:
                results.append({
                    "download_id": download.id,
                    "status": "failed",
                    "reason": str(e),
                })
                failed += 1

        return {
            "results": results,
            "summary": {
                "eligible": eligible,
                "resumed": resumed,
                "skipped": skipped,
                "failed": failed,
            }
        }

    def bulk_verify_downloads(self, params: dict) -> dict:
        """Handle BULK_VERIFY_DOWNLOADS request.

        Verify all eligible downloads that have existing destination files
        and are not actively downloading.
        """
        if not self.database:
            return {"error": {"code": 500, "message": "Database not initialized"}}

        results = []
        verified = 0
        invalid_checksums = 0
        missing_files = 0
        inaccessible = 0
        ineligible = 0
        errors = 0

        # Get all downloads that are completed, verified, failed, or cancelled
        # These are the downloads that might have existing files
        downloads = self.database.list_downloads()
        eligible_statuses = {
            DownloadStatus.COMPLETED.value,
            DownloadStatus.VERIFIED.value,
            DownloadStatus.FAILED.value,
            DownloadStatus.CANCELLED.value,
        }
        candidates = [d for d in downloads if d.status in eligible_statuses]

        # Downloads that are actively downloading or paused are ineligible
        excluded_statuses = {
            DownloadStatus.PENDING.value,
            DownloadStatus.DOWNLOADING.value,
            DownloadStatus.VERIFYING.value,
            DownloadStatus.PAUSED.value,
        }

        for download in candidates:
            # Skip if download is in an excluded state
            if download.status in excluded_statuses:
                ineligible += 1
                continue

            result = self._verify_single_download(download)

            if result.get("verified"):
                verified += 1
            elif result.get("missing_file"):
                missing_files += 1
            elif result.get("inaccessible"):
                inaccessible += 1
            elif result.get("checksum_mismatch"):
                invalid_checksums += 1
            elif result.get("error"):
                errors += 1

            result["download_id"] = download.id
            results.append(result)

        return {
            "results": results,
            "summary": {
                "verified": verified,
                "invalid_checksums": invalid_checksums,
                "missing_files": missing_files,
                "inaccessible": inaccessible,
                "ineligible": ineligible,
                "errors": errors,
            }
        }

    def bulk_pause_downloads(self, params: dict) -> dict:
        """Handle BULK_PAUSE_DOWNLOADS request.

        Pause all actively downloading downloads.
        """
        if not self.database:
            return {"error": {"code": 500, "message": "Database not initialized"}}

        results = []
        eligible = 0
        paused = 0
        skipped = 0
        failed = 0

        # Get all downloads that are currently downloading
        downloads = self.database.list_downloads()
        downloading_downloads = [d for d in downloads if d.status == DownloadStatus.DOWNLOADING.value]

        for download in downloading_downloads:
            eligible += 1

            # Check if download is already active
            if download.id in self.download_tasks:
                results.append({
                    "download_id": download.id,
                    "status": "skipped",
                    "reason": "already paused or not active",
                })
                skipped += 1
                continue

            # Try to cancel (pause) the download
            try:
                async def pause_task():
                    if download.id in self.download_tasks:
                        task = self.download_tasks[download.id]
                        task.cancel()

                loop = asyncio.get_running_loop()
                loop.create_task(pause_task())

                # Update status to PAUSED in database
                download.status = DownloadStatus.PAUSED
                self.database.update_download(download)

                results.append({
                    "download_id": download.id,
                    "status": "paused",
                })
                paused += 1
            except Exception as e:
                results.append({
                    "download_id": download.id,
                    "status": "failed",
                    "reason": str(e),
                })
                failed += 1

        return {
            "results": results,
            "summary": {
                "eligible": eligible,
                "paused": paused,
                "skipped": skipped,
                "failed": failed,
            }
        }

    def _verify_single_download(self, download: Download) -> dict:
        """Verify a single download's file integrity."""
        destination = Path(download.output_path)

        # Check if file exists
        if not destination.exists():
            return {
                "verified": False,
                "missing_file": True,
                "size": 0,
                "sha256": None,
            }

        # Check if file is accessible
        try:
            stat_result = destination.stat()
            size = stat_result.st_size
        except OSError as e:
            return {
                "verified": False,
                "inaccessible": True,
                "error": str(e),
            }

        # Check if file is empty
        if size == 0:
            return {
                "verified": False,
                "error": "Destination file is empty",
                "size": 0,
            }

        # Compute SHA-256
        try:
            sha256 = self._sha256_stream(destination, size)
        except OSError as e:
            return {
                "verified": False,
                "error": f"Cannot read file: {e}",
                "size": size,
            }

        # Compare with expected checksum if available
        checksum_mismatch = False
        if download.expected_sha256:
            if sha256 != download.expected_sha256:
                checksum_mismatch = True
                return {
                    "verified": False,
                    "checksum_mismatch": True,
                    "sha256": sha256,
                    "expected_sha256": download.expected_sha256,
                    "size": size,
                }

        # Update download record with verification results
        download.actual_size = size
        download.sha256 = sha256
        download.verified_at = int(time.time())
        download.status = DownloadStatus.VERIFIED

        self.database.update_download(download)

        return {
            "verified": True,
            "sha256": sha256,
            "size": size,
        }

    def get_telemetry_snapshot(self) -> dict:
        """Get the current telemetry snapshot from the collector.

        This is used by the TelemetryServer to provide real-time telemetry
        data to connected dashboard clients on a dedicated socket.
        """
        if self._telemetry_collector is None:
            return {"downloads": [], "timestamp": 0.0}
        return self._telemetry_collector.get_snapshot().to_dict()

