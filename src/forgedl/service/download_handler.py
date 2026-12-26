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
- progress_interval_ms: Applies at once to the event stream's progress updates
"""

import asyncio
import hashlib
import logging
import os
import stat
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import TypeVar

from ..config import ConfigManager
from ..database import DownloadDatabase
from ..downloader import (
    DESTINATION_TAKEN,
    DownloadManager,
    count_bytes_on_disk,
    remove_chunk_files,
    unexpected_failure,
)
from ..models import (
    DOWNLOAD_COMMANDS,
    Download,
    DownloadCommand,
    DownloadConfig,
    DownloadStatus,
)
from ..progress import ChunkProgress, DownloadProgress, ProgressCallbacks
from ..site_request import SiteRequest
from ..utils import (
    destination_key,
    filename_from_url,
    get_database_path,
    get_next_download_id,
    unique_path,
)
from .coalescer import ProgressCoalescer
from .events import (
    ChunkState,
    DownloadChanged,
    DownloadState,
    EventType,
    Progress,
    Removed,
    Snapshot,
    Stopping,
)
from .lifecycle import SHUTDOWN_TIMEOUT, ServiceLifecycle
from .stream import EventStream
from .telemetry import ChunkTelemetry, TelemetryCollector

T = TypeVar("T")

logger = logging.getLogger(__name__)

# The stream event each final status of a verification is told with.
_STATUS_EVENTS = {
    DownloadStatus.VERIFIED: EventType.VERIFIED,
    DownloadStatus.COMPLETED: EventType.COMPLETED,
    DownloadStatus.FAILED: EventType.ERROR,
}

# The refusal of a request that would start a download while a stop waits.
STOPPING = "The service is stopping and starts no download; try again once it has stopped"

# How many seconds a delete (``flush``) waits for the downloads it cancelled
# to stop, well inside a client's wait for its reply (ipc.DEFAULT_TIMEOUT).
DELETE_STOP_TIMEOUT = 10.0


class StopDeadline:
    """When a stop ends its wait for the running downloads and pauses the rest.

    A later stop can bring it closer, never put it off (:meth:`advance`): a
    ``service stop -t 0`` sent while an earlier ``-t 30`` waits stops the
    service now. So no client's own wait, its timeout and a grace, ends before
    the service's.
    """

    def __init__(self, timeout: float) -> None:
        self.at = time.monotonic() + timeout
        self._moved = asyncio.Event()

    def advance(self, timeout: float) -> None:
        """Bring the deadline to ``timeout`` seconds from now, if that is sooner."""
        at = time.monotonic() + timeout
        if at < self.at:
            self.at = at
            self._moved.set()

    def remaining(self) -> float:
        """Seconds until the deadline; 0 once it has passed."""
        return max(0.0, self.at - time.monotonic())

    async def wait_for(self, awaitable: Awaitable) -> bool:
        """Wait for ``awaitable`` until the deadline, as it is when it comes;
        whether it finished. One that did not is left running."""
        future = asyncio.ensure_future(awaitable)
        while not future.done() and self.remaining() > 0:
            self._moved.clear()
            moved = asyncio.ensure_future(self._moved.wait())
            try:
                await asyncio.wait(
                    {future, moved},
                    timeout=self.remaining(),
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                moved.cancel()
        return future.done()


class DownloadService:
    """Main service class integrating DownloadManager with IPC.

    Every change to a download is published on :attr:`stream`, the service's
    event stream, as a typed event (:mod:`forgedl.service.events`).
    """

    def __init__(self, lifecycle: ServiceLifecycle, config_dir: Path | None = None):
        """Initialize the download service."""
        self.lifecycle = lifecycle
        self.config_dir = config_dir
        self.config_manager = ConfigManager()

        # Database connection - owned by service
        self.database: DownloadDatabase | None = None

        # Download manager - owned by service, exists for lifetime
        self.download_manager: DownloadManager | None = None

        # Active download tasks
        self.download_tasks: dict[int, asyncio.Task] = {}

        # What a browser handed over with a download (#22): the site's
        # cookies, the referring page and the user agent, by download id. In
        # memory only, for as long as the service runs: never written to the
        # database or the log. A completed, cancelled or deleted download's
        # is dropped.
        self._sites: dict[int, SiteRequest] = {}

        # Live numbers of the running downloads, from the progress callbacks.
        self._telemetry_collector = TelemetryCollector()

        # The event stream: a snapshot, then every change, to each subscriber.
        self.stream = EventStream(self.stream_snapshot)

        # The running downloads' changes, sent as one ``progress`` update per
        # download per interval (the config's ``progress_interval_ms``).
        self.progress_updates = ProgressCoalescer(
            self._progress_update,
            lambda update: self.stream.publish(EventType.PROGRESS, update),
        )

        # Configuration
        self.config: DownloadConfig | None = None

        # Running flag: False once a stop began, while it waits for the running
        # downloads until ``stop_deadline``; no download starts then
        # (``_stopping``).
        self.running = True
        self.stop_deadline: StopDeadline | None = None

    async def initialize(self) -> None:
        """Initialize the service components.

        This method is called from main() AFTER acquiring the singleton lock.
        It acquires the exclusive database coordination lock before recovery
        to ensure no other process (like CLI flush) is modifying the database.
        """
        # Connect to the canonical application database. The service must use
        # exactly the same database path the CLI resolves (via
        # `utils.get_database_path`) so that restarts preserve access to every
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
            # Recover interrupted downloads from database. One a crash left
            # running gets the bytes its files hold, as a pause records them,
            # so list and info show them (#103).
            recovered = []
            if self.database:
                recovered = self.database.recover_interrupted_downloads()
                for download in recovered:
                    if count_bytes_on_disk(download):
                        self.database.update_download(download)
                    logger.info("Recovered download %s", download.id)

            # Load configuration
            self.config = self.config_manager.load_config()
            self._apply_progress_interval(self.config)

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
        finally:
            # Release exclusive lock after recovery and initialization
            # Normal operations will use the database directly with WAL mode
            self.lifecycle.release_database_lock()

        logger.info("Initialized with %d recovered downloads", len(recovered))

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

    def _apply_progress_interval(self, config: DownloadConfig) -> None:
        """Send progress updates at the config's interval from now on."""
        self.progress_updates.interval = config.progress_interval_ms / 1000

    def _create_progress_callbacks(self) -> ProgressCallbacks:
        """The download manager's progress callbacks.

        A download's or a chunk's bytes or state updates its telemetry and is
        marked for the next ``progress`` update; the end of a download is
        published at once. The download manager runs on the service's event
        loop, so these run there too, in the order the downloads report.
        """
        return ProgressCallbacks(
            on_download_progress=self._on_progress,
            on_download_complete=self._on_complete,
            on_download_error=self._on_error,
            on_chunk_progress=self._on_chunk_progress,
        )

    # -- the event stream ----------------------------------------------------
    def stream_snapshot(self) -> Snapshot:
        """The ``snapshot`` a subscriber gets first: every download with its
        chunks, a running one's with its live numbers, and whether a stop
        waits."""
        stopping = not self.running
        if self.database is None:
            return Snapshot(stopping=stopping)
        downloads = self.database.list_downloads()
        return Snapshot(
            tuple(self._download_state(d) for d in downloads), stopping=stopping
        )

    def _running(self, download: Download) -> bool:
        """Whether the download runs in a task of the service now."""
        return download.id in self.download_tasks and download.status in (
            DownloadStatus.PENDING,
            DownloadStatus.DOWNLOADING,
        )

    def _live_numbers(
        self, download: Download
    ) -> tuple[int, int | None, float, float]:
        """A download's downloaded bytes, total, percentage and speed: its
        record's, or a running download's live ones from its telemetry.

        A record's bytes are the sum of its chunks' when it has chunks: a
        download in chunks writes its own bytes only once it completes, but
        each chunk's record holds what its file holds once the chunk stops
        (a pause, a failure). The record of a download sent in one stream
        holds its bytes only once it ends."""
        downloaded_bytes = download.total_downloaded_bytes
        total_bytes = download.total_bytes
        progress = download.progress
        speed = 0.0
        live = (
            self._telemetry_collector.get(download.id)
            if self._running(download)
            else None
        )
        if live is not None:
            downloaded_bytes = live.downloaded_bytes
            if live.total_bytes is not None:
                total_bytes = live.total_bytes
            progress = live.progress
            speed = live.speed_bytes_per_sec
        return downloaded_bytes, total_bytes, progress, speed

    def _download_state(self, download: Download) -> DownloadState:
        """A download's record for the stream: the database's, with the live
        numbers of a running download laid over it."""
        status = download.status.value
        downloaded_bytes, total_bytes, progress, speed = self._live_numbers(download)
        live_chunks = {}
        if self._running(download):
            live_chunks = self._telemetry_collector.chunks(download.id)

        chunks = []
        for chunk in download.chunks:
            live_chunk = live_chunks.pop(chunk.id, None)
            if live_chunk is not None:
                chunks.append(_chunk_state(live_chunk))
            else:
                chunks.append(
                    ChunkState(
                        id=chunk.id,
                        start_byte=chunk.start_byte,
                        end_byte=chunk.end_byte,
                        downloaded_bytes=chunk.downloaded_bytes,
                        status=chunk.status.value,
                        retries=chunk.retries,
                        error=chunk.error,
                    )
                )
        # Chunks the download reported before the database held them.
        chunks.extend(_chunk_state(c) for c in live_chunks.values())
        chunks.sort(key=lambda c: c.id)

        return DownloadState(
            id=download.id,
            url=download.url,
            output_path=str(download.output_path),
            status=status,
            downloaded_bytes=downloaded_bytes,
            total_bytes=total_bytes,
            progress=progress,
            speed_bytes_per_sec=speed,
            error=download.error,
            created_at=float(download.created_at),
            updated_at=float(download.updated_at),
            chunks=tuple(chunks),
        )

    def _publish_download(self, event_type: EventType, download_id: int) -> None:
        """Publish the download's record as it is now in the database.

        The record holds the download's changes that wait for its next
        ``progress`` update, so they are dropped rather than sent after it.
        """
        if self.database is None:
            return
        download = self.database.get_download(download_id)
        if download is not None:
            self.progress_updates.discard(download_id)
            self.stream.publish(
                event_type, DownloadChanged(self._download_state(download))
            )

    def _publish_removed(self, download_ids: list[int]) -> None:
        for download_id in download_ids:
            self._sites.pop(download_id, None)
            self._telemetry_collector.remove_download(download_id)
            self.progress_updates.discard(download_id)
        if download_ids:
            self.stream.publish(EventType.REMOVED, Removed(tuple(download_ids)))

    def _progress_update(
        self, download_id: int, chunk_ids: frozenset[int], sampled_at: float
    ) -> Progress | None:
        """A download's ``progress`` update, built when it is sent: its live
        numbers and the chunks in ``chunk_ids`` as they are now."""
        telemetry = self._telemetry_collector
        live = telemetry.get(download_id)
        if live is None:
            return None  # removed since it changed
        chunks = (telemetry.chunk(download_id, c) for c in sorted(chunk_ids))
        return Progress(
            download_id=download_id,
            downloaded_bytes=live.downloaded_bytes,
            total_bytes=live.total_bytes,
            progress=live.progress,
            speed_bytes_per_sec=live.speed_bytes_per_sec,
            status=live.status,
            chunks=tuple(_chunk_state(c) for c in chunks if c is not None),
            sampled_at=sampled_at,
        )

    # -- progress callbacks ----------------------------------------------------
    def _on_progress(self, progress: DownloadProgress) -> None:
        """A running download moved: update its telemetry and mark it for its
        next ``progress`` update."""
        self._telemetry_collector.update_download(
            download_id=progress.download_id,
            url=progress.url,
            output_path=progress.filename,
            status=progress.status,
            downloaded_bytes=progress.downloaded_bytes,
            total_bytes=progress.total_bytes,
        )
        self.progress_updates.mark(progress.download_id)

    def _on_chunk_progress(self, download_id: int, chunk_progress: ChunkProgress) -> None:
        """A chunk moved: update its telemetry and mark it for its download's
        next ``progress`` update."""
        if self._telemetry_collector.get(download_id) is None:
            self._track(download_id)
        self._telemetry_collector.update_chunk(
            download_id=download_id,
            chunk_id=chunk_progress.chunk_id,
            start_byte=chunk_progress.start_byte,
            end_byte=chunk_progress.end_byte,
            downloaded_bytes=chunk_progress.downloaded_bytes,
            status=chunk_progress.status,
            retries=chunk_progress.retries,
            error=chunk_progress.error,
        )
        self.progress_updates.mark(download_id, chunk_progress.chunk_id)

    def _track(self, download_id: int) -> None:
        """Give the telemetry a download whose chunks report before it does.

        A download in chunks reports its own bytes, the sum of its chunks',
        as each chunk starts and after each block one writes; until its
        first, its update carries the numbers of its record.
        """
        if self.database is None:
            return
        download = self.database.get_download(download_id)
        if download is not None:
            self._telemetry_collector.track(
                download_id=download.id,
                url=download.url,
                output_path=str(download.output_path),
                status=download.status.value,
                downloaded_bytes=download.total_downloaded_bytes,
                total_bytes=download.total_bytes,
            )

    def _on_complete(self, download_id: int) -> None:
        """A download finished: record it, then publish ``completed``."""
        self._sites.pop(download_id, None)
        self._record_lifecycle(download_id, DownloadStatus.COMPLETED)
        self._telemetry_collector.complete_download(download_id)
        self._publish_download(EventType.COMPLETED, download_id)

    def _on_error(self, download_id: int, error: str) -> None:
        """A download failed: record it, then publish ``error``."""
        self._record_lifecycle(download_id, DownloadStatus.FAILED, error)
        self._telemetry_collector.error_download(download_id, error)
        self._publish_download(EventType.ERROR, download_id)

    def _record_lifecycle(
        self,
        download_id: int,
        status: DownloadStatus,
        error: str | None = None,
    ) -> None:
        """Authoritatively record a lifecycle state change in the database.

        This runs on the event loop thread (the progress callbacks are dispatched
        there), before the change's event is published, so a snapshot taken
        after the event always holds the change.

        The write also takes a *shared* database coordination lock (Scope A) so
        it cannot proceed while another process holds the exclusive lock
        (flush, startup recovery), and so it is serialized with concurrent
        readers. Acquiring the shared lock is nested-safe: if this object already
        owns a lock (e.g. an exclusive lock during shutdown), we run the write
        directly instead of re-f locking the same descriptor, which would
        deadlock. The lock is released on every path.
        """
        def do_record():
            if self.database is None:
                return
            download = self.database.get_download(download_id)
            if download is None:
                return
            download.status = status
            if status == DownloadStatus.FAILED and error is not None:
                download.error = error
            elif status == DownloadStatus.COMPLETED:
                download.error = None
            self.database.update_download(download)

        self._with_shared_lock(do_record)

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

    def health(self, params: dict) -> dict:
        """Handle HEALTH request.

        While a stop waits for the running downloads, ``running`` is False,
        ``stopping`` True and ``stop_in`` the seconds left until it pauses the
        rest; a later stop can bring that closer (:class:`StopDeadline`).
        """
        deadline = self.stop_deadline
        return {
            "running": self.running,
            "stopping": not self.running,
            "stop_in": None if deadline is None else deadline.remaining(),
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
        """Convert a Download to dictionary for IPC response: a running
        download's with its live bytes, total and percentage, and its chunks'
        live bytes, as the stream shows them; a stopped one's with the bytes
        its chunks hold."""
        downloaded_bytes, total_bytes, progress, _ = self._live_numbers(download)
        live_chunks = {}
        if self._running(download):
            live_chunks = self._telemetry_collector.chunks(download.id)
        chunks_data = []
        for chunk in download.chunks:
            entry = {
                "id": chunk.id,
                "start_byte": chunk.start_byte,
                "end_byte": chunk.end_byte,
                "downloaded_bytes": chunk.downloaded_bytes,
                "status": chunk.status.value,
                "retries": chunk.retries,
                "error": chunk.error,
                "progress": chunk.progress,
            }
            live_chunk = live_chunks.get(chunk.id)
            if live_chunk is not None:
                # The bytes its file holds now: its record has them once it ends.
                entry.update(
                    downloaded_bytes=live_chunk.downloaded_bytes,
                    status=live_chunk.status,
                    retries=live_chunk.retries,
                    error=live_chunk.error,
                    progress=live_chunk.progress,
                )
            chunks_data.append(entry)

        result = {
            "id": download.id,
            "url": download.url,
            "output_path": str(download.output_path),
            "status": download.status.value,
            "downloaded_bytes": downloaded_bytes,
            "total_bytes": total_bytes,
            "error": download.error,
            "progress": progress,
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

    @staticmethod
    def _site(params: dict) -> tuple[SiteRequest | None, dict | None]:
        """A request's ``site`` (a browser's hand-over, #22), or the reply
        refusing it (400; its message names no value)."""
        try:
            return SiteRequest.from_params(params.get("site")), None
        except ValueError as e:
            return None, {"error": {"code": 400, "message": str(e)}}

    def _stopping(self) -> dict | None:
        """The reply refusing to start a download while a stop waits (503,
        :data:`STOPPING`); None while the service runs.

        The stop waits for the downloads running when it began, then exits:
        one started in its wait ran on until the service exited under it,
        and its record was left downloading (#69)."""
        if self.running:
            return None
        return {"error": {"code": 503, "message": STOPPING}}

    # -- a download's task -------------------------------------------------------
    def _start_task(
        self,
        download: Download,
        config: DownloadConfig,
        owns_partial_file: bool = False,
    ) -> asyncio.Task:
        """Run ``download`` in a task of its own, held in :attr:`download_tasks`
        until it ends (``owns_partial_file``: as the downloader's, the file at
        its destination being its own, as a retry or a resume finds it).

        A task cancelled before it first runs (a cancel or a pause handled in
        the same turn of the loop as the retry or resume that started it)
        never enters :meth:`_run_download`, so its ``finally`` never drops
        it; its done callback does (#69)."""
        task = asyncio.create_task(
            self._run_download(download, config, owns_partial_file)
        )
        self.download_tasks[download.id] = task
        task.add_done_callback(lambda ended: self._forget_task(download.id, ended))
        return task

    def _forget_task(self, download_id: int, task: asyncio.Task) -> None:
        """Drop ``task``, which ended, from :attr:`download_tasks`, unless
        another has replaced it there."""
        if self.download_tasks.get(download_id) is task:
            del self.download_tasks[download_id]

    def _holds_current_task(self, download_id: int) -> bool:
        """Whether the running task is the one :attr:`download_tasks` holds for
        the download. A task another has replaced (a retry started while it
        ended) records nothing more."""
        return self.download_tasks.get(download_id) is asyncio.current_task()

    async def _run_download(
        self,
        download: Download,
        config: DownloadConfig,
        owns_partial_file: bool = False,
    ) -> None:
        """Download ``download`` in its task, and record how the task ended:
        stopped (:meth:`_record_stopped`) or failed."""
        try:
            await self.download_manager.download(
                download,
                config,
                self._sites.get(download.id),
                owns_partial_file=owns_partial_file,
            )
        except asyncio.CancelledError:
            if self.database and self._holds_current_task(download.id):
                self._record_stopped(download)
        except Exception as e:
            logger.warning(
                "Download %s failed: %s",
                download.id,
                e,
                exc_info=unexpected_failure(e),
            )
            if self.database and self._holds_current_task(download.id):
                download.status = DownloadStatus.FAILED
                download.error = str(e)
                self.database.update_download(download)
                self._publish_download(EventType.ERROR, download.id)
        finally:
            if self._holds_current_task(download.id):
                del self.download_tasks[download.id]

    def _record_stopped(self, download: Download) -> None:
        """Record a download whose task was stopped, with the bytes it holds.

        ``cancel`` writes the record cancelled, with its error, before the
        task ends, and the download stays so. Any other stop (``pause``, the
        service shutting down) leaves it paused, to resume. A download deleted
        meanwhile has nothing to record.
        """
        recorded = self.database.get_download(download.id)
        if recorded is None:
            return
        if recorded.status == DownloadStatus.CANCELLED:
            download.status = DownloadStatus.CANCELLED
            download.error = recorded.error
            event = EventType.CANCELLED
        else:
            download.status = DownloadStatus.PAUSED
            event = EventType.PAUSED
        self.database.update_download(download)
        self._publish_download(event, download.id)

    def add_download(self, params: dict) -> dict:
        """Handle ADD_DOWNLOAD request.

        Creates and schedules a new download as a background task.
        Returns immediately without waiting for completion.

        ``site``, when given, is what a browser handed over with the download
        (:class:`~forgedl.site_request.SiteRequest`): its requests send it,
        and the service keeps it in memory only.

        An ``output_path`` that names an existing folder is where the file
        goes, under the URL's file name (``-o ~/Downloads``); the reply's
        ``output_path`` is the file the download saves to.

        No two downloads that may still write a file save to one destination
        (#41): the one that ended last replaced the other's file, and both
        were recorded completed. A file named that another download holds
        (:data:`~forgedl.database.HOLDING_STATUSES`) is refused (409, naming
        that download). A URL's file name another holds is saved under the
        first free numbered name (``setup (1).bin``), and the reply's
        ``note`` says so.

        While a stop waits it is refused (503, :meth:`_stopping`).
        """
        refused = self._stopping()
        if refused is not None:
            return refused

        url = params.get("url")
        if not url:
            return {"error": {"code": 400, "message": "Missing URL"}}

        site, refused = self._site(params)
        if refused is not None:
            return refused

        named = False
        given = params.get("output_path")
        if given:
            output_path = Path(given)
            folder = output_path.expanduser()
            if folder.is_dir():
                output_path = folder / filename_from_url(url)
            else:
                named = True
        else:
            # The URL's name in the service's folder, even where a folder of
            # that name is there: it is never read as a folder to save in.
            output_path = Path(filename_from_url(url))

        if not self.database:
            return {"error": {"code": 500, "message": "Database not initialized"}}

        # Requests are handled one at a time on the service's loop, so no
        # other download can take the destination between this look and the
        # record below.
        held = self._held_destinations()
        holder = held.get(destination_key(output_path))
        note = None
        if holder is not None:
            clash = _held_by(output_path, holder)
            if named:
                return {"error": {"code": 409, "message": clash}}
            free = unique_path(output_path, held)
            note = f"{clash}: saved as {free.name}"
            output_path = free

        next_id = get_next_download_id(self.database)

        download = Download(
            id=next_id,
            url=url,
            output_path=output_path,
            total_bytes=None,
        )

        self.database.add_download(download)
        if site is not None:
            self._sites[download.id] = site

        self._start_task(download, self.config or DownloadConfig())
        self._publish_download(EventType.ADDED, download.id)

        reply = {
            "download_id": download.id,
            "status": download.status.value,
            "output_path": str(download.output_path),
        }
        if note is not None:
            reply["note"] = note
        return reply

    def _held_destinations(
        self, excluding: int | None = None
    ) -> dict[Path, tuple[int, DownloadStatus]]:
        """Each destination a download holds, as
        :func:`~forgedl.utils.destination_key` gives it, with that download's
        id and status: the lowest id's where two hold one. ``excluding`` is a
        download whose own hold does not count."""
        held: dict[Path, tuple[int, DownloadStatus]] = {}
        for download_id, path, status in self.database.held_destinations():
            if download_id != excluding:
                held.setdefault(destination_key(path), (download_id, status))
        return held

    def _clash(self, download: Download) -> str | None:
        """Another download's hold on ``download``'s destination, in words;
        None when none holds it. A retry or a resume would have both write
        one file (#41)."""
        if not download.output_path:
            return None
        holder = self._held_destinations(excluding=download.id).get(
            destination_key(download.output_path)
        )
        return None if holder is None else _held_by(download.output_path, holder)

    def _commanded(
        self, command: DownloadCommand, params: dict
    ) -> tuple[Download | None, dict | None]:
        """The download ``params`` name for ``command``, or the reply refusing it.

        The reply is an error: 400 without a ``download_id``, 500 without a
        database, 404 for an id with no download, and 400 naming the state
        when :data:`~forgedl.models.DOWNLOAD_COMMANDS` does not allow the
        command in the download's state. A refused command has changed
        nothing: not the record, not its task (#15).
        """
        download_id = params.get("download_id")
        if download_id is None:
            return None, {"error": {"code": 400, "message": "Missing download_id"}}

        if not self.database:
            return None, {"error": {"code": 500, "message": "Database not initialized"}}

        download = self.database.get_download(download_id)
        if download is None:
            return None, {
                "error": {"code": 404, "message": f"Download {download_id} not found"}
            }

        refusal = download.refusal(command)
        if refusal is not None:
            return None, {"error": {"code": 400, "message": refusal}}

        return download, None

    def pause_download(self, params: dict) -> dict:
        """Handle PAUSE_DOWNLOAD request: stop a pending or downloading
        download and keep it as paused."""
        download, refused = self._commanded(DownloadCommand.PAUSE, params)
        if refused is not None:
            return refused

        self._pause(download)
        return {"status": "paused"}

    def _pause(self, download: Download) -> None:
        """Stop ``download``'s task, if it has one, and record it paused.

        The task ends as it is cancelled, recording the bytes it holds
        (:meth:`_record_stopped`). A download with no task, a record left
        downloading by a service that stopped, is recorded paused all the same.
        """
        task = self.download_tasks.get(download.id)
        if task is not None:
            task.cancel()

        download.status = DOWNLOAD_COMMANDS[DownloadCommand.PAUSE].target
        self.database.update_download(download)
        self._telemetry_collector.pause_download(download.id)
        self._publish_download(EventType.PAUSED, download.id)

    def resume_download(self, params: dict) -> dict:
        """Handle RESUME_DOWNLOAD request: start a paused download again.

        A ``site`` (as :meth:`add_download`) replaces the one the download
        had; without one it resumes with the one it had, if the service
        still holds it. While a stop waits it is refused (503).
        """
        refused = self._stopping()
        if refused is not None:
            return refused
        site, refused = self._site(params)
        if refused is not None:
            return refused
        download, refused = self._commanded(DownloadCommand.RESUME, params)
        if refused is not None:
            return refused
        clash = self._clash(download)
        if clash is not None:
            return {"error": {"code": 409, "message": f"Cannot resume: {clash}"}}
        if site is not None:
            self._sites[download.id] = site

        # A download paused in one stream with no ETag or Last-Modified keeps
        # its own partial file at its destination, which it starts over (#69).
        _, own = _unresumable_file(download)
        self._start_task(
            download, self.config or DownloadConfig(), owns_partial_file=own
        )

        download.status = DOWNLOAD_COMMANDS[DownloadCommand.RESUME].target
        self.database.update_download(download)
        self._telemetry_collector.remove_download(download.id)
        self._publish_download(EventType.RESUMED, download.id)

        return {"status": "resumed"}

    def cancel_download(self, params: dict) -> dict:
        """Handle CANCEL_DOWNLOAD request: stop a pending, downloading or
        paused download for good."""
        download, refused = self._commanded(DownloadCommand.CANCEL, params)
        if refused is not None:
            return refused

        self._cancel(download)
        return {"status": "cancelled"}

    def _cancel(self, download: Download) -> None:
        """Stop ``download``'s task, if it has one, and record it cancelled.

        The task ends as it is cancelled, and keeps the record cancelled
        (:meth:`_record_stopped`)."""
        task = self.download_tasks.get(download.id)
        if task is not None:
            task.cancel()

        download.status = DOWNLOAD_COMMANDS[DownloadCommand.CANCEL].target
        download.error = "Cancelled by user"
        self._sites.pop(download.id, None)
        self.database.update_download(download)
        self._telemetry_collector.set_status(download.id, "cancelled")
        self._publish_download(EventType.CANCELLED, download.id)

    def retry_download(self, params: dict) -> dict:
        """Handle RETRY_DOWNLOAD request: start a failed or cancelled download
        again, from pending (``site``: as :meth:`resume_download`). While a
        stop waits it is refused (503)."""
        refused = self._stopping()
        if refused is not None:
            return refused
        site, refused = self._site(params)
        if refused is not None:
            return refused
        download, refused = self._commanded(DownloadCommand.RETRY, params)
        if refused is not None:
            return refused
        clash = self._clash(download)
        if clash is not None:
            return {"error": {"code": 409, "message": f"Cannot retry: {clash}"}}

        # Check if destination file exists and cannot be safely resumed
        # A download cannot be retried if the output file exists, is not
        # empty, has no etag or last_modified to validate against, and is not
        # the download's own partial file, which the retry starts over once
        # the server sends the file (#69).
        partial, own = _unresumable_file(download)
        if partial is not None and not own:
            return {
                "error": {
                    "code": 409,  # Conflict
                    "message": f"Cannot retry: destination file '{download.output_path.name}' exists and cannot be safely resumed. Delete or rename the file to retry."
                }
            }

        # Reset status to allow retry
        download.status = DOWNLOAD_COMMANDS[DownloadCommand.RETRY].target
        download.error = None
        _clear_verification(download)
        self.database.update_download(download)
        if site is not None:
            self._sites[download.id] = site

        self._start_task(
            download, self.config or DownloadConfig(), owns_partial_file=own
        )
        self._telemetry_collector.remove_download(download.id)
        self._publish_download(EventType.RESUMED, download.id)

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
                    "downloaded_bytes": download.total_downloaded_bytes,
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
            "progress_interval_ms": config.progress_interval_ms,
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

        self._apply_progress_interval(new_config)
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

    async def delete_history(self, params: dict) -> dict:
        """Handle DELETE_HISTORY request: delete these downloads' records and
        their chunk files (``flush``).

        A download that runs or waits its turn is cancelled first, and the
        records are deleted only once its task has ended (:meth:`_stop_tasks`).
        Deleted under a running task, a record was gone when the task next
        wrote to it: the download failed then, the service counted it active
        until it did, and no command could reach it (#50). A task that has
        not ended within :data:`DELETE_STOP_TIMEOUT` seconds leaves every
        record in place, and the reply is an error (503) naming it.

        Each record deleted has its chunk files removed
        (:func:`~forgedl.downloader.remove_chunk_files`): a cancelled, failed
        or paused download keeps them to resume from, and nothing names them
        once its record has gone.
        """
        download_ids = params.get("download_ids", [])
        if not download_ids:
            return {"error": {"code": 400, "message": "Missing download_ids"}}

        if not self.database:
            return {"error": {"code": 500, "message": "Database not initialized"}}

        running = await self._stop_tasks(download_ids)
        if running:
            plural = "s" if len(running) != 1 else ""
            named = ", ".join(str(download_id) for download_id in running)
            return {
                "error": {
                    "code": 503,
                    "message": (
                        f"Download{plural} {named} did not stop within "
                        f"{DELETE_STOP_TIMEOUT:g} s of being cancelled, so no "
                        "record was deleted; try again"
                    ),
                }
            }

        records = {
            download.id: download
            for download in map(self.database.get_download, download_ids)
            if download is not None
        }
        deleted = self.database.delete_downloads(download_ids)
        for download in records.values():
            remove_chunk_files(download)
        self._publish_removed(list(records))
        return {"deleted": deleted}

    async def _stop_tasks(self, download_ids: list[int]) -> list[int]:
        """Cancel each of these downloads that has a task, and wait until each
        such task has ended, at most :data:`DELETE_STOP_TIMEOUT` seconds;
        return the ids whose task still runs then, lowest first.

        A download that may be cancelled (pending, downloading or paused) is
        recorded cancelled (:meth:`_cancel`), so its task keeps it so as it
        ends; any other's task is cancelled only. A task started meanwhile (a
        retry of one just cancelled) is cancelled in its turn.
        """
        deadline = time.monotonic() + DELETE_STOP_TIMEOUT
        while True:
            running = {
                download_id: task
                for download_id in download_ids
                if (task := self.download_tasks.get(download_id)) is not None
                and not task.done()
            }
            remaining = deadline - time.monotonic()
            if not running or remaining <= 0:
                return sorted(running)
            for download_id, task in running.items():
                download = self.database.get_download(download_id)
                if (
                    download is not None
                    and download.refusal(DownloadCommand.CANCEL) is None
                ):
                    self._cancel(download)
                else:
                    task.cancel()
            await asyncio.wait(running.values(), timeout=remaining)

    async def shutdown(
        self,
        timeout: float = SHUTDOWN_TIMEOUT,
        deadline: StopDeadline | None = None,
    ) -> dict:
        """Handle graceful shutdown: wait up to ``timeout`` seconds, or until
        ``deadline``, which a later stop can bring closer, for the running
        downloads to finish; then stop the rest, which leaves them paused
        (:meth:`_record_stopped`)."""
        if deadline is None:
            deadline = StopDeadline(timeout)
        logger.info(
            "Shutdown initiated, %d active downloads; waiting up to %g s for them",
            len(self.download_tasks),
            deadline.remaining(),
        )

        self.stop_deadline = deadline
        self.running = False
        # The app's header says STOPPING, as service status does, while the
        # service refuses to start a download.
        self.stream.publish(EventType.STOPPING, Stopping())

        # Wait for active downloads.
        #
        # PAUSED status is written to the database while the event loop is
        # running, so these writes must be coordinated with exclusive
        # operations (CLI flush, startup recovery) using the database's
        # exclusive lock.
        if self.download_tasks:
            # The lock's wait counts in the deadline: the clients wait for the
            # service to go only that long, and a little more.
            acquire_ok = True
            if self.database is not None and self.lifecycle is not None:
                acquire_ok = self.lifecycle.acquire_database_exclusive_lock(
                    timeout=deadline.remaining()
                )

            try:
                finished = await deadline.wait_for(
                    asyncio.gather(
                        *list(self.download_tasks.values()), return_exceptions=True
                    )
                )
                if not finished:
                    logger.warning(
                        "Timeout waiting for downloads, cancelling remaining"
                    )
                    for task in self.download_tasks.values():
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(*self.download_tasks.values(), return_exceptions=True)
            finally:
                # Release the exclusive lock on every path.
                if self.database is not None and self.lifecycle is not None and acquire_ok:
                    self.lifecycle.release_database_lock()

        self.progress_updates.close()
        await self.stream.close()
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
           file that the user still holds on disk). One that failed before
           writing a file, as a file it did not write was at its destination,
           has none to verify: it is refused (409) and nothing is recorded
           (#76).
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
        # 64 hexadecimal characters, in either case; it is kept in lower case.
        # Anything else is a caller error and must not overwrite the download's
        # stored failure reason.
        if expected is not None:
            expected_stripped = expected.strip().lower()
            if (
                len(expected_stripped) != 64
                or any(c not in "0123456789abcdef" for c in expected_stripped)
            ):
                return {
                    "error": {
                        "code": 400,
                        "message": (
                            "Invalid expected SHA-256: must be 64 hexadecimal "
                            "characters"
                        ),
                    }
                }
            download.expected_sha256 = expected_stripped

        # Do not verify a download that is still in an active state. Verifying a
        # file that is mid-transfer would validate a partial and could mask a
        # real failure. A paused one is not finished either: its bytes are in
        # its chunk files, not at its destination, and failing it would leave
        # it failed, which resume refuses (#69). FAILED downloads are explicitly
        # allowed: the destination file the user still holds on disk may be
        # complete and verifiable even though the download itself failed.
        if download.status in (
            DownloadStatus.PENDING,
            DownloadStatus.DOWNLOADING,
            DownloadStatus.VERIFYING,
            DownloadStatus.PAUSED,
        ):
            return {
                "error": {
                    "code": 400,
                    "message": f"Cannot verify download in {download.status.value} state; "
                    "verify the on-disk file once the download is finished or failed",
                }
            }

        # The file at its destination is another's (another download's, one
        # put there by hand): taken as its own, it made the download verified
        # with that file's size and SHA-256, and retry then refused it (#76).
        if _wrote_no_file(download):
            return {
                "error": {
                    "code": 409,
                    "message": (
                        f"Cannot verify download {download_id}: it failed before "
                        f"writing a file of its own ({download.error})"
                    ),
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
            self._record_verify_failure(
                download, f"Cannot access destination file: {exc}"
            )
            return {
                "verified": False,
                "verification_error": download.verification_error,
                "existing_download_error": original_error,
                "download_id": download_id,
            }

        if not exists:
            self._record_verify_failure(
                download, f"Destination file does not exist: {destination}"
            )
            return {
                "verified": False,
                "verification_error": download.verification_error,
                "existing_download_error": original_error,
                "download_id": download_id,
            }

        # A folder (one refused as the destination) or anything else that is
        # not a file has no file to check: reading it failed with 'Is a
        # directory' and gave the folder's own size as the file's (#77).
        if not stat.S_ISREG(stat_result.st_mode):
            self._record_verify_failure(
                download, f"Destination is not a file: {destination}"
            )
            return {
                "verified": False,
                "verification_error": download.verification_error,
                "existing_download_error": original_error,
                "download_id": download_id,
            }

        # An empty file is the download's own when its record says the file
        # has 0 bytes (a 200 with Content-Length 0), and is checked as any
        # other; else it is what a server that closed at once leaves (#77).
        if size == 0 and _expected_size(download) != 0:
            self._record_verify_failure(download, "Destination file is empty")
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
            self._record_verify_failure(download, _unreadable(exc))
            return {
                "verified": False,
                "download_id": download_id,
                "actual_size": size,
                "verification_error": download.verification_error,
                "existing_download_error": original_error,
            }

        # A file that is not the one recorded fails. Its size and SHA-256 are
        # never written into the record: they stay the reference the next
        # verify compares with, and a size above the total could not be read
        # back (#35).
        failure = _integrity_failure(download, size, checksum_result)
        if failure is not None:
            self._record_verify_failure(download, failure["verification_error"])
            return {
                "verified": False,
                **failure,
                "download_id": download_id,
                "actual_size": size,
                "sha256": checksum_result,
                "expected_sha256": download.expected_sha256,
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
                "No expected SHA-256: checked against the download's size and "
                "the SHA-256 recorded by its last verify, where known"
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

    def _record_verify_failure(self, download: Download, reason: str) -> None:
        """Record that a verify, or verify --all, failed ``download``'s file,
        and why: the download is failed and its ``verification_error`` replaces
        an earlier pass, so list and info never show it verified (#65). The
        time, size and SHA-256 of that pass stay in the record: they are what
        the next verify compares the file with, and info names the time as the
        last pass."""
        download.verification_error = reason
        download.status = DownloadStatus.FAILED
        self._persist_verification(download)

    def _persist_verification(self, download: Download) -> None:
        """Persist a download record, coalescing reads for repeat verification.

        The download record is the authoritative source of truth, so this is the
        only place that writes verification results. The ``updated_at``
        timestamp is bumped only when a verification value actually changes
        (``info``'s Updated, #69), so repeated verifications of an
        already-verified file are idempotent reads rather than redundant writes.

        A pass that finds the file as the last pass recorded it changes
        nothing: ``download`` takes that pass's ``verified_at`` back, and the
        record, its Verified at and Updated, is not written. Its own time,
        set before this compares, is no change: counted as one, it moved both
        a second or more after the last pass (#69).
        """
        if not self.database:
            return

        current = self.database.get_download(download.id)
        same = current is not None and _verification_values(
            current
        ) == _verification_values(download)

        # Only when no other verification value changed, so a pass in the same
        # second as an earlier one still replaces a failure recorded between
        # them.
        if (
            same
            and download.status == DownloadStatus.VERIFIED
            and current.verified_at is not None
        ):
            download.verified_at = current.verified_at
            return

        if not same or download.verified_at != current.verified_at:
            download.updated_at = int(time.time())
        self._with_shared_lock(lambda: self.database.update_download(download))
        event_type = _STATUS_EVENTS.get(download.status)
        if event_type is not None:
            self._publish_download(event_type, download.id)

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
        While a stop waits it is refused (503).
        """
        refused = self._stopping()
        if refused is not None:
            return refused
        if not self.database:
            return {"error": {"code": 500, "message": "Database not initialized"}}

        results = []
        eligible = 0
        submitted = 0
        skipped = 0
        failed = 0

        # Every download the commands' table lets retry: failed or cancelled.
        downloads = self.database.list_downloads()
        candidates = [d for d in downloads if d.allows(DownloadCommand.RETRY)]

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

            # Check if destination file exists and cannot be safely resumed;
            # the download's own partial file is started over (#69).
            partial, own = _unresumable_file(download)
            if partial is not None and not own:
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

            # Another download, one retried just before it among them, holds
            # its destination.
            clash = self._clash(download)
            if clash is not None:
                results.append({
                    "download_id": download.id,
                    "status": "skipped",
                    "reason": clash,
                })
                skipped += 1
                continue

            # Reset status and schedule download
            try:
                download.status = DOWNLOAD_COMMANDS[DownloadCommand.RETRY].target
                download.error = None
                _clear_verification(download)
                self.database.update_download(download)

                self._start_task(
                    download, self.config or DownloadConfig(), owns_partial_file=own
                )
                self._telemetry_collector.remove_download(download.id)
                self._publish_download(EventType.RESUMED, download.id)

                results.append({
                    "download_id": download.id,
                    "status": "submitted",
                })
                submitted += 1
            except Exception as e:
                # One download that cannot be retried does not stop the rest.
                logger.exception("Could not retry download %s", download.id)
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
        While a stop waits it is refused (503).
        """
        refused = self._stopping()
        if refused is not None:
            return refused
        if not self.database:
            return {"error": {"code": 500, "message": "Database not initialized"}}

        results = []
        eligible = 0
        resumed = 0
        skipped = 0
        failed = 0

        # Every download the commands' table lets resume: the paused ones.
        downloads = self.database.list_downloads()
        paused_downloads = [d for d in downloads if d.allows(DownloadCommand.RESUME)]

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

            # Another download holds its destination.
            clash = self._clash(download)
            if clash is not None:
                results.append({
                    "download_id": download.id,
                    "status": "skipped",
                    "reason": clash,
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

            # Try to schedule resume; its own partial file, as resume_download.
            try:
                _, own = _unresumable_file(download)
                self._start_task(
                    download, self.config or DownloadConfig(), owns_partial_file=own
                )

                download.status = DOWNLOAD_COMMANDS[DownloadCommand.RESUME].target
                self.database.update_download(download)
                self._telemetry_collector.remove_download(download.id)
                self._publish_download(EventType.RESUMED, download.id)

                results.append({
                    "download_id": download.id,
                    "status": "resumed",
                })
                resumed += 1
            except Exception as e:
                # One download that cannot be resumed does not stop the rest.
                logger.exception("Could not resume download %s", download.id)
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

        Verify the file of every completed, verified, failed or cancelled
        download. A failed or cancelled one with no file of its own at its
        destination (a 404, one cancelled before it wrote a file, a folder, an
        empty file, one that failed as a file it did not write was there) has
        nothing to check: it is skipped, not failed, and left as it was. Every
        file checked is recorded as verify records it
        (:meth:`_verify_single_download`).
        """
        if not self.database:
            return {"error": {"code": 500, "message": "Database not initialized"}}

        results = []
        verified = 0
        invalid_checksums = 0
        size_mismatches = 0
        missing_files = 0
        inaccessible = 0
        ineligible = 0
        skipped = 0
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

            reason = _no_file_reason(download)
            if reason is not None:
                skipped += 1
                results.append({
                    "download_id": download.id,
                    "verified": False,
                    "status": "skipped",
                    "reason": reason,
                })
                continue

            result = self._verify_single_download(download)

            if result.get("verified"):
                verified += 1
            elif result.get("missing_file"):
                missing_files += 1
            elif result.get("inaccessible"):
                inaccessible += 1
            elif result.get("size_mismatch"):
                size_mismatches += 1
            elif result.get("checksum_mismatch") or result.get("sha256_changed"):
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
                "size_mismatches": size_mismatches,
                "missing_files": missing_files,
                "inaccessible": inaccessible,
                "ineligible": ineligible,
                "skipped": skipped,
                "errors": errors,
            }
        }

    def bulk_pause_downloads(self, params: dict) -> dict:
        """Handle BULK_PAUSE_DOWNLOADS request.

        Pause every downloading download as ``pause`` pauses one: its task is
        stopped and it is recorded paused. A running download used to be
        skipped as ``already paused or not active``, and none was paused (#45).
        """
        if not self.database:
            return {"error": {"code": 500, "message": "Database not initialized"}}

        results = []
        eligible = 0
        paused = 0
        skipped = 0
        failed = 0

        # Of the downloads the commands' table lets pause, the downloading
        # ones: --all leaves a pending one to start.
        downloads = self.database.list_downloads()
        downloading_downloads = [
            d
            for d in downloads
            if d.allows(DownloadCommand.PAUSE)
            and d.status == DownloadStatus.DOWNLOADING
        ]

        for download in downloading_downloads:
            eligible += 1
            try:
                self._pause(download)
                results.append({
                    "download_id": download.id,
                    "status": "paused",
                })
                paused += 1
            except Exception as e:
                # One download that cannot be paused does not stop the rest.
                logger.exception("Could not pause download %s", download.id)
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
        """Verify one download's file for verify --all, with verify's checks.

        Each is recorded as verify records it: any failure (a missing,
        inaccessible, empty or unreadable file, something that is not a file, a
        size or SHA-256 that is not the download's) marks the download failed
        and says why, so list and info never show it verified after an earlier
        pass, and a pass clears an earlier failure's reason (#65). A failure
        never writes the file's size or SHA-256 into the record.
        """
        destination = Path(download.output_path)

        try:
            exists = destination.exists()
            stat_result = destination.stat() if exists else None
        except OSError as e:
            self._record_verify_failure(
                download, f"Cannot access destination file: {e}"
            )
            return {
                "verified": False,
                "inaccessible": True,
                "error": str(e),
            }

        if not exists:
            self._record_verify_failure(
                download, f"Destination file does not exist: {destination}"
            )
            return {
                "verified": False,
                "missing_file": True,
                "size": 0,
                "sha256": None,
            }

        # Something that is not a file, and an empty file unless the download's
        # file has 0 bytes, fail as verify fails them.
        size = stat_result.st_size
        if not stat.S_ISREG(stat_result.st_mode):
            reason = f"Destination is not a file: {destination}"
            self._record_verify_failure(download, reason)
            return {
                "verified": False,
                "error": reason,
            }
        if size == 0 and _expected_size(download) != 0:
            reason = "Destination file is empty"
            self._record_verify_failure(download, reason)
            return {
                "verified": False,
                "error": reason,
                "size": 0,
            }

        try:
            sha256 = self._sha256_stream(destination, size)
        except OSError as e:
            reason = _unreadable(e)
            self._record_verify_failure(download, reason)
            return {
                "verified": False,
                "error": reason,
                "size": size,
            }

        failure = _integrity_failure(download, size, sha256)
        if failure is not None:
            reason = failure.pop("verification_error")
            self._record_verify_failure(download, reason)
            return {
                "verified": False,
                **failure,
                "error": reason,
                "sha256": sha256,
                "expected_sha256": download.expected_sha256,
                "size": size,
            }

        download.actual_size = size
        download.downloaded_bytes = size
        download.sha256 = sha256
        download.verified_at = int(time.time())
        download.status = DownloadStatus.VERIFIED
        download.verification_error = None
        self._persist_verification(download)

        return {
            "verified": True,
            "sha256": sha256,
            "size": size,
        }


def _held_by(path: Path, holder: tuple[int, DownloadStatus]) -> str:
    """Words for ``path`` held by another download, ``holder`` its id and
    status: ``same.bin is already the destination of download 3
    (downloading)``."""
    download_id, status = holder
    return (
        f"{path} is already the destination of download {download_id} "
        f"({status.value})"
    )


def _no_file_reason(download: Download) -> str | None:
    """Why verify --all skips this download, or None when it checks its file.

    A failed or cancelled download with no file of its own at its destination
    has nothing to check: nothing there (a 404, one cancelled before it wrote a
    file), something that is not a file (a folder refused as the destination),
    or an empty file (a server that closed before the first byte) when the
    download's file has more than 0 bytes or an unknown size. A completed or
    verified one whose file is gone is checked, and is a missing file.

    So is one a verify failed after its file passed a verify or its transfer
    completed (a failed transfer says why in ``error``): it had a file of its
    own, so a file still gone is still missing, not skipped once a verify has
    failed it (#65).

    One that failed before writing a file, as a file it did not write was at
    its destination, has none of its own whatever is there now: it is skipped
    (#76).
    """
    if download.status not in (DownloadStatus.FAILED, DownloadStatus.CANCELLED):
        return None
    if _wrote_no_file(download):
        return "the download failed before writing a file of its own"
    if download.verification_error is not None and (
        download.verified_at is not None or download.error is None
    ):
        return None
    path = Path(download.output_path)
    try:
        if path.is_file():
            if path.stat().st_size > 0 or _expected_size(download) == 0:
                return None
            why = "its file is empty"
        elif path.exists():
            why = "its destination is not a file"
        else:
            why = "has no file"
    except OSError:
        # One that cannot be looked at is checked, and reported inaccessible.
        return None
    if download.status == DownloadStatus.FAILED:
        return f"the download failed and {why}"
    return f"the download was cancelled and {why}"


def _wrote_no_file(download: Download) -> bool:
    """Whether ``download`` failed before writing a file, a file it did not
    write being at its destination (another download's, one put there by hand
    or left after its record was flushed): that file is not its own, so verify
    and verify --all never take it as its own (#76)."""
    return download.status == DownloadStatus.FAILED and (
        download.error or ""
    ).startswith(DESTINATION_TAKEN)


def _unresumable_file(download: Download) -> tuple[Path | None, bool]:
    """The file with bytes at ``download``'s destination that a retry or a
    resume cannot resume, the download having no ETag or Last-Modified to
    check it with, and whether it is the download's own partial file;
    ``(None, False)`` when there is no such file.

    The download's own is the one its record's downloaded bytes say it
    wrote, as a transfer cancelled, paused or cut part-way leaves it: the
    retry or the resume starts the file over, as it would have done with no
    file there, and the downloader writes over it only once the server sends
    the file, so a link that no longer serves leaves it as it was (#69). Any
    other, as a file of the user's, is never overwritten.
    """
    path = download.output_path
    if not path or download.etag or download.last_modified or not path.exists():
        return None, False
    size = path.stat().st_size
    if size == 0:
        return None, False
    return path, path.is_file() and size == download.downloaded_bytes


def _clear_verification(download: Download) -> None:
    """Drop what verifies recorded of ``download``'s file, as a retry
    downloads it again: a failed verify's error, and the time, SHA-256 and
    size of the last passing one, which would have shown the new file as
    failed or verified before any verify of it, and been the SHA-256 and the
    size (with no known total) the next verify compares it with, failing a
    file the server changed (#69). The expected SHA-256 given to verify
    stays: it is what the file must be."""
    download.verification_error = None
    download.verified_at = None
    download.sha256 = None
    download.actual_size = None


def _verification_values(download: Download) -> tuple:
    """The values a verification writes into a download's record, the time of
    its pass (``verified_at``) aside."""
    return (
        download.status,
        download.sha256,
        download.expected_sha256,
        download.actual_size,
        download.downloaded_bytes,
        download.verification_error,
    )


def _expected_size(download: Download) -> int | None:
    """The size the download's file must have: its ``total_bytes``, else the
    size its last passing verify recorded, else None (unknown)."""
    if download.total_bytes is not None:
        return download.total_bytes
    return download.actual_size


def _unreadable(exc: OSError) -> str:
    """Why verify, or verify --all, could not read a download's file."""
    return f"Cannot read destination file for verification: {exc}"


def _integrity_failure(download: Download, size: int, sha256: str) -> dict | None:
    """Why a file of ``size`` bytes with this SHA-256 is not the download's,
    or None when it matches every reference the record holds.

    The size must be the download's ``total_bytes``, or when that is unknown
    the size its last passing verify recorded. The SHA-256 must be the
    expected one when one is given, else the one its last passing verify
    recorded. The answer has ``verification_error``, which says why, and one
    flag: ``size_mismatch``, ``checksum_mismatch`` (the expected SHA-256) or
    ``sha256_changed`` (the recorded one, given as ``stored_sha256``).
    """
    expected_size = _expected_size(download)
    if expected_size is not None and size != expected_size:
        return {
            "size_mismatch": True,
            "expected_size": expected_size,
            "verification_error": (
                f"Size mismatch: expected {expected_size} bytes, the file has {size}"
            ),
        }
    if download.expected_sha256:
        if sha256 != download.expected_sha256:
            return {
                "checksum_mismatch": True,
                "verification_error": "SHA-256 checksum mismatch",
            }
    elif download.sha256 and sha256 != download.sha256:
        return {
            "sha256_changed": True,
            "stored_sha256": download.sha256,
            "verification_error": "SHA-256 changed since the last verify",
        }
    return None


def _chunk_state(chunk: ChunkTelemetry) -> ChunkState:
    """A chunk's live telemetry as the stream shows it."""
    return ChunkState(
        id=chunk.id,
        start_byte=chunk.start_byte,
        end_byte=chunk.end_byte,
        downloaded_bytes=chunk.downloaded_bytes,
        status=chunk.status,
        retries=chunk.retries,
        error=chunk.error,
    )

