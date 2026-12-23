"""Background producer: IPC + telemetry -> immutable :class:`AppState`.

This module runs a **single producer thread** that owns all network I/O to the
background service. It keeps the render and command loops completely free of
blocking socket operations.

Responsibilities:

- Ensure the background service is running (:class:`ServiceLifecycle`).
- Connect the IPC client and the dedicated telemetry client.
- Drain the initial ``INITIAL_SYNC`` event.
- Loop, forever, reading:
    * IPC lifecycle/progress events from the IPC reader queue, and
    * telemetry snapshots from the telemetry socket (the live progress source),
  and
    * periodically issuing ``LIST_DOWNLOADS`` as an authoritative refresh.
  Every new set of downloads is turned into an immutable
  :class:`AppSnapshot` and published to the shared :class:`AppState`.

The loop never blocks input or rendering: telemetry reads use a bounded
``read_snapshot`` timeout and the loop yields frequently enough that input stays
responsive even under IPC bursts.

The command interface must never touch the socket directly; it hands parsed
commands to the injected ``CommandExecutor``, which calls back into the IPC
client via ``execute``.
"""

from __future__ import annotations

import concurrent.futures
import threading
import time
from dataclasses import replace as dataclass_replace
from pathlib import Path
from typing import Optional

from .app_state import (
    AppSnapshot,
    AppState,
    AppSnapshotBuilder,
    DownloadView,
)
from ..service.lifecycle import ServiceLifecycle
from ..service.ipc import IPCClient
from ..service.telemetry import TelemetryClient

# Lifecycle / progress event types understood from the IPC stream.
_INITIAL_SYNC = "INITIAL_SYNC"
_PROGRESS = "DOWNLOAD_PROGRESS"
_COMPLETE = "DOWNLOAD_COMPLETE"
_ERROR = "DOWNLOAD_ERROR"
_PAUSED = "DOWNLOAD_PAUSED"

# Authoritative refresh cadence (seconds).
_LIST_INTERVAL = 2.0
# Bounded telemetry read so a stalled socket can never stall the producer loop.
_TELEMETRY_READ_TIMEOUT = 0.4


class ServiceProducer:
    """Owns all service I/O and publishes immutable snapshots.

    :param app_state: The shared, immutable snapshot bus.
    :param lifecycle: Service lifecycle manager (socket paths, start/stop).
    :param ipc_client: The :class:`AsyncIPCClient` (from ``forgedl.dashboard``).
    :param telemetry_client: The :class:`TelemetryClient` for the telemetry socket.
    """

    def __init__(
        self,
        app_state: AppState,
        lifecycle: ServiceLifecycle,
        ipc_client,
        telemetry_client,
    ) -> None:
        self._state = app_state
        self._lifecycle = lifecycle
        self._ipc = ipc_client
        self._telemetry = telemetry_client
        self._thread: Optional[threading.Thread] = None
        self._stop = threading.Event()
        self._list_interval = _LIST_INTERVAL
        self._telemetry_read_timeout = _TELEMETRY_READ_TIMEOUT
        self._connected = False
        # Shared worker pool for command round-trips. The command executor
        # runs every command here (off the ptk event-loop thread), so a slow
        # request can never block typing or stop the render loop.
        self._pool: concurrent.futures.ThreadPoolExecutor | None = None

    # -- lifecycle -------------------------------------------------------
    def ensure_service(self) -> bool:
        """Ensure the background service is running."""
        if not self._lifecycle.is_service_running():
            success, error = self._lifecycle.start_detached_service()
            if not success:
                return False
        return True

    def connect(self) -> bool:
        """Connect IPC + telemetry and drain the initial sync event."""
        ipc_ok = self._ipc.connect()
        telemetry_ok = self._telemetry.connect()
        if not ipc_ok and not telemetry_ok:
            self._state.set_connection(
                service_connected=False,
                telemetry_connected=False,
                last_error="Could not connect to the Forge-DL service.",
            )
            return False

        # Drain the INITIAL_SYNC event (authoritative initial state) if one was
        # sent by the server on connect. Do NOT overwrite the connection status
        # just because no INITIAL_SYNC arrived -- keep whatever connect()
        # already published.
        initial = self._ipc.read_event(timeout=2.0)
        if initial and initial.get("event") == _INITIAL_SYNC:
            downloads = initial.get("data", {}).get("downloads", [])
            if downloads:
                self._state.publish(
                    AppSnapshotBuilder.from_downloads_dicts(downloads)
                )
            else:
                self._state.publish(
                    AppSnapshot(
                        downloads=(),
                        connection=self._state.snapshot.connection,
                    )
                )

        self._connected = ipc_ok or telemetry_ok
        self._state.set_connection(
            service_connected=ipc_ok,
            telemetry_connected=telemetry_ok,
            last_error=None if (ipc_ok or telemetry_ok) else "No service connection.",
        )
        return self._connected

    def start(self) -> None:
        """Start the producer loop and command pool in daemon threads."""
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._pool = concurrent.futures.ThreadPoolExecutor(max_workers=4)
        self._thread = threading.Thread(
            target=self._loop, name="forgedl-producer", daemon=True
        )
        self._thread.start()

    def run_on_pool(self, fn, *args, **kwargs):
        """Submit ``fn`` to the shared command pool, returning a Future.

        The executor's command methods (``execute``) run here, off the ptk
        event-loop thread. The Future is never cancelled; it completes on its
        own so callers can block on its result.
        """
        return self._pool.submit(fn, *args, **kwargs)

    def stop(self) -> None:
        """Stop the producer loop and disconnect."""
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=3.0)
        self._disconnect()

    def _disconnect(self) -> None:
        try:
            self._ipc.disconnect()
        except Exception:
            pass
        try:
            self._telemetry.disconnect()
        except Exception:
            pass

    # -- producer loop ---------------------------------------------------
    def _loop(self) -> None:
        last_list = 0.0

        while not self._stop.is_set():
            # 1) Drain any lifecycle / progress events from the IPC queue.
            self._drift_ipc_events()

            # 2) Read a telemetry snapshot (bounded). If present, it is the
            #    authoritative live progress source. Preserve the current
            #    connection status so telemetry updates don't reset it.
            snapshot = self._read_telemetry_snapshot()
            if snapshot is not None:
                current = self._state.snapshot
                self._state.publish(
                    AppSnapshot(
                        downloads=AppSnapshotBuilder.from_telemetry_payload(snapshot).downloads,
                        connection=current.connection,
                    )
                )
                last_list = 0.0

            # 3) Periodic authoritative refresh via LIST_DOWNLOADS.
            now = time.time()
            if now - last_list >= self._list_interval:
                self._authoritative_list()
                last_list = now

            if self._stop.is_set():
                break
            self._stop.wait(timeout=self._telemetry_read_timeout)

        self._state.set_connection(
            service_connected=self._ipc.is_connected(),
            telemetry_connected=self._telemetry.is_connected(),
            last_error=None,
        )

    def _drift_ipc_events(self) -> None:
        """Consume pending IPC events and fold them into the current snapshot.

        Lifecycle events (COMPLETE / ERROR / PAUSED) update only the affected
        download; progress events update the downloaded bytes/progress. This
        keeps IPC events in sync with the telemetry-driven snapshot.
        """
        import time

        while not self._stop.is_set():
            try:
                event = self._ipc.read_event(timeout=0.0)
            except Exception:
                break
            if event is None:
                break
            self._apply_ipc_event(event)

    def _apply_ipc_event(self, event: dict) -> None:
        event_type = event.get("event")
        data = event.get("data", {})
        current = self._state.snapshot

        if event_type == _INITIAL_SYNC:
            downloads = data.get("downloads", [])
            current = self._state.snapshot
            if downloads:
                self._state.publish(
                    AppSnapshot(
                        downloads=AppSnapshotBuilder.from_downloads_dicts(downloads).downloads,
                        connection=current.connection,
                    )
                )
            else:
                self._state.publish(
                    AppSnapshot(downloads=(), connection=current.connection)
                )
            return

        snapshot = self._state.snapshot
        affected_id = data.get("download_id")
        affected = snapshot.download(affected_id) if affected_id else None

        if event_type == _PROGRESS and affected is not None:
            updated = dataclass_replace(
                affected,
                downloaded_bytes=data.get("downloaded_bytes", affected.downloaded_bytes),
                status=data.get("status", affected.status),
                progress=data.get("progress", affected.progress),
                speed_bytes_per_sec=data.get("speed_bytes_per_sec", affected.speed_bytes_per_sec),
                updated_at=data.get("updated_at", affected.updated_at),
            )
            new_downloads = tuple(updated if d.id == affected_id else d for d in snapshot.downloads)
            self._state.publish(AppSnapshot(downloads=new_downloads, connection=snapshot.connection))
            return

        if event_type == _COMPLETE and affected is not None:
            updated = dataclass_replace(affected, status="completed", progress=100.0)
            new_downloads = tuple(updated if d.id == affected_id else d for d in snapshot.downloads)
            self._state.publish(AppSnapshot(downloads=new_downloads, connection=snapshot.connection))
            return

        if event_type == _ERROR and affected is not None:
            updated = dataclass_replace(affected, status="failed", error=data.get("error", "Unknown error"))
            new_downloads = tuple(updated if d.id == affected_id else d for d in snapshot.downloads)
            self._state.publish(AppSnapshot(downloads=new_downloads, connection=snapshot.connection))
            return

        if event_type == _PAUSED and affected is not None:
            updated = dataclass_replace(affected, status="paused")
            new_downloads = tuple(updated if d.id == affected_id else d for d in snapshot.downloads)
            self._state.publish(AppSnapshot(downloads=new_downloads, connection=snapshot.connection))
            return

    def _read_telemetry_snapshot(self) -> Optional[dict]:
        if not self._telemetry.is_connected():
            return None
        try:
            return self._telemetry.read_snapshot(timeout=self._telemetry_read_timeout)
        except Exception:
            return None

    def _authoritative_list(self) -> None:
        if not self._ipc.is_connected():
            return
        try:
            response, error = self._ipc.send_request("LIST_DOWNLOADS", {})
        except Exception:
            return
        if error or not response:
            return
        downloads = response.get("downloads", [])
        if downloads:
            current = self._state.snapshot
            self._state.publish(
                AppSnapshot(
                    downloads=AppSnapshotBuilder.from_list_payload(response).downloads,
                    connection=current.connection,
                )
            )

    # -- command submission (called from the command executor) -----------
    def submit(self, method: str, params: dict):
        """Send a single IPC request and return ``(result, error)``.

        The command executor runs this on a background thread, so a slow request
        (e.g. ``LIST_DOWNLOADS``) can never block the input/render loop.
        """
        if not self._ipc.is_connected():
            return None, "Not connected to service"
        try:
            return self._ipc.send_request(method, params)
        except Exception as exc:  # pragma: no cover - defensive
            return None, str(exc)
