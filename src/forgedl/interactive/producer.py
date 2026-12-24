"""Background producer: the service's event stream -> immutable :class:`AppState`.

This module runs a **single producer thread** that owns all network I/O to the
background service. It keeps the render and command loops completely free of
blocking socket operations.

Responsibilities:

- Ensure the background service is running (:class:`ServiceLifecycle`).
- Connect the IPC client and subscribe to the service's event stream
  (:mod:`forgedl.service.events`): a snapshot of every download with its
  chunks, then one typed event per change, each with a sequence number.
- Fold each event into the downloads (:class:`StreamState`) and publish an
  immutable :class:`AppSnapshot` to the shared :class:`AppState`.
- When a sequence number is skipped (an event was lost), ask the service for a
  fresh snapshot instead of going on from a list that misses a change.
- When the service goes (it died or restarts), show the app disconnected and
  reconnect with a capped backoff; the new subscription's snapshot rebuilds
  the list.

The loop never blocks input or rendering: it reads events with a bounded
timeout and yields between them.

The command interface must never touch the socket directly; it hands parsed
commands to the injected ``CommandExecutor``, which calls back into the IPC
client via :meth:`ServiceProducer.submit`.
"""

from __future__ import annotations

import concurrent.futures
import threading
import time

from ..service.events import EventDecoder, Outcome, StreamState
from ..service.lifecycle import ServiceLifecycle
from .app_state import AppSnapshotBuilder, AppState

# The reconnect backoff: the first wait after the connection goes, doubled
# after each failed attempt up to the cap.
RECONNECT_FIRST = 0.25
RECONNECT_CAP = 5.0

# How long one read of the event queue waits, so the loop sees a stop soon.
_READ_TIMEOUT = 0.25
# How long the first connect waits for the snapshot before the app starts.
_SNAPSHOT_WAIT = 2.0
_SUBSCRIBE_TIMEOUT = 5.0

NOT_CONNECTED = "Could not connect to the Forge-DL service; retrying."
CONNECTION_LOST = "Lost the connection to the service; reconnecting."


def next_backoff(delay: float, cap: float = RECONNECT_CAP) -> float:
    """The wait before the next reconnect attempt, after one failed."""
    return min(cap, delay * 2)


class ServiceProducer:
    """Owns all service I/O and publishes immutable snapshots.

    :param app_state: The shared, immutable snapshot bus.
    :param lifecycle: Service lifecycle manager (socket paths, start/stop).
    :param ipc_client: The :class:`~forgedl.service.client.IPCClient`.
    :param decoder: Decodes the stream (skips and logs what it cannot read).
    :param reconnect_first: The first wait after the connection goes.
    :param reconnect_cap: The longest wait between reconnect attempts.
    """

    def __init__(
        self,
        app_state: AppState,
        lifecycle: ServiceLifecycle,
        ipc_client,
        *,
        decoder: EventDecoder | None = None,
        reconnect_first: float = RECONNECT_FIRST,
        reconnect_cap: float = RECONNECT_CAP,
    ) -> None:
        self._state = app_state
        self._lifecycle = lifecycle
        self._ipc = ipc_client
        self._stream = StreamState(decoder)
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._reconnect_first = reconnect_first
        self._reconnect_cap = reconnect_cap
        self._delay = reconnect_first
        self._next_attempt = 0.0
        self._subscribed = False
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
        """Connect, subscribe and apply the first snapshot.

        Waits up to two seconds for the snapshot. When the service cannot be
        reached, the app shows it disconnected and the producer loop keeps
        trying (:meth:`start`).
        """
        if not self._open():
            self._lost(NOT_CONNECTED)
            return False
        deadline = time.monotonic() + _SNAPSHOT_WAIT
        while not self._stream.synced:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            message = self._ipc.read_event(timeout=remaining)
            if message is None:
                break
            self._handle(message)
        return True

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
        try:
            self._ipc.disconnect()
        except Exception:
            pass

    # -- connection ------------------------------------------------------
    def _open(self) -> bool:
        """Connect the client and subscribe; the snapshot follows."""
        try:
            self._ipc.clear_events()  # what a connection that went left behind
            self._stream.reset()
            if not self._ipc.connect():
                return False
            error = self._ipc.subscribe(timeout=_SUBSCRIBE_TIMEOUT)
        except Exception:
            error = "subscribe failed"
        if error is not None:
            self._ipc.disconnect()
            return False
        self._subscribed = True
        self._delay = self._reconnect_first
        self._state.set_connection(service_connected=True, last_error=None)
        return True

    def _lost(self, reason: str) -> None:
        """Show the app disconnected and schedule the next attempt."""
        self._subscribed = False
        self._next_attempt = time.monotonic() + self._delay
        self._state.set_connection(service_connected=False, last_error=reason)

    def _reconnect(self) -> None:
        """Try once to reconnect; after a failure, wait longer (up to the cap)."""
        if self._open():
            return
        self._delay = next_backoff(self._delay, self._reconnect_cap)
        self._next_attempt = time.monotonic() + self._delay

    # -- producer loop ---------------------------------------------------
    def _loop(self) -> None:
        while not self._stop.is_set():
            if not self._subscribed:
                wait = self._next_attempt - time.monotonic()
                if wait > 0:
                    self._stop.wait(timeout=min(wait, _READ_TIMEOUT))
                else:
                    self._reconnect()
                continue

            try:
                message = self._ipc.read_event(timeout=_READ_TIMEOUT)
            except Exception:
                message = None
            if message is not None:
                self._handle(message)
            elif not self._ipc.is_connected():
                # Every event the connection delivered has been applied.
                self._lost(CONNECTION_LOST)

    def _handle(self, message: dict) -> None:
        """Apply one stream message; ask for a snapshot after a gap."""
        outcome = self._stream.receive(message)
        if outcome is Outcome.APPLIED:
            self._publish()
        elif outcome is Outcome.GAP:
            self._request_snapshot()

    def _request_snapshot(self) -> None:
        """Subscribe again: the service answers with a fresh snapshot.

        Until it arrives no event is applied. When the request fails, the
        connection is dropped and the reconnect brings a snapshot instead.
        """
        try:
            error = self._ipc.subscribe(timeout=_SUBSCRIBE_TIMEOUT)
        except Exception:
            error = "subscribe failed"
        if error is not None:
            self._ipc.disconnect()

    def _publish(self) -> None:
        self._state.publish(
            AppSnapshotBuilder.from_stream(
                self._stream.ordered(), connection=self._state.snapshot.connection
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
