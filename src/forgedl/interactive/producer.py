"""The app's service I/O: the service's event stream -> immutable :class:`AppState`.

The producer owns every exchange between the interactive app and the
background service, and runs it as asyncio tasks on prompt_toolkit's loop:
one task reads the stream, and each command the user sends is a task of its
own (:meth:`ServiceProducer.spawn`). It starts no thread and runs nothing in an
executor, so the app's state changes only on the loop, and a slow or hung
request waits in its own task while input and redraw go on.

It reaches the service only through the client API's async form
(:class:`forgedl.api.AsyncEventStream`, :class:`forgedl.api.AsyncServiceAPI`).
Responsibilities:

- Ensure the background service is running (:func:`forgedl.api.ensure_service`),
  before the loop starts.
- Connect and subscribe to the service's event stream
  (:mod:`forgedl.service.events`): a snapshot of every download with its
  chunks, then one typed event per change, each with a sequence number.
- Fold each event into the downloads (:class:`StreamState`) and publish an
  immutable :class:`AppSnapshot` to the shared :class:`AppState`, with
  whether a stop waits (the header's STOPPING).
- When a sequence number is skipped (an event was lost), ask the service for a
  fresh snapshot instead of going on from a list that misses a change.
- When the service goes (it died or restarts), show the app disconnected and
  reconnect with a capped backoff; the new subscription's snapshot rebuilds
  the list.
- On exit (:meth:`ServiceProducer.stop`), cancel and await every task it
  started, also while it waits to reconnect, and close the connection.

The command interface never touches the socket; the app's command executor
sends each command through :attr:`ServiceProducer.api`, on the producer's
connection, in a task the producer owns.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Coroutine
from dataclasses import replace
from typing import Any

from ..api import AsyncEventStream, AsyncServiceAPI, ServiceError, ensure_service
from ..service.events import EventDecoder, Outcome, StreamState
from ..service.lifecycle import ServiceLifecycle
from .app_state import AppSnapshotBuilder, AppState

logger = logging.getLogger(__name__)

# The reconnect backoff: the first wait after the connection goes, doubled
# after each failed attempt up to the cap.
RECONNECT_FIRST = 0.25
RECONNECT_CAP = 5.0

# How long the first connect waits for the snapshot before the app starts.
_SNAPSHOT_WAIT = 2.0
_SUBSCRIBE_TIMEOUT = 5.0

NOT_CONNECTED = "Could not connect to the Forge-DL service; retrying."
CONNECTION_LOST = "Lost the connection to the service; reconnecting."


def next_backoff(delay: float, cap: float = RECONNECT_CAP) -> float:
    """The wait before the next reconnect attempt, after one failed."""
    return min(cap, delay * 2)


class ServiceProducer:
    """Owns the app's service I/O, as tasks on its loop, and publishes snapshots.

    :param app_state: The shared, immutable snapshot bus.
    :param lifecycle: Service lifecycle manager (socket paths, start/stop).
    :param ipc_client: The connection: an :class:`~forgedl.api.AsyncEventStream`,
        or the :class:`~forgedl.service.async_client.AsyncIPCClient` (or a
        stand-in) one is made around.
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
        if not isinstance(ipc_client, AsyncEventStream):
            ipc_client = AsyncEventStream(ipc_client)
        self._ipc = ipc_client
        # The commands' requests, sent on the subscribed connection.
        self.api = AsyncServiceAPI(send=self._ipc.send)
        self._stream = StreamState(decoder)
        self._reader: asyncio.Task | None = None  # reads the stream
        self._tasks: set[asyncio.Task] = set()  # the commands' tasks
        self._reconnect_first = reconnect_first
        self._reconnect_cap = reconnect_cap
        self._delay = reconnect_first
        self._next_attempt = 0.0
        self._subscribed = False

    # -- lifecycle -------------------------------------------------------
    def ensure_service(self) -> bool:
        """Ensure the background service is running.

        It blocks while the service starts, so the app calls it before its
        loop runs.
        """
        try:
            ensure_service(self._lifecycle)
        except ServiceError:
            return False
        return True

    async def connect(self) -> bool:
        """Connect, subscribe and apply the first snapshot.

        Waits up to two seconds for the snapshot. When the service cannot be
        reached, the app shows it disconnected and the stream task keeps
        trying (:meth:`start`).
        """
        if not await self._open():
            self._lost(NOT_CONNECTED)
            return False
        deadline = time.monotonic() + _SNAPSHOT_WAIT
        while not self._stream.synced:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            message = await self._ipc.read_event(timeout=remaining)
            if message is None:
                break
            await self._handle(message)
        return True

    def start(self) -> None:
        """Start the stream task on the running loop."""
        if self._reader is not None and not self._reader.done():
            return
        self._reader = asyncio.get_running_loop().create_task(
            self._run(), name="forgedl-stream"
        )

    def spawn(self, coro: Coroutine[Any, Any, Any]) -> asyncio.Task:
        """Run ``coro`` (a command) as a task on the running loop.

        The producer keeps the task until it ends, and :meth:`stop` cancels it
        if it has not.
        """
        task = asyncio.get_running_loop().create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    def pending_tasks(self) -> list[asyncio.Task]:
        """The producer's tasks that have not ended: the stream's and the
        commands'."""
        tasks = [*self._tasks, self._reader]
        return [task for task in tasks if task is not None and not task.done()]

    async def stop(self) -> None:
        """Cancel and await every task the producer started, then disconnect."""
        tasks = self.pending_tasks()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._reader = None
        self._tasks.clear()
        await self._ipc.disconnect()

    # -- connection ------------------------------------------------------
    async def _open(self) -> bool:
        """Connect the client and subscribe; the snapshot follows."""
        self._stream.reset()
        try:
            if not await self._ipc.connect():
                return False
            await self._ipc.subscribe(timeout=_SUBSCRIBE_TIMEOUT)
        except ServiceError as exc:
            # The app shows itself disconnected and tries again later.
            logger.info("Could not subscribe to the service's events: %s", exc)
            await self._ipc.disconnect()
            return False
        except Exception:
            # Not one of the client's own errors: a bug. The stream task must
            # not end on it, or the app would stop following the service.
            logger.exception("Connecting to the service failed")
            await self._ipc.disconnect()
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

    async def _reconnect(self) -> None:
        """Try once to reconnect; after a failure, wait longer (up to the cap)."""
        if await self._open():
            return
        self._delay = next_backoff(self._delay, self._reconnect_cap)
        self._next_attempt = time.monotonic() + self._delay

    # -- the stream task -------------------------------------------------
    async def _run(self) -> None:
        while True:
            if not self._subscribed:
                await asyncio.sleep(max(0.0, self._next_attempt - time.monotonic()))
                await self._reconnect()
                continue
            message = await self._ipc.read_event()
            if message is None:
                # The connection went, and every event it brought is applied.
                self._lost(CONNECTION_LOST)
                continue
            await self._handle(message)

    async def _handle(self, message: dict) -> None:
        """Apply one stream message; ask for a snapshot after a gap."""
        outcome = self._stream.receive(message)
        if outcome is Outcome.APPLIED:
            self._publish()
        elif outcome is Outcome.GAP:
            await self._request_snapshot()

    async def _request_snapshot(self) -> None:
        """Subscribe again: the service answers with a fresh snapshot.

        Until it arrives no event is applied. When the request fails, the
        connection is dropped and the reconnect brings a snapshot instead.
        """
        try:
            await self._ipc.subscribe(timeout=_SUBSCRIBE_TIMEOUT)
        except ServiceError as exc:
            logger.warning(
                "Could not ask for a fresh snapshot (%s): reconnecting", exc
            )
            await self._ipc.disconnect()
        except Exception:
            logger.exception("Asking for a fresh snapshot failed: reconnecting")
            await self._ipc.disconnect()

    def _publish(self) -> None:
        connection = replace(
            self._state.snapshot.connection, service_stopping=self._stream.stopping
        )
        self._state.publish(
            AppSnapshotBuilder.from_stream(self._stream.ordered(), connection=connection)
        )
