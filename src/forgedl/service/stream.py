"""The service's side of the event stream: its subscribers.

A connection that sends ``SUBSCRIBE`` becomes a subscriber. It gets a
``snapshot`` of every download, then each event the service publishes, in
order, each with the next of the connection's sequence numbers. The events'
types and bodies are in :mod:`forgedl.service.events`.

Every subscriber has a bounded queue of frames and a task that writes them, so
a client that does not read holds up no one else. When a subscriber's queue is
full the event is dropped but its number is still used: the client sees the
gap and asks for a fresh snapshot (it subscribes again, which empties the
queue and puts the snapshot first).

Everything here runs on the service's event loop: :meth:`EventStream.publish`
and :meth:`EventStream.subscribe` are plain calls made from it, so a snapshot
and the events published after it are always in order. (A publish from
another thread is handed to the loop.)
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable, Hashable

from .events import STREAM_VERSION, EventBody, EventType, Snapshot, encode_event
from .framing import encode_frame
from .ipc import IPC_TYPE_EVENT

# Writes one frame to a subscriber's connection.
Send = Callable[[bytes], Awaitable[None]]


class _Subscriber:
    """One subscribed connection: its sequence, its queue and its writer task."""

    def __init__(self, send: Send, limit: int) -> None:
        self.send = send
        self.queue: asyncio.Queue[bytes] = asyncio.Queue(maxsize=limit)
        self.last_seq = 0
        self.dropped = 0
        self.task: asyncio.Task | None = None

    def next_seq(self) -> int:
        self.last_seq += 1
        return self.last_seq

    def clear(self) -> None:
        while True:
            try:
                self.queue.get_nowait()
            except asyncio.QueueEmpty:
                return


class EventStream:
    """Publishes the service's events to its subscribers.

    :param snapshot: Builds the ``snapshot`` a subscriber gets first: every
        download with its chunks.
    :param queue_limit: How many frames may wait for one subscriber before
        its events are dropped (and it resyncs).
    """

    QUEUE_LIMIT = 1000

    def __init__(
        self, snapshot: Callable[[], Snapshot], queue_limit: int | None = None
    ) -> None:
        self._snapshot = snapshot
        self._queue_limit = queue_limit or self.QUEUE_LIMIT
        self._subscribers: dict[Hashable, _Subscriber] = {}
        self._loop: asyncio.AbstractEventLoop | None = None

    @property
    def subscriber_count(self) -> int:
        return len(self._subscribers)

    def subscribe(self, key: Hashable, send: Send) -> int:
        """Subscribe the connection ``key`` (or resync it); return the
        snapshot's sequence number.

        The snapshot goes first; anything still queued for the connection is
        dropped, since the snapshot already holds it.
        """
        subscriber = self._subscribers.get(key)
        if subscriber is None:
            self._loop = asyncio.get_running_loop()
            subscriber = _Subscriber(send, self._queue_limit)
            subscriber.task = self._loop.create_task(self._pump(key, subscriber))
            self._subscribers[key] = subscriber
        else:
            subscriber.clear()
        seq = subscriber.next_seq()
        body = self._snapshot()
        subscriber.queue.put_nowait(_frame(EventType.SNAPSHOT, body.to_wire(), seq))
        return seq

    def unsubscribe(self, key: Hashable) -> None:
        """Forget the connection ``key`` and stop its writer task."""
        subscriber = self._subscribers.pop(key, None)
        if subscriber is not None and subscriber.task is not None:
            subscriber.task.cancel()

    def publish(self, event_type: EventType, body: EventBody) -> None:
        """Queue one event for every subscriber, each with its next number.

        Called from another thread than the service's loop, it hands the event
        to the loop, since the queues belong to it.
        """
        if not self._subscribers:
            return
        if self._loop is not None and _running_loop() is not self._loop:
            self._loop.call_soon_threadsafe(self.publish, event_type, body)
            return
        data = body.to_wire()
        for subscriber in list(self._subscribers.values()):
            frame = _frame(event_type, data, subscriber.next_seq())
            try:
                subscriber.queue.put_nowait(frame)
            except asyncio.QueueFull:
                subscriber.dropped += 1  # the client sees the gap and resyncs

    async def close(self) -> None:
        """Stop every subscriber's writer task."""
        subscribers = list(self._subscribers.values())
        self._subscribers.clear()
        for subscriber in subscribers:
            if subscriber.task is not None:
                subscriber.task.cancel()
        for subscriber in subscribers:
            if subscriber.task is not None:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await subscriber.task

    async def _pump(self, key: Hashable, subscriber: _Subscriber) -> None:
        """Write the subscriber's frames in order until its connection goes."""
        try:
            while True:
                frame = await subscriber.queue.get()
                await subscriber.send(frame)
        except (ConnectionError, OSError, asyncio.TimeoutError):
            if self._subscribers.get(key) is subscriber:
                del self._subscribers[key]


def _running_loop() -> asyncio.AbstractEventLoop | None:
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


def _frame(event_type: EventType, data: dict, seq: int) -> bytes:
    return encode_frame(
        IPC_TYPE_EVENT, encode_event(event_type, data, seq, STREAM_VERSION)
    )


__all__ = ["EventStream"]
