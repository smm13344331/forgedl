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

Every dropped event is counted (:attr:`EventStream.dropped`). A warning says
when a subscriber starts to lose events, and another how many it lost once it
resyncs or goes: a client that has stopped reading does not write a warning
per event.

Everything here runs on the service's event loop: :meth:`EventStream.publish`
and :meth:`EventStream.subscribe` are plain calls made from it, so a snapshot
and the events published after it are always in order. (A publish from
another thread is handed to the loop.)
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Hashable

from .events import STREAM_VERSION, EventBody, EventType, Snapshot, encode_event
from .framing import encode_frame
from .ipc import IPC_TYPE_EVENT

logger = logging.getLogger(__name__)

# Writes one frame to a subscriber's connection.
Send = Callable[[bytes], Awaitable[None]]


class _Subscriber:
    """One subscribed connection: its sequence, its queue and its writer task.

    ``dropped`` counts every event it lost; ``unreported`` those lost since
    the last warning that gave their number.
    """

    def __init__(self, send: Send, limit: int) -> None:
        self.send = send
        self.queue: asyncio.Queue[bytes] = asyncio.Queue(maxsize=limit)
        self.last_seq = 0
        self.dropped = 0
        self.unreported = 0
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
    # How long close() waits, in all, for the writers to send what is queued.
    CLOSE_WAIT = 0.5

    def __init__(
        self, snapshot: Callable[[], Snapshot], queue_limit: int | None = None
    ) -> None:
        self._snapshot = snapshot
        self._queue_limit = queue_limit or self.QUEUE_LIMIT
        self._subscribers: dict[Hashable, _Subscriber] = {}
        self._loop: asyncio.AbstractEventLoop | None = None
        self._dropped = 0

    @property
    def subscriber_count(self) -> int:
        return len(self._subscribers)

    @property
    def dropped(self) -> int:
        """How many events were dropped, for every subscriber, since the start."""
        return self._dropped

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
            _report_drops(key, subscriber, "it asked for a fresh snapshot")
            subscriber.clear()
        seq = subscriber.next_seq()
        body = self._snapshot()
        subscriber.queue.put_nowait(_frame(EventType.SNAPSHOT, body.to_wire(), seq))
        return seq

    def unsubscribe(self, key: Hashable) -> None:
        """Forget the connection ``key`` and stop its writer task."""
        subscriber = self._subscribers.pop(key, None)
        if subscriber is None:
            return
        _report_drops(key, subscriber, "its connection went")
        if subscriber.task is not None:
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
        for key, subscriber in list(self._subscribers.items()):
            seq = subscriber.next_seq()
            frame = _frame(event_type, data, seq)
            try:
                subscriber.queue.put_nowait(frame)
            except asyncio.QueueFull:
                # The client sees the gap in the numbers and resyncs.
                self._drop(key, subscriber, event_type, seq)

    def _drop(
        self, key: Hashable, subscriber: _Subscriber, event_type: EventType, seq: int
    ) -> None:
        """Count an event dropped for a subscriber; warn at the first of a run."""
        self._dropped += 1
        subscriber.dropped += 1
        subscriber.unreported += 1
        if subscriber.unreported == 1:
            logger.warning(
                "Subscriber %s is not keeping up: its queue holds %d frames, so "
                "its events are dropped from %s event %d until it asks for a "
                "fresh snapshot",
                key,
                self._queue_limit,
                event_type.value,
                seq,
            )

    async def close(self) -> None:
        """Stop every subscriber's writer task, once it has sent the frames
        queued for it, or after :attr:`CLOSE_WAIT` in all.

        A stop publishes the record of each download it paused just before
        it closes the stream: a client that misses them took the downloads
        for running still."""
        subscribers = list(self._subscribers.items())
        self._subscribers.clear()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.CLOSE_WAIT
        for _key, subscriber in subscribers:
            while (
                not subscriber.queue.empty()
                and subscriber.task is not None
                and not subscriber.task.done()
                and loop.time() < deadline
            ):
                await asyncio.sleep(0.01)
        for key, subscriber in subscribers:
            _report_drops(key, subscriber, "the stream closed")
            if subscriber.task is not None:
                subscriber.task.cancel()
        for _key, subscriber in subscribers:
            if subscriber.task is not None:
                try:
                    await subscriber.task
                except asyncio.CancelledError:
                    pass  # stopped, as asked

    async def _pump(self, key: Hashable, subscriber: _Subscriber) -> None:
        """Write the subscriber's frames in order until its connection goes."""
        try:
            while True:
                frame = await subscriber.queue.get()
                await subscriber.send(frame)
        except (ConnectionError, OSError, asyncio.TimeoutError):
            pass  # the connection went
        except Exception:
            # A writer that failed sends nothing more: forget the subscriber,
            # rather than queue frames no task writes.
            logger.exception("The event writer for subscriber %s failed", key)
        if self._subscribers.get(key) is subscriber:
            del self._subscribers[key]
            _report_drops(key, subscriber, "its connection went")


def _report_drops(key: Hashable, subscriber: _Subscriber, why: str) -> None:
    """Warn how many events the subscriber lost since the last such warning."""
    if subscriber.unreported:
        logger.warning(
            "Subscriber %s lost %d events (%d in all) before %s",
            key,
            subscriber.unreported,
            subscriber.dropped,
            why,
        )
        subscriber.unreported = 0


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
