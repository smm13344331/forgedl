"""The asyncio client for the service's IPC socket.

:class:`AsyncIPCClient` is the async form of
:class:`~forgedl.service.client.IPCClient`: the same frames, requests, replies
and event stream, read and written with asyncio streams on the caller's loop.
The interactive app uses it through the client API
(:class:`forgedl.api.AsyncEventStream`), so its service I/O runs as tasks on
prompt_toolkit's loop; the CLI keeps the synchronous client.

A connection has one reader task. It reads every frame the service sends and
hands it on:

- a reply (``IPC_TYPE_RESPONSE``) goes to the request with the same ``id``;
- an event of the service's event stream (``IPC_TYPE_EVENT``, sent once the
  connection subscribes; :mod:`forgedl.service.events`) goes to the
  connection's queue, which :meth:`AsyncIPCClient.read_event` drains.

Requests may be sent from several tasks at once. When the service closes the
connection, every waiting request fails at once with "Connection closed", and
:meth:`AsyncIPCClient.read_event` returns the events that came before it, then
None.

The client starts no thread and runs nothing in an executor.

As the synchronous client's reader, the reader task drops a frame it cannot
hand on (not JSON, or of a type it does not know), counts it in
:attr:`AsyncIPCClient.dropped` and logs it as a warning; a dropped event
leaves a gap in the stream's numbers, and the reader of the stream asks for a
fresh snapshot at the next event.
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import logging
from pathlib import Path

from .client import (
    IPCConnectionLost,
    IPCError,
    IPCNotConnected,
    IPCTimeout,
    log_dropped_frame,
)
from .events import STREAM_VERSION, SUBSCRIBE
from .framing import FrameError, decode_payload, read_frame_async
from .ipc import DEFAULT_TIMEOUT, IPC_TYPE_EVENT, IPC_TYPE_RESPONSE, IPCProtocol

logger = logging.getLogger(__name__)

# How long a disconnect waits for the socket to close before it drops it.
_CLOSE_WAIT = 1.0

# Put in a connection's event queue after its last event.
_END = object()


class _Link:
    """One connection: its streams, its reader task, its waiting requests and
    the events it brought."""

    def __init__(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self.reader = reader
        self.writer = writer
        self.pending: dict[str, asyncio.Future] = {}
        self.events: asyncio.Queue = asyncio.Queue()
        self.write_lock = asyncio.Lock()  # one frame on the wire at a time
        self.reader_task: asyncio.Task | None = None
        self.lost = False  # the connection went
        self.drained = False  # read_event has returned its last event


class AsyncIPCClient:
    """A connection to the service's IPC socket, on the running asyncio loop.

    Every method runs on the loop that connected it.

    :param socket_path: The service's IPC socket
        (:meth:`ServiceLifecycle.get_socket_path`).
    """

    def __init__(self, socket_path: Path) -> None:
        self.socket_path = socket_path
        self._link: _Link | None = None  # the connection, while it is up
        self._last: _Link | None = None  # the newest connection, up or gone
        self._ids = itertools.count(1)
        # Frames from the service the reader dropped, on every connection.
        self.dropped = 0

    # -- connection ------------------------------------------------------
    async def connect(self, timeout: float = 5.0) -> bool:
        """Connect to the service and start the reader task.

        Returns ``False`` when the socket is missing or nothing listens.
        """
        if self.is_connected():
            return True
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_unix_connection(str(self.socket_path)), timeout
            )
        except (OSError, asyncio.TimeoutError):
            return False
        link = _Link(reader, writer)
        link.reader_task = asyncio.get_running_loop().create_task(
            self._read(link), name="forgedl-ipc-reader"
        )
        self._link = self._last = link
        return True

    async def disconnect(self) -> None:
        """Stop the reader task and close the socket. Safe to call twice."""
        link = self._link
        if link is None:
            return
        task = link.reader_task
        if task is not None and task is not asyncio.current_task():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._lose(link)
        try:
            await asyncio.wait_for(link.writer.wait_closed(), _CLOSE_WAIT)
        except (OSError, asyncio.TimeoutError):
            link.writer.transport.abort()

    def is_connected(self) -> bool:
        """Whether the connection is up (the service has not closed it)."""
        return self._link is not None and not self._link.lost

    # -- requests --------------------------------------------------------
    async def request(
        self, method: str, params: dict, timeout: float = DEFAULT_TIMEOUT
    ) -> dict:
        """Send a request and wait for its reply.

        Returns the whole reply: ``{"id": ..., "result": ..., "error": ...}``.
        Events that arrive meanwhile go to the event queue.

        :raises IPCNotConnected: when the client is not connected.
        :raises IPCTimeout: when no reply arrives within ``timeout`` seconds.
        :raises IPCConnectionLost: when the connection goes first.
        :raises ValueError: when the request is too large to send.
        """
        link = self._link
        if link is None or link.lost:
            raise IPCNotConnected("Not connected")
        request_id = f"req-{next(self._ids)}"
        frame = IPCProtocol.encode_request(method, params, request_id)
        reply = asyncio.get_running_loop().create_future()
        link.pending[request_id] = reply
        try:
            try:
                await asyncio.wait_for(self._write(link, frame), timeout)
            except asyncio.TimeoutError:
                raise IPCTimeout("Request timeout") from None
            except OSError as exc:
                self._lose(link)
                raise IPCConnectionLost("Connection closed") from exc
            try:
                return await asyncio.wait_for(reply, timeout)
            except asyncio.TimeoutError:
                raise IPCTimeout("Request timeout") from None
        finally:
            link.pending.pop(request_id, None)
            if not reply.done():
                reply.cancel()
            elif not reply.cancelled():
                reply.exception()  # seen: a lost reply is not logged as unread

    async def send_request(
        self, method: str, params: dict, timeout: float = DEFAULT_TIMEOUT
    ) -> tuple[dict | None, str | None]:
        """Send a request; return ``(result, None)`` or ``(None, message)``.

        As :meth:`IPCClient.send_request`: a reply whose ``result`` is null,
        as an error reply's is, gives ``(None, None)``.
        """
        try:
            reply = await self.request(method, params, timeout)
        except (IPCError, ValueError) as exc:
            return None, str(exc)
        if isinstance(reply, dict) and "result" in reply:
            return reply["result"], None
        return reply, None

    @staticmethod
    async def _write(link: _Link, frame: bytes) -> None:
        if link.lost:
            raise ConnectionResetError("connection closed")
        async with link.write_lock:
            link.writer.write(frame)
            await link.writer.drain()

    # -- events ----------------------------------------------------------
    async def subscribe(self, timeout: float = DEFAULT_TIMEOUT) -> str | None:
        """Subscribe to the service's event stream, or ask for a fresh snapshot.

        As :meth:`IPCClient.subscribe`: returns ``None`` when subscribed, else
        the error.
        """
        result, error = await self.send_request(
            SUBSCRIBE, {"version": STREAM_VERSION}, timeout=timeout
        )
        if error is not None:
            return error
        if not isinstance(result, dict):
            return "The service did not subscribe this connection"
        return None

    async def read_event(self, timeout: float | None = None) -> dict | None:
        """Return the newest connection's next event.

        Waits up to ``timeout`` seconds, or until one comes when it is None.
        Returns ``None`` when none came in time, and once the connection has
        gone and every event it brought has been returned.
        """
        link = self._last
        if link is None or link.drained:
            return None
        try:
            message = await asyncio.wait_for(link.events.get(), timeout)
        except asyncio.TimeoutError:
            return None
        if message is _END:
            link.drained = True
            return None
        return message

    # -- reader task -----------------------------------------------------
    async def _read(self, link: _Link) -> None:
        """Read every frame and hand it on, until the connection goes."""
        try:
            while True:
                try:
                    msg_type, payload = await read_frame_async(
                        link.reader, max_size=None
                    )
                except (asyncio.IncompleteReadError, FrameError, OSError):
                    break  # closed by the peer or by disconnect(), or broken
                try:
                    message = decode_payload(payload)
                except FrameError as exc:
                    # A whole frame that is not JSON: the next one is read.
                    self._drop(msg_type, f"it is not JSON ({exc})")
                    continue
                if msg_type == IPC_TYPE_RESPONSE:
                    self._deliver(link, message)
                elif msg_type == IPC_TYPE_EVENT:
                    link.events.put_nowait(message)
                else:
                    self._drop(msg_type, "this client does not read its type")
        finally:
            self._lose(link)

    def _drop(self, msg_type: int, why: str) -> None:
        """Count a frame the reader dropped, and warn of it."""
        self.dropped += 1
        log_dropped_frame(logger, msg_type, why, self.dropped)

    @staticmethod
    def _deliver(link: _Link, reply: dict) -> None:
        """Hand a reply to the request waiting for its ``id``, if any."""
        request_id = reply.get("id") if isinstance(reply, dict) else None
        waiting = link.pending.get(request_id) if request_id else None
        if waiting is not None and not waiting.done():
            waiting.set_result(reply)

    def _lose(self, link: _Link) -> None:
        """Mark ``link`` gone: fail its waiting requests, end its events and
        close its socket. Does nothing the second time."""
        if link.lost:
            return
        link.lost = True
        if self._link is link:
            self._link = None
        for waiting in link.pending.values():
            if not waiting.done():
                waiting.set_exception(IPCConnectionLost("Connection closed"))
        link.events.put_nowait(_END)
        link.writer.close()


__all__ = ["AsyncIPCClient"]
