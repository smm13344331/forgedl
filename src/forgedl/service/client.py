"""The synchronous client for the service's IPC socket, the CLI's.

The client API (:mod:`forgedl.api`) uses :class:`IPCClient`: its event
stream is the CLI's download progress (``download --watch``), and its
requests from the CLI go through
:class:`~forgedl.service.lifecycle.ServiceLifecycle`'s, which use it too. The
interactive app uses the asyncio form instead
(:mod:`forgedl.service.async_client`), which starts no thread.

A client owns its socket and one reader thread. The reader reads every frame
the service sends and hands it on:

- a reply (``IPC_TYPE_RESPONSE``) goes to the request with the same ``id``;
- an event of the service's event stream (``IPC_TYPE_EVENT``, sent once the
  connection subscribes; :mod:`forgedl.service.events`) goes to a queue that
  :meth:`IPCClient.read_event` drains.

Requests may be sent from several threads at once. When the service closes
the connection, the reader marks the client disconnected and every waiting
request fails at once with "Connection closed".

A frame the reader cannot hand on (one that is not JSON, or of a type it does
not know) is dropped, counted in :attr:`IPCClient.dropped` and logged as a
warning. A dropped event leaves a gap in the stream's numbers, so the client
API's reader asks for a fresh snapshot at the next event
(:class:`~forgedl.service.events.StreamState`).
"""

from __future__ import annotations

import itertools
import logging
import queue
import socket
import threading
from pathlib import Path

from .events import STREAM_VERSION, SUBSCRIBE
from .framing import (
    ConnectionClosed,
    FrameError,
    FrameTimeout,
    decode_payload,
    read_frame,
)
from .ipc import (
    DEFAULT_TIMEOUT,
    IPC_TYPE_EVENT,
    IPC_TYPE_RESPONSE,
    IPCProtocol,
)

logger = logging.getLogger(__name__)

# How often the reader thread looks up from the socket to see whether the
# client is closing.
_READER_POLL = 0.5

# What a frame of each type carries, for the warning about one dropped.
_FRAME_KINDS = {IPC_TYPE_RESPONSE: "a reply", IPC_TYPE_EVENT: "an event"}


def log_dropped_frame(
    log: logging.Logger, msg_type: int, why: str, dropped: int
) -> None:
    """Warn, on the client module's logger ``log``, of a frame from the
    service that the client dropped (its ``dropped``th)."""
    kind = _FRAME_KINDS.get(msg_type, f"a frame of type {msg_type}")
    log.warning(
        "Dropped %s from the service: %s (%d dropped on this client)",
        kind,
        why,
        dropped,
    )

# Put in a waiting request's slot when the connection goes.
_LOST = object()


class IPCError(Exception):
    """A request that got no reply. ``str()`` is the message callers show."""


class IPCNotConnected(IPCError):
    """The client is not connected."""


class IPCTimeout(IPCError):
    """No reply arrived within the request's timeout."""


class IPCConnectionLost(IPCError):
    """The connection went before the reply arrived."""


def open_unix_socket(socket_path: Path, timeout: float) -> socket.socket:
    """Connect a stream socket to ``socket_path``.

    The one place a synchronous client of the service opens a Unix socket (the
    async client opens its own with ``asyncio.open_unix_connection``).

    :raises OSError: when nothing listens there (or the path is missing).
    """
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        sock.connect(str(socket_path))
    except BaseException:
        sock.close()
        raise
    return sock


def socket_accepts(socket_path: Path, timeout: float = 0.5) -> bool:
    """Whether something listens on ``socket_path`` (connect, then close)."""
    if not socket_path.exists():
        return False
    try:
        open_unix_socket(socket_path, timeout).close()
    except OSError:
        return False
    return True


class IPCClient:
    """A connection to the service's IPC socket: requests and pushed events.

    :param socket_path: The service's IPC socket
        (:meth:`ServiceLifecycle.get_socket_path`).
    """

    def __init__(self, socket_path: Path) -> None:
        self.socket_path = socket_path
        self._socket: socket.socket | None = None
        self._connected = False
        # Guards _socket, _connected and _response_queues.
        self._lock = threading.Lock()
        self._send_lock = threading.Lock()  # one frame on the wire at a time
        self._reader_thread: threading.Thread | None = None
        self._closing = threading.Event()  # the current connection's stop flag
        # One slot per request waiting for its reply, keyed by request id.
        self._response_queues: dict[str, queue.Queue] = {}
        self._event_queue: queue.Queue = queue.Queue()
        self._ids = itertools.count(1)
        # Frames from the service the reader dropped, on every connection.
        self.dropped = 0

    # -- connection ------------------------------------------------------
    def connect(self, timeout: float = 5.0) -> bool:
        """Connect to the service and start the reader thread.

        Returns ``False`` when the socket is missing or nothing listens.
        """
        if self.is_connected():
            return True
        if not self.socket_path.exists():
            return False
        try:
            sock = open_unix_socket(self.socket_path, timeout)
        except OSError:
            return False

        closing = threading.Event()
        with self._lock:
            self._socket = sock
            self._connected = True
            self._closing = closing
        self._reader_thread = threading.Thread(
            target=self._reader_loop,
            args=(sock, closing),
            name="forgedl-ipc-reader",
            daemon=True,
        )
        self._reader_thread.start()
        return True

    def disconnect(self) -> None:
        """Stop the reader thread and close the socket. Safe to call twice."""
        with self._lock:
            sock = self._socket
            self._closing.set()
        if sock is not None:
            _shutdown(sock)  # the reader's next read sees end of stream
        reader = self._reader_thread
        if reader is not None and reader is not threading.current_thread():
            reader.join(timeout=2.0)
        self._reader_thread = None
        if sock is not None:
            self._mark_lost(sock)
            sock.close()

    def is_connected(self) -> bool:
        """Whether the connection is up (the service has not closed it)."""
        with self._lock:
            return self._connected and self._socket is not None

    def __enter__(self) -> IPCClient:
        return self

    def __exit__(self, *exc_info) -> None:
        self.disconnect()

    # -- requests --------------------------------------------------------
    def request(
        self, method: str, params: dict, timeout: float = DEFAULT_TIMEOUT
    ) -> dict:
        """Send a request and wait for its reply.

        Returns the whole reply: ``{"id": ..., "result": ..., "error": ...}``.
        Events that arrive meanwhile go to the event queue.

        :raises IPCNotConnected: when the client is not connected.
        :raises IPCTimeout: when no reply arrives within ``timeout`` seconds.
        :raises IPCConnectionLost: when the connection goes first.
        """
        request_id = f"req-{next(self._ids)}"
        slot: queue.Queue = queue.Queue(maxsize=1)
        with self._lock:
            sock = self._socket
            if sock is None or not self._connected:
                raise IPCNotConnected("Not connected")
            self._response_queues[request_id] = slot
        try:
            frame = IPCProtocol.encode_request(method, params, request_id)
            try:
                with self._send_lock:
                    sock.sendall(frame)
            except OSError as exc:
                _shutdown(sock)  # the reader ends too, and closes the socket
                self._mark_lost(sock)
                raise IPCConnectionLost("Connection closed") from exc
            try:
                reply = slot.get(timeout=timeout)
            except queue.Empty:
                raise IPCTimeout("Request timeout") from None
            if reply is _LOST:
                raise IPCConnectionLost("Connection closed")
            return reply
        finally:
            with self._lock:
                self._response_queues.pop(request_id, None)

    def send_request(
        self, method: str, params: dict, timeout: float = DEFAULT_TIMEOUT
    ) -> tuple[dict | None, str | None]:
        """Send a request; return ``(result, None)`` or ``(None, message)``.

        ``result`` is the reply's ``result`` (the whole reply when it has
        none). A reply whose ``result`` is null, as an error reply's is,
        gives ``(None, None)``.
        """
        try:
            reply = self.request(method, params, timeout)
        except (IPCError, ValueError) as exc:
            return None, str(exc)
        if isinstance(reply, dict) and "result" in reply:
            return reply["result"], None
        return reply, None

    # -- events ----------------------------------------------------------
    def subscribe(self, timeout: float = DEFAULT_TIMEOUT) -> str | None:
        """Subscribe to the service's event stream, or ask for a fresh snapshot.

        The service then sends a ``snapshot`` of every download, and after it
        every change (:mod:`forgedl.service.events`); :meth:`read_event`
        returns them. Returns ``None`` when subscribed, else the error.
        """
        result, error = self.send_request(
            SUBSCRIBE, {"version": STREAM_VERSION}, timeout=timeout
        )
        if error is not None:
            return error
        if not isinstance(result, dict):
            return "The service did not subscribe this connection"
        return None

    def clear_events(self) -> None:
        """Drop every event waiting in the queue (a connection that went)."""
        while True:
            try:
                self._event_queue.get_nowait()
            except queue.Empty:
                return

    def read_event(self, timeout: float = 1.0) -> dict | None:
        """Return the next pushed event, waiting up to ``timeout`` seconds.

        Returns ``None`` when none arrives in time. Events that arrived
        before the connection went are still returned.
        """
        try:
            return self._event_queue.get(timeout=max(0.0, timeout))
        except queue.Empty:
            return None

    # -- reader thread ---------------------------------------------------
    def _reader_loop(self, sock: socket.socket, closing: threading.Event) -> None:
        """Read every frame and hand it on, until the connection goes."""
        try:
            while not closing.is_set():
                try:
                    msg_type, payload = read_frame(sock, _READER_POLL)
                except FrameTimeout:
                    continue  # nothing arrived; look at the stop flag again
                except (FrameError, OSError):
                    break  # closed by the peer or by disconnect(), or broken
                try:
                    message = decode_payload(payload)
                except FrameError as exc:
                    # A whole frame that is not JSON: the next one is read.
                    self._drop(msg_type, f"it is not JSON ({exc})")
                    continue
                if msg_type == IPC_TYPE_RESPONSE:
                    self._deliver(message)
                elif msg_type == IPC_TYPE_EVENT:
                    self._event_queue.put(message)
                else:
                    self._drop(msg_type, "this client does not read its type")
        finally:
            self._mark_lost(sock)
            sock.close()

    def _drop(self, msg_type: int, why: str) -> None:
        """Count a frame the reader dropped, and warn of it."""
        self.dropped += 1
        log_dropped_frame(logger, msg_type, why, self.dropped)

    def _deliver(self, reply: dict) -> None:
        """Hand a reply to the request waiting for its ``id``, if any."""
        request_id = reply.get("id") if isinstance(reply, dict) else None
        with self._lock:
            slot = self._response_queues.get(request_id) if request_id else None
        if slot is not None:
            try:
                slot.put_nowait(reply)
            except queue.Full:
                pass

    def _mark_lost(self, sock: socket.socket) -> None:
        """Mark ``sock``'s connection gone and fail every waiting request.

        Does nothing when the client has moved on to a newer connection.
        """
        with self._lock:
            if self._socket is not sock:
                return
            self._connected = False
            self._socket = None
            waiting = list(self._response_queues.values())
        for slot in waiting:
            try:
                slot.put_nowait(_LOST)
            except queue.Full:
                pass


def _shutdown(sock: socket.socket) -> None:
    """Shut ``sock`` down both ways, ignoring a socket already gone."""
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


__all__ = [
    "ConnectionClosed",
    "IPCClient",
    "IPCConnectionLost",
    "IPCError",
    "IPCNotConnected",
    "IPCTimeout",
    "open_unix_socket",
    "socket_accepts",
]
