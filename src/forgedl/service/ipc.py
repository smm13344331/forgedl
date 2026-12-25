"""IPC protocol implementation for the Forge-DL service.

Handles Unix domain socket communication between the clients (the interactive
app and the CLI) and the service. The frame format lives in
:mod:`forgedl.service.framing`; the clients are :mod:`forgedl.service.client`
(synchronous, the CLI's) and :mod:`forgedl.service.async_client` (asyncio, the
interactive app's).

A connection sends requests and gets their replies. One that sends
``SUBSCRIBE`` also gets the service's event stream
(:mod:`forgedl.service.stream`, its events in :mod:`forgedl.service.events`).
"""

import asyncio
import contextlib
import inspect
import json
import logging
import os
import select
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from .events import STREAM_VERSION, SUBSCRIBE
from .framing import (
    FRAME_HEADER_SIZE,
    MAX_FRAME_SIZE,
    FrameError,
    decode_header,
    decode_payload,
    encode_frame,
    read_frame_async,
)

logger = logging.getLogger(__name__)

# IPC message types
IPC_TYPE_REQUEST = 1
IPC_TYPE_RESPONSE = 2
IPC_TYPE_EVENT = 3

# Request timeout defaults
DEFAULT_TIMEOUT = 30.0

# Raised when IPC protocol errors occur (a frame too long, cut short or not
# JSON). One name for the frame code's error, kept for existing callers.
IPCProtocolError = FrameError


@dataclass
class IPCFrame:
    """Represents a parsed IPC frame."""
    length: int
    msg_type: int
    payload: dict


class IPCProtocol:
    """Handles framing and encoding/decoding of IPC messages."""

    FRAME_HEADER_SIZE = FRAME_HEADER_SIZE

    @staticmethod
    def encode_request(
        method: str,
        params: dict,
        request_id: str | None = None
    ) -> bytes:
        """Encode a request into a binary frame."""
        import time
        if request_id is None:
            request_id = f"req-{int(time.time()*1000)}"

        request = {
            "id": request_id,
            "method": method,
            "params": params
        }
        return encode_frame(IPC_TYPE_REQUEST, request, max_size=MAX_FRAME_SIZE)

    @staticmethod
    def encode_response(response: dict) -> bytes:
        """Encode a reply (``id``, ``result``, ``error``) into a binary frame."""
        return encode_frame(IPC_TYPE_RESPONSE, response)

    @staticmethod
    def decode_frame(frame: bytes) -> IPCFrame:
        """Decode a binary frame into IPCFrame."""
        if len(frame) < FRAME_HEADER_SIZE:
            raise IPCProtocolError(
                f"Frame too short: {len(frame)} bytes, minimum {FRAME_HEADER_SIZE}"
            )

        length, msg_type = decode_header(frame)

        if length > MAX_FRAME_SIZE:
            raise IPCProtocolError(f"Length exceeds maximum: {length}")

        total_expected = FRAME_HEADER_SIZE + length

        if len(frame) < total_expected:
            raise IPCProtocolError(
                f"Incomplete frame: {len(frame)} bytes, expected {total_expected}"
            )

        payload = decode_payload(frame[FRAME_HEADER_SIZE:total_expected])
        return IPCFrame(length=length, msg_type=msg_type, payload=payload)

    @staticmethod
    async def read_frame(reader: asyncio.StreamReader) -> IPCFrame:
        """Read and decode a complete frame from stream."""
        msg_type, payload = await read_frame_async(reader, max_size=MAX_FRAME_SIZE)
        return IPCFrame(
            length=len(payload), msg_type=msg_type, payload=decode_payload(payload)
        )


class _Connection:
    """One client connection: its writer, shared by replies and the stream."""

    def __init__(self, conn_id: int, writer: asyncio.StreamWriter) -> None:
        self.id = conn_id
        self.writer = writer
        self.subscribed = False
        # One frame written and drained at a time: the stream's writer task
        # and the request loop's replies share the connection.
        self._lock = asyncio.Lock()

    async def send(self, frame: bytes) -> None:
        async with self._lock:
            if self.writer.is_closing():
                raise ConnectionResetError("connection closed")
            self.writer.write(frame)
            await self.writer.drain()


class IPCServer:
    """Async IPC server for handling incoming requests.

    :param stream: The service's :class:`~forgedl.service.stream.EventStream`.
        Without one, ``SUBSCRIBE`` is an unknown method.
    """

    # How long a connection that has not subscribed may stay silent before
    # the server closes it. A subscribed connection stays open while the
    # client keeps it.
    IDLE_TIMEOUT = 5.0

    # How long :meth:`close` waits for the connections to close; they close in
    # a few turns of the loop.
    CLOSE_TIMEOUT = 1.0

    def __init__(
        self,
        socket_path: Path,
        handler_factory: Callable[[], object],
        stream=None,
    ) -> None:
        self.socket_path = socket_path
        self.handler_factory = handler_factory
        self.stream = stream
        self._server: asyncio.Server | None = None
        self._running = False
        self._connections: dict[int, _Connection] = {}
        self._next_connection_id = 0
        # Each connection's task (:meth:`_handle_client`), from when asyncio
        # has made its transport until it ends.
        self._handlers: set[asyncio.Task] = set()

    async def start(self) -> None:
        """Start the IPC server."""
        if self.socket_path.exists():
            self.socket_path.unlink()

        self.socket_path.parent.mkdir(parents=True, exist_ok=True)

        self._server = await asyncio.start_unix_server(
            self._connected,
            path=str(self.socket_path)
        )

        os.chmod(str(self.socket_path), 0o600)
        self._running = True

    def stop(self) -> None:
        """Stop the IPC server and close its connections."""
        self._running = False
        if self._server:
            self._server.close()
            try:
                self.socket_path.unlink()
            except OSError:
                pass
        for connection in list(self._connections.values()):
            connection.writer.close()

    async def close(self, timeout: float = CLOSE_TIMEOUT) -> None:
        """Stop as :meth:`stop` does, safely while clients connect, and wait
        up to ``timeout`` seconds for every connection to close.

        The socket's file goes first, so no client connects from then on, and
        the connections already waiting are taken before the server closes:
        asyncio makes a connection's transport a turn of the loop after it
        accepts it, and one it makes after the close is left half made. On
        Python 3.13 its collection raised ``TypeError: 'NoneType' object is
        not iterable`` in asyncio's ``Server._wakeup``, which the service's
        log showed as ``Exception ignored in: <function
        _SelectorTransport.__del__>`` after a stop while clients connected
        (#69).
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        self._running = False
        with contextlib.suppress(OSError):
            self.socket_path.unlink()
        if self._server is not None:
            listening = list(self._server.sockets)
            while (
                listening
                and loop.time() < deadline
                and select.select(listening, [], [], 0)[0]
            ):
                await asyncio.sleep(0)
            # The transports of the connections accepted last are made in the
            # next turn.
            await asyncio.sleep(0)
        self.stop()
        # Their handlers start in the turn after.
        await asyncio.sleep(0)
        if self._handlers:
            await asyncio.wait(
                set(self._handlers), timeout=max(0.0, deadline - loop.time())
            )

    def _connected(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Start a new connection's task, held until it ends."""
        task = asyncio.get_running_loop().create_task(
            self._handle_client(reader, writer)
        )
        self._handlers.add(task)
        task.add_done_callback(self._handler_ended)

    def _handler_ended(self, task: asyncio.Task) -> None:
        self._handlers.discard(task)
        if not task.cancelled() and task.exception() is not None:
            logger.error(
                "A connection's handler failed", exc_info=task.exception()
            )

    @property
    def connection_count(self) -> int:
        return len(self._connections)

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter
    ) -> None:
        """Handle a client connection."""
        connection = _Connection(self._next_connection_id, writer)
        self._next_connection_id += 1
        self._connections[connection.id] = connection
        handler = self.handler_factory()

        try:
            while self._running:
                try:
                    if connection.subscribed:
                        frame = await IPCProtocol.read_frame(reader)
                    else:
                        frame = await asyncio.wait_for(
                            IPCProtocol.read_frame(reader),
                            timeout=self.IDLE_TIMEOUT,
                        )
                except (asyncio.IncompleteReadError, asyncio.TimeoutError):
                    break
                except (IPCProtocolError, json.JSONDecodeError) as e:
                    # A frame that cannot be read leaves the stream out of step.
                    logger.warning(
                        "Closing connection %s: a frame it sent cannot be read (%s)",
                        connection.id,
                        e,
                    )
                    break
                except OSError:
                    break  # the connection went

                response = await self._route_request(frame, handler, connection)

                if response is not None:
                    try:
                        await connection.send(IPCProtocol.encode_response(response))
                    except (ConnectionError, OSError):
                        break

                if writer.is_closing():
                    break

        finally:
            self._connections.pop(connection.id, None)
            if self.stream is not None:
                self.stream.unsubscribe(connection.id)
            writer.close()
            # A connection that broke reports its error once more here.
            with contextlib.suppress(OSError):
                await writer.wait_closed()

    async def _route_request(
        self,
        frame: IPCFrame,
        handler,
        connection: _Connection | None = None,
    ) -> dict | None:
        """Route request to appropriate handler method.

        A handler that is a coroutine (a delete waits for the downloads it
        cancelled to stop) is awaited, while other connections are served."""
        method = frame.payload.get("method")
        params = frame.payload.get("params", {})
        request_id = frame.payload.get("id")

        if not method:
            return {
                "id": request_id,
                "result": None,
                "error": {"code": 400, "message": "Missing method"}
            }

        if method == SUBSCRIBE and self.stream is not None and connection is not None:
            return self._subscribe(request_id, connection)

        method_func = getattr(handler, method.lower(), None)
        if method_func is None:
            return {
                "id": request_id,
                "result": None,
                "error": {"code": 404, "message": f"Unknown method: {method}"}
            }

        try:
            result = method_func(params)
            if inspect.isawaitable(result):
                result = await result
            return {
                "id": request_id,
                "result": result,
                "error": None
            }
        except Exception as e:
            # The client gets the error; the service goes on serving.
            logger.exception("Request %s (%s) failed", method, request_id)
            return {
                "id": request_id,
                "result": None,
                "error": {"code": 500, "message": str(e)}
            }

    def _subscribe(self, request_id, connection: _Connection) -> dict:
        """Subscribe ``connection`` to the stream, or resync it: a snapshot
        goes first, then every event published after it."""
        try:
            seq = self.stream.subscribe(connection.id, connection.send)
        except Exception as e:
            # The snapshot could not be built: the client is told, and may retry.
            logger.exception("Could not subscribe connection %s", connection.id)
            return {
                "id": request_id,
                "result": None,
                "error": {"code": 500, "message": f"Could not subscribe: {e}"},
            }
        connection.subscribed = True
        return {
            "id": request_id,
            "result": {"version": STREAM_VERSION, "seq": seq},
            "error": None,
        }

    async def run(self) -> None:
        """Run the server until stopped."""
        async with self._server:
            await self._server.serve_forever()
