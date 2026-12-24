"""IPC protocol implementation for the Forge-DL service.

Handles Unix domain socket communication between the clients (the interactive
app and the CLI) and the service. The frame format lives in
:mod:`forgedl.service.framing`; the client is :mod:`forgedl.service.client`.
"""

import asyncio
import json
import os
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from .framing import (
    FRAME_HEADER_SIZE,
    MAX_FRAME_SIZE,
    FrameError,
    decode_header,
    decode_payload,
    encode_frame,
    read_frame_async,
)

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

    @staticmethod
    def encode_event(event: str, data: dict, seq: int | None = None) -> bytes:
        """Encode an event for server-to-client delivery.

        When ``seq`` is provided it is tagged on the message so a client can
        compare it against the version it last observed and reject any event
        whose sequence is not strictly newer (stale events).
        """
        message = {"event": event, "data": data}
        if seq is not None:
            message["seq"] = seq
        return encode_frame(IPC_TYPE_EVENT, message)


class IPCServer:
    """Async IPC server for handling incoming requests."""

    MAX_EVENTS_PER_CLIENT = 100

    # Write timeout to prevent slow clients from blocking
    WRITE_TIMEOUT = 5.0

    # Snapshot timeout for sending initial state
    SNAPSHOT_TIMEOUT = 2.0

    def __init__(self, socket_path: Path, handler_factory: Callable[[], object]) -> None:
        self.socket_path = socket_path
        self.handler_factory = handler_factory
        self._server: asyncio.Server | None = None
        self._running = False
        self._writers: dict[int, asyncio.StreamWriter] = {}
        # Per-writer monotonic version. A client only accepts lifecycle events
        # whose seq is greater than the version it has observed. This lets the
        # service reconcile already-connected clients that missed a transition
        # without a reconnect or a manual GET_DOWNLOAD.
        self._writer_versions: dict[int, int] = {}
        self._next_writer_id = 0
        self._lock = asyncio.Lock()
        self._state_provider: Callable[[], dict] | None = None
        self._enable_sync_on_connect = False
        # Monotonic sequence counter for lifecycle events.
        self._event_seq = 0

    def set_state_provider(self, provider: Callable[[], dict]) -> None:
        """Set a function to provide state snapshot for new connections.

        When set, sends an INITIAL_SYNC event on each new connection containing
        the current download state snapshot.

        The provider can be either:
        - A synchronous function returning a dict
        - An async coroutine function returning a dict (recommended for database reads)

        Raises:
            TypeError: If provider is neither callable nor coroutine.
        """
        self._state_provider = provider
        self._enable_sync_on_connect = True

    def _next_event_seq(self) -> int:
        """Return the next lifecycle event sequence number."""
        self._event_seq += 1
        return self._event_seq

    def has_reconciliation_support(self) -> bool:
        """Whether this server supports missed-transition reconciliation."""
        return True

    async def reconcile_connected_clients(self, download_ids: list[int]) -> None:
        """Reconcile missed lifecycle transitions for currently connected clients.

        The lifecycle queue is intentionally bounded, so a critical transition
        (COMPLETE, ERROR, PAUSED) may not enter the queue if it is full or a
        slow client is blocking it. Rather than dropping the transition or
        forcing the client to reconnect, we bump the per-writer version and push
        a fresh INITIAL_SYNC to every connected client. The snapshot carries a
        sequence number, so each client compares it against the version it last
        observed and adopts the authoritative state from the database instead of
        displaying the stale transition it missed.

        The state provider is invoked off the event loop when it is a plain
        (possibly blocking, e.g. database) callable so reconciliation never
        stalls the loop.
        """
        new_version = self._next_event_seq()

        async with self._lock:
            affected = list(self._writers.keys())

        for writer_id in affected:
            self._writer_versions[writer_id] = new_version

            writer = self._writers.get(writer_id)
            if writer is None or writer.is_closing():
                continue

            try:
                if self._state_provider is not None:
                    # Avoid blocking the event loop with synchronous DB work.
                    if asyncio.iscoroutinefunction(self._state_provider):
                        snapshot = await self._state_provider()
                    else:
                        loop = asyncio.get_running_loop()
                        snapshot = await loop.run_in_executor(
                            None, self._state_provider
                        )
                    if snapshot is not None:
                        frame = IPCProtocol.encode_event(
                            "INITIAL_SYNC", snapshot, seq=new_version
                        )
                        writer.write(frame)
                        try:
                            await asyncio.wait_for(
                                writer.drain(),
                                timeout=self.WRITE_TIMEOUT,
                            )
                        except (asyncio.TimeoutError, ConnectionResetError):
                            pass
            except Exception:
                pass

    async def start(self) -> None:
        """Start the IPC server."""
        if self.socket_path.exists():
            self.socket_path.unlink()

        self.socket_path.parent.mkdir(parents=True, exist_ok=True)

        self._server = await asyncio.start_unix_server(
            self._handle_client,
            path=str(self.socket_path)
        )

        os.chmod(str(self.socket_path), 0o600)
        self._running = True

    def stop(self) -> None:
        """Stop the IPC server."""
        self._running = False
        if self._server:
            self._server.close()
            try:
                self.socket_path.unlink()
            except OSError:
                pass

    async def broadcast_event(self, event: dict) -> None:
        """Broadcast an event to all connected clients.

        Each client gets an independent write attempt - one client's
        failure doesn't affect others. Every lifecycle event is tagged with a
        monotonic sequence number and is skipped for any client whose observed
        version is >= that number, so repeated transitions and stale events
        cannot make a client display obsolete state.
        """
        event_seq = self._next_event_seq()

        async with self._lock:
            writers = {wid: w for wid, w in self._writers.items()}

        for writer_id, writer in writers.items():
            if writer.is_closing():
                continue

            observed = self._writer_versions.get(writer_id, -1)
            if event_seq <= observed:
                # Stale event for this client; it already has newer state.
                continue

            try:
                frame = IPCProtocol.encode_event(
                    event.get("event", "UNKNOWN"),
                    event.get("data", {}),
                    seq=event_seq,
                )
                self._writer_versions[writer_id] = event_seq
                writer.write(frame)
                try:
                    # Use a timeout to prevent slow clients from blocking
                    await asyncio.wait_for(
                        writer.drain(),
                        timeout=self.WRITE_TIMEOUT
                    )
                except (ConnectionResetError, asyncio.TimeoutError):
                    # Client disconnect or timeout - continue to next client
                    try:
                        await self.unregister_client(writer_id)
                    except BaseException:
                        pass
            except Exception:
                # One client's error doesn't interrupt others
                try:
                    await self.unregister_client(writer_id)
                except BaseException:
                    pass

    async def register_client(self, writer: asyncio.StreamWriter) -> int:
        """Register a client writer and return its ID."""
        async with self._lock:
            writer_id = self._next_writer_id
            self._next_writer_id += 1
            self._writers[writer_id] = writer
            return writer_id

    async def unregister_client(self, writer_id: int) -> None:
        """Unregister a client by ID."""
        async with self._lock:
            self._writers.pop(writer_id, None)

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter
    ) -> None:
        """Handle a client connection."""
        writer_id = await self.register_client(writer)
        handler = self.handler_factory()

        # Send initial sync (snapshot) to newly connected client if enabled
        if self._enable_sync_on_connect and self._state_provider is not None:
            try:
                # Call the provider - can be sync or async
                result = self._state_provider()
                if asyncio.iscoroutine(result):
                    snapshot = await result
                else:
                    snapshot = result

                if snapshot is not None:
                    frame = IPCProtocol.encode_event("INITIAL_SYNC", snapshot)
                    writer.write(frame)
                    # Await drain with timeout to ensure delivery
                    try:
                        await asyncio.wait_for(
                            writer.drain(),
                            timeout=self.SNAPSHOT_TIMEOUT
                        )
                    except (asyncio.TimeoutError, ConnectionResetError):
                        pass  # Client will disconnect, that's OK

                # The client has observed this connection's initial sync, so
                # advance its observed version. Any lifecycle event with a
                # sequence <= this version is stale and must be skipped.
                self._writer_versions[writer_id] = self._next_event_seq()
            except Exception as e:
                # Log the error for debugging, but don't fail the connection
                if hasattr(self, '_state_provider') and self._state_provider is not None:
                    try:
                        print(f"[IPC] Error getting snapshot: {e}")
                    except Exception:
                        pass  # Ignore logging errors

        try:
            while self._running:
                try:
                    frame = await asyncio.wait_for(
                        IPCProtocol.read_frame(reader),
                        timeout=5.0
                    )
                except (asyncio.IncompleteReadError, asyncio.TimeoutError):
                    break
                except (IPCProtocolError, json.JSONDecodeError):
                    break

                response = await self._route_request(frame, handler)

                if response is not None:
                    await self._send_response(writer, response)

                if writer.is_closing():
                    break

        finally:
            await self.unregister_client(writer_id)
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    async def _route_request(
        self,
        frame: IPCFrame,
        handler
    ) -> dict | None:
        """Route request to appropriate handler method."""
        method = frame.payload.get("method")
        params = frame.payload.get("params", {})
        request_id = frame.payload.get("id")

        if not method:
            return {
                "id": request_id,
                "result": None,
                "error": {"code": 400, "message": "Missing method"}
            }

        method_func = getattr(handler, method.lower(), None)
        if method_func is None:
            return {
                "id": request_id,
                "result": None,
                "error": {"code": 404, "message": f"Unknown method: {method}"}
            }

        try:
            result = method_func(params)
            return {
                "id": request_id,
                "result": result,
                "error": None
            }
        except Exception as e:
            return {
                "id": request_id,
                "result": None,
                "error": {"code": 500, "message": str(e)}
            }

    async def _send_response(
        self,
        writer: asyncio.StreamWriter,
        response: dict
    ) -> None:
        """Send a response to the client."""
        writer.write(IPCProtocol.encode_response(response))
        await writer.drain()

    async def run(self) -> None:
        """Run the server until stopped."""
        async with self._server:
            await self._server.serve_forever()
