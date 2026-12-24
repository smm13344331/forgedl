"""A stand-in for the service's IPC socket that runs on the test's asyncio loop.

The async client's tests and the app's loop tests use it. It answers
``SUBSCRIBE`` with a snapshot, every other request from a table, and can hold
a request back for a while or forever (a slow or a hung service), or answer
nothing at all. Each request is answered in a task of its own, so one held
back delays no other; the tasks it starts are in :attr:`tasks`, so a test can
tell them from the client's.
"""

from __future__ import annotations

import asyncio
import contextlib
from pathlib import Path
from typing import Any

from forgedl.service.events import (
    STREAM_VERSION,
    SUBSCRIBE,
    EventType,
    Snapshot,
    StreamEvent,
)
from forgedl.service.framing import decode_payload, encode_frame, read_frame_async
from forgedl.service.ipc import IPC_TYPE_EVENT, IPC_TYPE_RESPONSE


class Peer:
    """One client connection, and its stream's numbers."""

    def __init__(self, writer: asyncio.StreamWriter) -> None:
        self.writer = writer
        self.seq = 0
        self.subscribed = False
        self._lock = asyncio.Lock()

    async def send(self, msg_type: int, message: dict) -> None:
        async with self._lock:
            self.writer.write(encode_frame(msg_type, message))
            await self.writer.drain()

    async def push(self, event_type: EventType, body) -> dict:
        """Send the next event of this connection's stream."""
        self.seq += 1
        message = StreamEvent(event_type, self.seq, body).to_wire()
        await self.send(IPC_TYPE_EVENT, message)
        return message


class AsyncFakeService:
    """The service's side of the IPC socket at ``path``.

    :attr answers: A request's ``result``, by method (None when not given).
    :attr delays: Seconds a method's answer waits; None holds it forever.
    :attr silent: Accept connections, read requests, answer nothing.
    """

    def __init__(self, path: Path) -> None:
        self.path = path
        self.answers: dict[str, Any] = {}
        self.delays: dict[str, float | None] = {}
        self.silent = False
        self.snapshot = Snapshot(())
        self.requests: list[tuple[str, dict]] = []
        self.peers: list[Peer] = []
        self.tasks: set[asyncio.Task] = set()
        self._server: asyncio.AbstractServer | None = None

    async def start(self) -> None:
        self._server = await asyncio.start_unix_server(self._serve, path=str(self.path))

    async def stop(self) -> None:
        """Go away as a service that exits: close every connection, stop
        listening and remove the socket."""
        server, self._server = self._server, None
        if server is not None:
            server.close()
        for peer in self.peers:
            peer.writer.close()
        tasks = [task for task in self.tasks if task is not asyncio.current_task()]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if server is not None:
            await server.wait_closed()
        with contextlib.suppress(FileNotFoundError):
            self.path.unlink()

    async def push(self, event_type: EventType, body) -> None:
        """Send an event to every subscribed connection."""
        for peer in self.peers:
            if peer.subscribed and not peer.writer.is_closing():
                await peer.push(event_type, body)

    def methods(self) -> list[str]:
        """The methods of the requests received, in order."""
        return [method for method, _ in self.requests]

    async def _serve(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self.tasks.add(asyncio.current_task())
        peer = Peer(writer)
        self.peers.append(peer)
        try:
            while True:
                try:
                    _, payload = await read_frame_async(reader)
                except (asyncio.IncompleteReadError, ConnectionError):
                    return
                request = decode_payload(payload)
                self.requests.append((request.get("method"), request.get("params")))
                if self.silent:
                    continue
                task = asyncio.get_running_loop().create_task(
                    self._answer(peer, request)
                )
                self.tasks.add(task)
        finally:
            writer.close()

    async def _answer(self, peer: Peer, request: dict) -> None:
        method = request.get("method")
        delay = self.delays.get(method, 0.0)
        if delay is None:
            await asyncio.get_running_loop().create_future()  # never answered
        elif delay:
            await asyncio.sleep(delay)
        try:
            if method == SUBSCRIBE:
                result = {"version": STREAM_VERSION, "seq": peer.seq + 1}
                await peer.send(IPC_TYPE_RESPONSE, _reply(request, result))
                peer.subscribed = True
                await peer.push(EventType.SNAPSHOT, self.snapshot)
                return
            await peer.send(
                IPC_TYPE_RESPONSE, _reply(request, self.answers.get(method))
            )
        except ConnectionError:
            pass  # the client went first


def _reply(request: dict, result) -> dict:
    return {"id": request.get("id"), "result": result, "error": None}
