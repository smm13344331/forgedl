"""Tests for the async client of the service's IPC socket (#7).

``forgedl.service.async_client.AsyncIPCClient`` and the client API's
``AsyncEventStream`` run against a stand-in for the service on the test's own
loop (``tests/async_service.py``), so no service starts here.
"""

from __future__ import annotations

import asyncio
import shutil
import struct
import tempfile
import threading
from dataclasses import replace
from pathlib import Path

import pytest

import forgedl.api as api
from forgedl.service.async_client import AsyncIPCClient
from forgedl.service.events import (
    SUBSCRIBE,
    DownloadState,
    EventType,
    Removed,
    Snapshot,
)
from forgedl.service.ipc import IPC_TYPE_EVENT

from .async_service import AsyncFakeService

DOWNLOAD = DownloadState(
    id=1,
    url="http://127.0.0.1:9/a.bin",
    output_path="/downloads/a.bin",
    status="downloading",
    total_bytes=200,
)


@pytest.fixture
def sock_dir():
    """A short folder for sockets: a socket path is limited to about 108 bytes."""
    path = Path(tempfile.mkdtemp(prefix="fdl-"))
    yield path
    shutil.rmtree(path, ignore_errors=True)


@pytest.fixture
async def service(sock_dir):
    fake = AsyncFakeService(sock_dir / "s.sock")
    await fake.start()
    yield fake
    await fake.stop()


@pytest.fixture
async def client(service):
    ipc = AsyncIPCClient(service.path)
    yield ipc
    await ipc.disconnect()


async def _until(predicate, timeout: float = 5.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.01)


def _others(service: AsyncFakeService) -> set[asyncio.Task]:
    """The tasks on the loop that are neither this test's nor the service's."""
    return {
        task
        for task in asyncio.all_tasks()
        if task is not asyncio.current_task() and task not in service.tasks
    }


class TestConnect:
    async def test_connects_to_a_listening_socket(self, client) -> None:
        assert await client.connect(timeout=2.0)
        assert client.is_connected()

    async def test_no_socket_file(self, sock_dir) -> None:
        ipc = AsyncIPCClient(sock_dir / "none.sock")
        assert not await ipc.connect(timeout=0.5)
        assert not ipc.is_connected()
        assert await ipc.read_event(timeout=0.01) is None

    async def test_socket_file_with_no_listener(self, service) -> None:
        ipc = AsyncIPCClient(service.path)
        await service.stop()
        service.path.touch()  # a socket file left behind by a service that died
        assert not await ipc.connect(timeout=0.5)


class TestRequestAndReply:
    async def test_request_gets_its_reply(self, client, service) -> None:
        service.answers["HEALTH"] = {"running": True}
        await client.connect()
        reply = await client.request("HEALTH", {"x": 1})
        assert reply["result"] == {"running": True}
        assert service.requests == [("HEALTH", {"x": 1})]
        assert await client.send_request("HEALTH", {}) == ({"running": True}, None)

    async def test_replies_reach_their_own_requests(self, client, service) -> None:
        """The first request's answer is held back: the second's comes first,
        and each reaches its own request."""
        service.answers.update(LIST_DOWNLOADS={"downloads": []}, HEALTH={"ok": 1})
        service.delays["LIST_DOWNLOADS"] = 0.3
        await client.connect()
        first = asyncio.ensure_future(client.send_request("LIST_DOWNLOADS", {}))
        second = asyncio.ensure_future(client.send_request("HEALTH", {}))
        assert await second == ({"ok": 1}, None)
        assert not first.done()
        assert await first == ({"downloads": []}, None)

    async def test_error_reply_gives_a_null_result(self, client, service) -> None:
        await client.connect()  # no answer in the table: the result is null
        assert await client.send_request("PAUSE_DOWNLOAD", {"download_id": 1}) == (
            None,
            None,
        )

    async def test_not_connected(self, client) -> None:
        assert await client.send_request("HEALTH", {}) == (None, "Not connected")


class TestEvents:
    async def test_subscribe_brings_the_snapshot_then_the_events(
        self, client, service
    ) -> None:
        service.snapshot = Snapshot((DOWNLOAD,))
        await client.connect()
        assert await client.subscribe() is None
        assert service.methods() == [SUBSCRIBE]
        snapshot = await client.read_event(timeout=2.0)
        assert (snapshot["type"], snapshot["seq"]) == ("snapshot", 1)
        await service.push(EventType.REMOVED, Removed((1,)))
        await service.push(EventType.REMOVED, Removed((2,)))
        events = [await client.read_event(timeout=2.0) for _ in range(2)]
        assert [(e["type"], e["seq"]) for e in events] == [("removed", 2), ("removed", 3)]

    async def test_no_event_gives_none(self, client) -> None:
        await client.connect()
        assert await client.read_event(timeout=0.05) is None

    async def test_frames_it_cannot_read_are_counted_and_logged(
        self, client, service, caplog
    ) -> None:
        """#8: as the synchronous client's reader, a frame that is not JSON or
        of a type it does not know is counted and logged; the next is read."""
        await client.connect()
        assert await client.subscribe() is None
        await client.read_event(timeout=2.0)  # the snapshot
        peer = service.peers[0]
        with caplog.at_level("WARNING", logger="forgedl.service.async_client"):
            payload = b"{not json"
            peer.writer.write(
                struct.pack(">I", len(payload))
                + struct.pack("<I", IPC_TYPE_EVENT)
                + payload
            )
            await peer.send(9, {"anything": 1})
            sent = await peer.push(EventType.REMOVED, Removed((1,)))
            assert await client.read_event(timeout=2.0) == sent
        assert client.dropped == 2
        assert {r.name for r in caplog.records} == {"forgedl.service.async_client"}
        messages = [record.getMessage() for record in caplog.records]
        assert messages[0].startswith(
            "Dropped an event from the service: it is not JSON (Invalid JSON: "
        )
        assert messages[0].endswith("(1 dropped on this client)")
        assert messages[1] == (
            "Dropped a frame of type 9 from the service: this client does not "
            "read its type (2 dropped on this client)"
        )


class TestTimeout:
    async def test_request_times_out_and_the_client_goes_on(
        self, client, service
    ) -> None:
        service.delays["LIST_DOWNLOADS"] = None  # a hung service request
        service.answers["HEALTH"] = {"ok": 1}
        await client.connect()
        assert await client.send_request("LIST_DOWNLOADS", {}, timeout=0.2) == (
            None,
            "Request timeout",
        )
        assert client.is_connected()
        assert await client.send_request("HEALTH", {}) == ({"ok": 1}, None)


class TestDisconnect:
    async def test_service_closing_fails_a_waiting_request_at_once(
        self, client, service
    ) -> None:
        """The events that came before the connection went are still read,
        then None; a request waiting for its reply fails at once."""
        service.delays["LIST_DOWNLOADS"] = None
        await client.connect()
        await client.subscribe()
        waiting = asyncio.ensure_future(client.send_request("LIST_DOWNLOADS", {}))
        await _until(lambda: "LIST_DOWNLOADS" in service.methods())
        await service.push(EventType.REMOVED, Removed((1,)))
        await asyncio.sleep(0.05)
        started = asyncio.get_running_loop().time()
        await service.stop()
        assert await asyncio.wait_for(waiting, 2.0) == (None, "Connection closed")
        assert asyncio.get_running_loop().time() - started < 1.0
        assert not client.is_connected()
        assert (await client.read_event())["type"] == "snapshot"
        assert (await client.read_event())["type"] == "removed"
        assert await client.read_event() is None
        assert await client.read_event() is None  # and stays so

    async def test_client_disconnect_leaves_no_task(self, client, service) -> None:
        await client.connect()
        await client.subscribe()
        await client.disconnect()
        assert not client.is_connected()
        await client.disconnect()  # twice is safe
        assert _others(service) == set()

    async def test_reconnect_after_disconnect(self, client, service) -> None:
        """A new connection's events are its own: what the old one left
        unread is dropped."""
        service.snapshot = Snapshot((DOWNLOAD,))
        await client.connect()
        await client.subscribe()
        await client.disconnect()
        service.snapshot = Snapshot((replace(DOWNLOAD, id=2),))
        assert await client.connect()
        await client.subscribe()
        event = await client.read_event(timeout=2.0)
        assert event["data"]["downloads"][0]["id"] == 2


class TestNoThread:
    async def test_the_client_starts_no_thread(self, client, service) -> None:
        before = set(threading.enumerate())
        service.answers["HEALTH"] = {"ok": 1}
        await client.connect()
        await client.subscribe()
        await client.read_event(timeout=1.0)
        await client.send_request("HEALTH", {})
        assert set(threading.enumerate()) - before == set()
        await client.disconnect()
        assert set(threading.enumerate()) - before == set()
        # Its code is checked too: test_app_loop.py


# ---------------------------------------------------------------------------
# The client API's async stream
# ---------------------------------------------------------------------------
class TestAsyncEventStream:
    async def test_open_subscribes_and_reads(self, service) -> None:
        service.snapshot = Snapshot((DOWNLOAD,))
        stream = await api.AsyncEventStream.open(service.path)
        try:
            assert stream.is_connected()
            assert (await stream.read_event(timeout=2.0))["type"] == "snapshot"
        finally:
            await stream.disconnect()
        assert not stream.is_connected()

    async def test_open_with_no_service(self, sock_dir) -> None:
        with pytest.raises(api.ServiceNotRunning):
            await api.AsyncEventStream.open(sock_dir / "none.sock", connect_timeout=0.1)

    async def test_a_refused_subscription_raises(self, service) -> None:
        service.silent = True
        with pytest.raises(api.RequestFailed, match="Request timeout"):
            await api.AsyncEventStream.open(service.path, timeout=0.1)

    async def test_send_is_a_transport_for_the_async_api(self, service) -> None:
        service.answers["PAUSE_DOWNLOAD"] = {"status": "paused"}
        stream = api.AsyncEventStream.at(service.path)
        assert await stream.send("HEALTH", {}) == (False, None, api.NOT_CONNECTED)
        await stream.connect()
        try:
            assert await api.AsyncServiceAPI(stream.send).pause(1) == api.Changed(
                1, "paused"
            )
            assert service.requests == [("PAUSE_DOWNLOAD", {"download_id": 1})]
        finally:
            await stream.disconnect()

    async def test_the_default_transport_opens_a_connection_per_request(
        self, service, monkeypatch
    ) -> None:
        service.answers["HEALTH"] = {"running": True, "pid": 5}
        monkeypatch.setattr(api, "get_lifecycle", lambda: _At(service.path))
        assert await api.AsyncServiceAPI().health() == api.Health(True, 5)
        assert await api.AsyncServiceAPI().health() == api.Health(True, 5)
        assert len(service.peers) == 2
        await _until(lambda: all(p.writer.is_closing() for p in service.peers))

    async def test_the_default_transport_needs_a_running_service(
        self, sock_dir, monkeypatch
    ) -> None:
        monkeypatch.setattr(api, "get_lifecycle", lambda: _At(sock_dir / "none.sock"))
        with pytest.raises(api.RequestFailed, match="Service is not running"):
            await api.AsyncServiceAPI().pause(1)


class _At:
    """A lifecycle whose socket is at ``path``."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def get_socket_path(self) -> Path:
        return self.path
