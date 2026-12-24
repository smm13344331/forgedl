"""Tests for the service's one IPC client and the shared frame code.

A small stand-in for the service listens on a Unix socket in each test, so
these tests need no running service.
"""

import asyncio
import shutil
import socket
import struct
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from forgedl.service.client import IPCClient, socket_accepts
from forgedl.service.events import STREAM_VERSION, SUBSCRIBE
from forgedl.service.framing import (
    FRAME_HEADER_SIZE,
    ConnectionClosed,
    FrameError,
    FrameTimeout,
    decode_header,
    decode_payload,
    encode_frame,
    read_exact,
    read_frame,
)
from forgedl.service.ipc import IPC_TYPE_EVENT, IPC_TYPE_REQUEST, IPC_TYPE_RESPONSE
from forgedl.service.lifecycle import ServiceLifecycle


@pytest.fixture
def sock_dir():
    """A short folder for sockets: a socket path is limited to about 108 bytes."""
    path = Path(tempfile.mkdtemp(prefix="fdl-"))
    yield path
    shutil.rmtree(path, ignore_errors=True)


class FakeService:
    """The service's side of one IPC connection, driven by the test."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.listener.bind(str(path))
        self.listener.listen(4)
        self.conn: socket.socket | None = None

    def accept(self, timeout: float = 5.0) -> socket.socket:
        self.listener.settimeout(timeout)
        self.conn, _ = self.listener.accept()
        return self.conn

    def read_request(self, timeout: float = 5.0) -> dict:
        msg_type, payload = read_frame(self.conn, timeout)
        assert msg_type == IPC_TYPE_REQUEST
        return decode_payload(payload)

    def reply(self, request: dict, result) -> None:
        reply = {"id": request["id"], "result": result, "error": None}
        self.conn.sendall(encode_frame(IPC_TYPE_RESPONSE, reply))

    def push(self, event_type: str, data: dict, seq: int = 1) -> dict:
        """Send one event of the stream; return the message sent."""
        message = {"v": STREAM_VERSION, "seq": seq, "type": event_type, "data": data}
        self.conn.sendall(encode_frame(IPC_TYPE_EVENT, message))
        return message

    def close(self) -> None:
        if self.conn is not None:
            self.conn.close()
        self.listener.close()


@pytest.fixture
def service(sock_dir):
    fake = FakeService(sock_dir / "s.sock")
    yield fake
    fake.close()


@pytest.fixture
def client(service):
    ipc = IPCClient(service.path)
    yield ipc
    ipc.disconnect()


def _connected(client: IPCClient, service: FakeService) -> IPCClient:
    assert client.connect(timeout=2.0)
    service.accept()
    return client


class TestConnect:
    def test_connects_to_a_listening_socket(self, client, service) -> None:
        assert not client.is_connected()
        _connected(client, service)
        assert client.is_connected()

    def test_no_socket_file(self, sock_dir) -> None:
        ipc = IPCClient(sock_dir / "missing.sock")
        assert ipc.connect(timeout=0.5) is False
        assert not ipc.is_connected()
        assert ipc.send_request("HEALTH", {}) == (None, "Not connected")

    def test_socket_file_with_no_listener(self, sock_dir) -> None:
        path = sock_dir / "stale.sock"
        stale = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        stale.bind(str(path))
        stale.close()  # the file stays; nothing listens
        assert path.exists()
        assert IPCClient(path).connect(timeout=0.5) is False
        assert socket_accepts(path) is False

    def test_socket_accepts_a_listener(self, service) -> None:
        assert socket_accepts(service.path) is True


class TestRequestAndReply:
    def test_request_gets_its_reply(self, client, service) -> None:
        _connected(client, service)
        # An event of the stream arrives before the reply.
        service.push("snapshot", {"downloads": []})

        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(client.send_request, "HEALTH", {"verbose": True})
            request = service.read_request()
            assert request["method"] == "HEALTH"
            assert request["params"] == {"verbose": True}
            service.reply(request, {"running": True})
            assert future.result(timeout=5) == ({"running": True}, None)

        # The snapshot went to the event queue, not to the request.
        assert client.read_event(timeout=1.0)["type"] == "snapshot"

    def test_request_returns_the_whole_reply(self, client, service) -> None:
        _connected(client, service)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(client.request, "LIST_DOWNLOADS", {})
            request = service.read_request()
            service.reply(request, {"downloads": []})
            reply = future.result(timeout=5)
        assert reply == {"id": request["id"], "result": {"downloads": []}, "error": None}

    def test_replies_reach_their_own_requests(self, client, service) -> None:
        _connected(client, service)
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(client.send_request, "GET_DOWNLOAD", {"download_id": 1})
            request_a = service.read_request()
            second = pool.submit(client.send_request, "GET_DOWNLOAD", {"download_id": 2})
            request_b = service.read_request()
            assert request_a["id"] != request_b["id"]
            # Answer in the other order, with an event between the replies.
            service.reply(request_b, {"download": {"id": request_b["params"]["download_id"]}})
            service.push("progress", {"download_id": 1})
            service.reply(request_a, {"download": {"id": request_a["params"]["download_id"]}})
            assert first.result(timeout=5) == ({"download": {"id": 1}}, None)
            assert second.result(timeout=5) == ({"download": {"id": 2}}, None)

    def test_error_reply_gives_a_null_result(self, client, service) -> None:
        _connected(client, service)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(client.send_request, "NOPE", {})
            request = service.read_request()
            reply = {
                "id": request["id"],
                "result": None,
                "error": {"code": 404, "message": "Unknown method: NOPE"},
            }
            service.conn.sendall(encode_frame(IPC_TYPE_RESPONSE, reply))
            assert future.result(timeout=5) == (None, None)


class TestPushedEvents:
    def test_pushed_event_is_read(self, client, service) -> None:
        _connected(client, service)
        sent = service.push("removed", {"download_ids": [7]})
        assert client.read_event(timeout=2.0) == sent

    def test_events_keep_their_order(self, client, service) -> None:
        _connected(client, service)
        for n in range(5):
            service.push("progress", {"download_id": 1, "downloaded_bytes": n}, seq=n)
        got = [client.read_event(timeout=2.0)["seq"] for _ in range(5)]
        assert got == [0, 1, 2, 3, 4]

    def test_subscribe_sends_the_request(self, client, service) -> None:
        _connected(client, service)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(client.subscribe, 5.0)
            request = service.read_request()
            assert request["method"] == SUBSCRIBE
            assert request["params"] == {"version": STREAM_VERSION}
            service.reply(request, {"version": STREAM_VERSION, "seq": 1})
            assert future.result(timeout=5) is None

    def test_clear_events_drops_what_waits(self, client, service) -> None:
        _connected(client, service)
        service.push("removed", {"download_ids": [1]})
        deadline = time.monotonic() + 2.0
        while client._event_queue.empty() and time.monotonic() < deadline:
            time.sleep(0.01)
        client.clear_events()
        assert client.read_event(timeout=0.0) is None

    def test_no_event_gives_none(self, client, service) -> None:
        _connected(client, service)
        started = time.monotonic()
        assert client.read_event(timeout=0.2) is None
        assert time.monotonic() - started < 2.0
        assert client.read_event(timeout=0.0) is None


def raw_frame(msg_type: int, payload: bytes) -> bytes:
    """A frame of any payload, JSON or not."""
    return struct.pack(">I", len(payload)) + struct.pack("<I", msg_type) + payload


class TestDroppedFrames:
    """#8: a frame the reader cannot hand on is counted and logged, never
    dropped silently; the frames after it are read."""

    def test_an_event_that_is_not_json_is_counted_and_logged(
        self, client, service, caplog
    ) -> None:
        _connected(client, service)
        with caplog.at_level("WARNING", logger="forgedl.service.client"):
            service.conn.sendall(raw_frame(IPC_TYPE_EVENT, b"{not json"))
            sent = service.push("removed", {"download_ids": [7]}, seq=2)
            assert client.read_event(timeout=2.0) == sent
        assert client.dropped == 1
        [record] = caplog.records
        assert record.levelname == "WARNING"
        message = record.getMessage()
        assert message.startswith(
            "Dropped an event from the service: it is not JSON (Invalid JSON: "
        )
        assert message.endswith("(1 dropped on this client)")

    def test_a_frame_of_an_unknown_type_is_counted_and_logged(
        self, client, service, caplog
    ) -> None:
        _connected(client, service)
        with caplog.at_level("WARNING", logger="forgedl.service.client"):
            service.conn.sendall(encode_frame(9, {"anything": 1}))
            service.conn.sendall(raw_frame(IPC_TYPE_RESPONSE, b"\xff"))
            sent = service.push("removed", {"download_ids": [7]}, seq=2)
            assert client.read_event(timeout=2.0) == sent
        assert client.dropped == 2
        messages = [record.getMessage() for record in caplog.records]
        assert messages[0] == (
            "Dropped a frame of type 9 from the service: this client does not "
            "read its type (1 dropped on this client)"
        )
        assert messages[1].startswith("Dropped a reply from the service: it is not JSON")
        assert messages[1].endswith("(2 dropped on this client)")


class TestTimeout:
    def test_request_times_out_and_the_client_goes_on(self, client, service) -> None:
        _connected(client, service)
        with ThreadPoolExecutor(max_workers=1) as pool:
            started = time.monotonic()
            future = pool.submit(client.send_request, "SLOW", {}, 0.3)
            slow = service.read_request()
            assert future.result(timeout=5) == (None, "Request timeout")
            assert time.monotonic() - started < 3.0
            assert client.is_connected()

            # A late reply to the request that timed out is dropped, and the
            # next request gets its own reply.
            service.reply(slow, {"late": True})
            future = pool.submit(client.send_request, "HEALTH", {})
            request = service.read_request()
            service.reply(request, {"running": True})
            assert future.result(timeout=5) == ({"running": True}, None)


class TestDisconnect:
    def test_service_closing_fails_a_waiting_request_at_once(
        self, client, service
    ) -> None:
        _connected(client, service)
        service.push("DOWNLOAD_PROGRESS", {"download_id": 3})
        with ThreadPoolExecutor(max_workers=1) as pool:
            started = time.monotonic()
            future = pool.submit(client.send_request, "HEALTH", {}, 30.0)
            service.read_request()
            service.conn.close()
            assert future.result(timeout=5) == (None, "Connection closed")
            assert time.monotonic() - started < 5.0

        deadline = time.monotonic() + 2.0
        while client.is_connected() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert not client.is_connected()
        # An event that arrived before the close can still be read.
        assert client.read_event(timeout=1.0)["data"] == {"download_id": 3}
        assert client.send_request("HEALTH", {}) == (None, "Not connected")

    def test_client_disconnect(self, client, service) -> None:
        _connected(client, service)
        reader = client._reader_thread
        client.disconnect()
        assert not client.is_connected()
        assert reader is not None and not reader.is_alive()
        # The service sees the end of the stream.
        with pytest.raises(ConnectionClosed):
            read_frame(service.conn, 2.0)
        assert client.send_request("HEALTH", {}) == (None, "Not connected")
        client.disconnect()  # a second call is harmless

    def test_reconnect_after_disconnect(self, client, service) -> None:
        _connected(client, service)
        client.disconnect()
        _connected(client, service)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(client.send_request, "HEALTH", {})
            request = service.read_request()
            service.reply(request, {"running": True})
            assert future.result(timeout=5) == ({"running": True}, None)

    def test_context_manager_disconnects(self, service) -> None:
        with IPCClient(service.path) as ipc:
            assert ipc.connect(timeout=2.0)
            service.accept()
        assert not ipc.is_connected()


class TestFraming:
    @pytest.fixture
    def pair(self):
        a, b = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        yield a, b
        a.close()
        b.close()

    def test_header_round_trip(self) -> None:
        frame = encode_frame(IPC_TYPE_EVENT, {"event": "X"})
        length, msg_type = decode_header(frame[:FRAME_HEADER_SIZE])
        assert msg_type == IPC_TYPE_EVENT
        assert length == len(frame) - FRAME_HEADER_SIZE
        assert decode_payload(frame[FRAME_HEADER_SIZE:]) == {"event": "X"}

    def test_encode_frame_max_size(self) -> None:
        with pytest.raises(ValueError):
            encode_frame(IPC_TYPE_REQUEST, {"x": "y" * 64}, max_size=16)

    def test_empty_payload_is_an_empty_object(self) -> None:
        assert decode_payload(b"") == {}

    def test_bad_json_is_a_frame_error(self) -> None:
        with pytest.raises(FrameError):
            decode_payload(b"{not json")

    def test_frame_split_across_sends(self, pair) -> None:
        a, b = pair
        frame = encode_frame(IPC_TYPE_EVENT, {"event": "SPLIT", "data": {"n": 1}})

        def send_slowly() -> None:
            for i in range(0, len(frame), 3):
                a.sendall(frame[i : i + 3])
                time.sleep(0.005)

        sender = threading.Thread(target=send_slowly)
        sender.start()
        msg_type, payload = read_frame(b, 2.0)
        sender.join()
        assert msg_type == IPC_TYPE_EVENT
        assert decode_payload(payload)["event"] == "SPLIT"

    def test_nothing_arrives_and_the_stream_stays_in_step(self, pair) -> None:
        a, b = pair
        with pytest.raises(FrameTimeout):
            read_frame(b, 0.05)
        a.sendall(encode_frame(IPC_TYPE_EVENT, {"event": "LATER"}))
        msg_type, payload = read_frame(b, 2.0)
        assert decode_payload(payload) == {"event": "LATER"}

    def test_frame_cut_short_is_a_frame_error(self, pair) -> None:
        a, b = pair
        frame = encode_frame(IPC_TYPE_EVENT, {"event": "CUT"})
        a.sendall(frame[: FRAME_HEADER_SIZE + 2])
        with pytest.raises(FrameError):
            read_frame(b, 1.0, rest_timeout=0.1)

    def test_frame_longer_than_max_size(self, pair) -> None:
        a, b = pair
        a.sendall(encode_frame(IPC_TYPE_EVENT, {"event": "x" * 100}))
        with pytest.raises(FrameError):
            read_frame(b, 1.0, max_size=10)

    def test_peer_close_is_connection_closed(self, pair) -> None:
        a, b = pair
        a.close()
        with pytest.raises(ConnectionClosed):
            read_frame(b, 1.0)

    def test_read_exact_times_out(self, pair) -> None:
        a, b = pair
        a.sendall(b"abc")
        with pytest.raises(FrameTimeout):
            read_exact(b, 5, 0.05)

    def test_async_server_read_uses_the_same_frames(self) -> None:
        from forgedl.service.ipc import IPCProtocol

        async def read_one() -> object:
            reader = asyncio.StreamReader()
            reader.feed_data(IPCProtocol.encode_request("HEALTH", {}, "req-9"))
            reader.feed_eof()
            return await IPCProtocol.read_frame(reader)

        frame = asyncio.run(read_one())
        assert frame.msg_type == IPC_TYPE_REQUEST
        assert frame.payload == {"id": "req-9", "method": "HEALTH", "params": {}}


class TestUsers:
    """The client's users: the lifecycle's requests and the CLI's watch."""

    def test_lifecycle_request_skips_an_event(self, sock_dir) -> None:
        lifecycle = ServiceLifecycle(str(sock_dir))
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        listener.bind(str(lifecycle.get_socket_path()))
        listener.listen(4)
        listener.settimeout(5.0)
        seen: list[dict] = []

        def serve() -> None:
            # The first connection is the is_service_running() probe.
            for _ in range(2):
                conn, _ = listener.accept()
                with conn:
                    try:
                        conn.sendall(
                            encode_frame(
                                IPC_TYPE_EVENT,
                                {
                                    "v": STREAM_VERSION,
                                    "seq": 1,
                                    "type": "snapshot",
                                    "data": {"downloads": []},
                                },
                            )
                        )
                        msg_type, payload = read_frame(conn, 2.0)
                    except OSError:  # the probe has gone already
                        continue
                    request = decode_payload(payload)
                    seen.append(request)
                    reply = {"id": request["id"], "result": {"running": True}, "error": None}
                    conn.sendall(encode_frame(IPC_TYPE_RESPONSE, reply))

        server = threading.Thread(target=serve, daemon=True)
        server.start()
        try:
            result = lifecycle.send_ipc_request("HEALTH", {}, timeout=5.0)
        finally:
            server.join(timeout=5.0)
            listener.close()
        assert result == (True, {"running": True}, None)
        assert [r["method"] for r in seen] == ["HEALTH"]

    def test_lifecycle_request_without_a_service(self, sock_dir) -> None:
        lifecycle = ServiceLifecycle(str(sock_dir))
        assert lifecycle.send_ipc_request("HEALTH", {}) == (
            False,
            None,
            "Service not running",
        )

    def test_watch_progress_reads_events_through_the_client(self, service) -> None:
        from rich.console import Console

        from forgedl.cli import WatchProgressHandler

        handler = WatchProgressHandler(Console(quiet=True), service.path)
        handler.EVENT_WAIT = 0.2

        def answer_subscribe() -> None:
            service.accept()
            request = service.read_request()
            assert request["method"] == SUBSCRIBE
            service.reply(request, {"version": STREAM_VERSION, "seq": 1})

        server = threading.Thread(target=answer_subscribe, daemon=True)
        server.start()
        assert handler.connect()
        server.join(timeout=5.0)
        handler.start()

        def record(download_id: int, status: str, done: int = 0, error=None) -> dict:
            return {
                "id": download_id,
                "url": f"http://127.0.0.1:9/{download_id}.bin",
                "output_path": f"/downloads/{download_id}.bin",
                "status": status,
                "downloaded_bytes": done,
                "total_bytes": 20,
                "error": error,
                "chunks": [],
            }

        try:
            service.push(
                "snapshot",
                {"downloads": [record(5, "downloading"), record(6, "downloading")]},
                seq=1,
            )
            service.push(
                "progress",
                {
                    "download_id": 5,
                    "downloaded_bytes": 10,
                    "total_bytes": 20,
                    "progress": 50.0,
                    "speed_bytes_per_sec": 1.0,
                    "status": "downloading",
                },
                seq=2,
            )
            service.push("completed", {"download": record(5, "completed", 20)}, seq=3)
            service.push(
                "error", {"download": record(6, "failed", error="boom")}, seq=4
            )
            asyncio.run(handler.read_events({5, 6}))
            assert handler.completed_downloads == {5}
            assert handler.error_downloads == {6}
            assert 5 in handler.download_tasks
            assert handler.download_info[5]["downloaded_bytes"] == 20
            assert handler.is_connected()

            service.conn.close()
            deadline = time.monotonic() + 2.0
            while handler.is_connected() and time.monotonic() < deadline:
                time.sleep(0.01)
            assert not handler.is_connected()
        finally:
            handler.stop()
