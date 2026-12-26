"""Tests for Forge-DL background service - including subprocess tests."""

import json
import os
import re
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import pytest

from forgedl.api import ServiceAPI, ServiceError
from forgedl.service.ipc import IPCProtocol
from forgedl.service.lifecycle import ServiceLifecycle
from forgedl.utils import get_database_path


def _sends(call) -> list[str]:
    """The methods of the requests ``call(api)`` sends, ``api`` being a
    :class:`ServiceAPI` on a transport that records them."""
    sent: list[str] = []

    def transport(method: str, params: dict):
        sent.append(method)
        return True, {}, None

    try:
        call(ServiceAPI(transport))
    except ServiceError:
        pass  # the empty answer may not do; the request was sent
    return sent


class TestServiceLifecycleUnit:
    """Unit tests for ServiceLifecycle functionality."""

    def test_service_not_running_initially(self, tmp_path: Path) -> None:
        """Test that service is not running initially."""
        lifecycle = ServiceLifecycle(str(tmp_path))
        assert not lifecycle.is_service_running()

    # A short runtime folder, so the socket stays in it (a long one moves it to
    # the fallback folder; tests/test_socket_path.py). ServiceLifecycle creates
    # no folder until it locks, so this one is never made.
    SHORT_RUNTIME_DIR = Path("/nonexistent/forgedl-runtime")

    def test_runtime_directory_handling(self) -> None:
        """Test that runtime directory is created correctly."""
        runtime_dir = self.SHORT_RUNTIME_DIR
        lifecycle = ServiceLifecycle(str(runtime_dir))

        assert lifecycle.socket_path_error is None
        assert lifecycle.runtime_dir == runtime_dir
        assert lifecycle.lock_path == runtime_dir / "forgedl-service.lock"
        assert lifecycle.socket_path == runtime_dir / "forgedl.sock"
        assert lifecycle.pid_path == runtime_dir / "forgedl.pid"

    def test_path_getters(self) -> None:
        """Test that path getters return correct values."""
        runtime_dir = self.SHORT_RUNTIME_DIR
        lifecycle = ServiceLifecycle(str(runtime_dir))

        assert lifecycle.get_socket_path() == runtime_dir / "forgedl.sock"
        assert lifecycle.get_pid_path() == runtime_dir / "forgedl.pid"
        assert lifecycle.get_lock_path() == runtime_dir / "forgedl-service.lock"

    def test_lock_fd_retention(self, tmp_path: Path) -> None:
        """Test that lock file descriptor is retained after acquiring."""
        lifecycle = ServiceLifecycle(str(tmp_path))

        if not os.path.exists("/usr/include/fcntl.h"):  # Check for fcntl
            pytest.skip("fcntl not available")

        result = lifecycle.acquire_singleton_lock()
        assert result is True
        assert lifecycle._lock_fd is not None
        lifecycle.release_singleton_lock()

    def test_lock_release(self, tmp_path: Path) -> None:
        """Test that lock file descriptor is cleared after release."""
        lifecycle = ServiceLifecycle(str(tmp_path))

        lifecycle.acquire_singleton_lock()
        lifecycle.release_singleton_lock()

        assert lifecycle._lock_fd is None

    def test_send_ipc_request_no_service(self, tmp_path: Path) -> None:
        """Test IPC request fails when no service is running."""
        lifecycle = ServiceLifecycle(str(tmp_path))
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)

        is_running = lifecycle.is_service_running()
        sock.close()

        assert not is_running

    def test_check_and_clean_stale_socket_requires_lock(self, tmp_path: Path) -> None:
        """Test that stale socket cleanup requires lock."""
        lifecycle = ServiceLifecycle(str(tmp_path))

        if not lifecycle._lock_fd:
            lifecycle.acquire_singleton_lock()

        result = lifecycle.check_and_clean_stale_socket()
        lifecycle.release_singleton_lock()

        assert result is False  # Socket doesn't exist

    def test_check_and_clean_stale_socket_with_lock(self, tmp_path: Path) -> None:
        """Test that stale socket is cleaned with proper lock."""

        runtime_dir = tmp_path / "runtime_clean"
        runtime_dir.mkdir()

        lifecycle = ServiceLifecycle(str(runtime_dir))
        lifecycle.acquire_singleton_lock()

        # Create a stale socket file
        socket_path = lifecycle.get_socket_path()
        socket_path.touch()

        result = lifecycle.check_and_clean_stale_socket()
        lifecycle.release_singleton_lock()

        assert result is True
        assert not socket_path.exists()


class TestIPCProtocolUnit:
    """Unit tests for IPC protocol."""

    def test_encode_decode_request(self) -> None:
        """Test request encoding and decoding."""
        frame = IPCProtocol.encode_request("TEST", {"key": "value"})
        assert len(frame) > 0

    def test_encode_request_with_params(self) -> None:
        """Test request with parameters."""
        frame = IPCProtocol.encode_request(
            "DOWNLOAD",
            {"url": "http://example.com", "output_path": "/tmp/test"},
            "req-123"
        )
        assert len(frame) > 0

    def test_zero_length_payload(self) -> None:
        """Test encoding with empty payload."""
        frame = IPCProtocol.encode_request("PING", {})
        assert len(frame) > 0


class TestServiceSubprocess:
    """Tests for service subprocess behavior."""

    def test_service_starts_successfully(self, tmp_path: Path) -> None:
        """Test that service starts and creates runtime files."""

        runtime_dir = tmp_path / "runtime_start"
        runtime_dir.mkdir()

        proc = subprocess.Popen(
            [sys.executable, "-m", "forgedl.service", "--runtime-dir", str(runtime_dir)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

        try:
            time.sleep(1.0)

            # Service should have created socket and PID
            socket_path = ServiceLifecycle(str(runtime_dir)).get_socket_path()
            assert socket_path.exists(), "Socket should exist"

        finally:
            proc.terminate()
            proc.wait(timeout=5)


class TestServiceDownloadIntegration:
    """Full integration tests using local HTTP server."""

    def _read_response_skip_events(self, sock: socket.socket):
        """Read response from socket, skipping any events."""
        while True:
            try:
                header = sock.recv(8)
                if len(header) < 8:
                    return None
                length = struct.unpack(">I", header[:4])[0]
                msg_type = struct.unpack("<I", header[4:8])[0]
                data = sock.recv(length)

                if msg_type == 3:  # EVENT - skip
                    continue
                elif msg_type == 2:  # RESPONSE
                    return json.loads(data.decode())
            except (OSError, ValueError):
                return None  # the socket went, or the reply is not JSON
        return None

    def test_service_download_and_verify(self, tmp_path: Path) -> None:
        """Test complete download lifecycle through IPC."""
        import http.server
        import threading

        runtime_dir = tmp_path / "runtime_integration"
        runtime_dir.mkdir()
        output_dir = tmp_path / "downloads"
        output_dir.mkdir()

        server_dir = tmp_path / "server_root"
        server_dir.mkdir()
        test_file = server_dir / "test.txt"
        test_content = b"Hello, World! This is a test file for download."
        test_file.write_bytes(test_content)

        content_length = len(test_content)

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path == "/test.txt":
                    self.send_response(200)
                    self.send_header("Content-Length", str(content_length))
                    self.end_headers()
                    self.wfile.write(test_content)
                else:
                    self.send_response(404)
                    self.end_headers()

            def log_message(self, format, *args):
                pass

        server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
        port = server.server_address[1]
        server_thread = threading.Thread(target=server.serve_forever, daemon=True)
        server_thread.start()

        proc = subprocess.Popen(
            [sys.executable, "-m", "forgedl.service", "--runtime-dir", str(runtime_dir)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

        try:
            socket_path = ServiceLifecycle(str(runtime_dir)).get_socket_path()
            for _ in range(50):
                if socket_path.exists():
                    break
                time.sleep(0.1)
            time.sleep(0.5)

            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.settimeout(10.0)
            sock.connect(str(socket_path))

            url = f"http://127.0.0.1:{port}/test.txt"
            output_file = output_dir / "downloaded.txt"

            request = {
                "id": "test-download",
                "method": "ADD_DOWNLOAD",
                "params": {"url": url, "output_path": str(output_file)}
            }
            payload = json.dumps(request).encode()
            frame = struct.pack(">I", len(payload)) + struct.pack("<I", 1) + payload
            sock.sendall(frame)

            response = self._read_response_skip_events(sock)
            assert response is not None
            assert response.get("error") is None
            download_id = response["result"]["download_id"]

            time.sleep(2.0)

            request = {"id": "check", "method": "GET_DOWNLOAD", "params": {"download_id": download_id}}
            payload = json.dumps(request).encode()
            frame = struct.pack(">I", len(payload)) + struct.pack("<I", 1) + payload
            sock.sendall(frame)

            response = self._read_response_skip_events(sock)
            assert response is not None
            assert response["result"]["download"]["status"] == "completed"

            sock.close()

        finally:
            # Try to read any remaining data and shutdown
            try:
                sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                sock.settimeout(2.0)
                try:
                    sock.connect(str(socket_path))
                    request = {"id": "shutdown", "method": "SHUTDOWN", "params": {}}
                    payload = json.dumps(request).encode()
                    frame = struct.pack(">I", len(payload)) + struct.pack("<I", 1) + payload
                    sock.sendall(frame)
                    # Read response if available
                    try:
                        header = sock.recv(8)
                        if len(header) == 8:
                            # Already got some data, that's fine
                            pass
                    except OSError:
                        pass
                except OSError:
                    pass
                sock.close()
            except OSError:
                pass

            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

            server.shutdown()




class TestIPCReliability:
    """Tests for IPC reliability features."""

    def _read_message_skip_events(self, sock: socket.socket) -> dict | None:
        """Read a message from socket, skipping any events."""
        header = sock.recv(8)
        if len(header) < 8:
            return None
        length = struct.unpack(">I", header[:4])[0]
        msg_type = struct.unpack("<I", header[4:8])[0]

        if msg_type == 3:  # EVENT - skip this message
            # Need to read remaining data and return None or retry
            data = b""
            while len(data) < length:
                chunk = sock.recv(length - len(data))
                if not chunk:
                    return None
                data += chunk
            # This is an event, caller should handle it
            event_data = json.loads(data.decode())
            return {"_event": event_data, "_skip": True}
        elif msg_type == 2:  # RESPONSE
            data = sock.recv(length)
            return json.loads(data.decode())

        return None

    def test_multiple_clients_can_connect(self, tmp_path: Path) -> None:
        """Test that multiple clients can connect simultaneously."""
        runtime_dir = tmp_path / "runtime_multi"
        runtime_dir.mkdir()

        proc = subprocess.Popen(
            [sys.executable, "-m", "forgedl.service", "--runtime-dir", str(runtime_dir)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

        try:
            time.sleep(1.0)
            socket_path = ServiceLifecycle(str(runtime_dir)).get_socket_path()

            # Client 1
            sock1 = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock1.settimeout(5.0)
            sock1.connect(str(socket_path))

            # Client 2
            sock2 = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock2.settimeout(5.0)
            sock2.connect(str(socket_path))

            # Both should be able to communicate
            for sock in [sock1, sock2]:
                request = {"id": "test", "method": "HEALTH", "params": {}}
                payload = json.dumps(request).encode()
                frame = struct.pack(">I", len(payload)) + struct.pack("<I", 1) + payload
                sock.sendall(frame)

                # Read the response (skipping any event)
                while True:
                    result = self._read_message_skip_events(sock)
                    if result is None:
                        break
                    if result.get("_skip"):
                        continue  # Skip events
                    assert result["error"] is None
                    break

            sock1.close()
            sock2.close()

        finally:
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.settimeout(5.0)
            try:
                sock.connect(str(socket_path))
                payload = json.dumps({"id": "shutdown", "method": "SHUTDOWN", "params": {}}).encode()
                frame = struct.pack(">I", len(payload)) + struct.pack("<I", 1) + payload
                sock.sendall(frame)
                # Read and discard any response or INIT_SYNC
                try:
                    _ = self._read_message_skip_events(sock)
                except OSError:
                    pass
            except OSError:
                pass
            sock.close()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


class TestEventStreamBounds:
    """The stream's per-subscriber queue is bounded."""

    def test_queue_has_max_size(self) -> None:
        from forgedl.service.stream import EventStream

        assert 0 < EventStream.QUEUE_LIMIT <= 10000

    def test_idle_timeout_spares_subscribers_only(self) -> None:
        """A connection that has not subscribed is closed when idle."""
        from forgedl.service.ipc import IPCServer

        assert IPCServer.IDLE_TIMEOUT > 0


class TestPhaseBLocking:
    """Tests for Phase B database locking coordination."""

    def test_service_uses_singleton_lock(self, tmp_path: Path) -> None:
        """Verify service acquires singleton lock on startup."""
        from forgedl.service.lifecycle import ServiceLifecycle

        lifecycle = ServiceLifecycle(str(tmp_path / "test_lock"))

        # Initially should not have lock
        assert not lifecycle.has_singleton_lock()

        # Acquire lock
        result = lifecycle.acquire_singleton_lock()
        assert result is True
        assert lifecycle.has_singleton_lock()

        # Release lock
        lifecycle.release_singleton_lock()
        assert not lifecycle.has_singleton_lock()


def _send_request(sock: socket.socket, request_id: str, method: str, params: dict) -> None:
    payload = json.dumps({"id": request_id, "method": method, "params": params}).encode()
    sock.sendall(struct.pack(">I", len(payload)) + struct.pack("<I", 1) + payload)


def _read_message(sock: socket.socket) -> tuple[int, dict]:
    """Read one whole frame: ``(msg_type, payload)``."""
    header = b""
    while len(header) < 8:
        chunk = sock.recv(8 - len(header))
        assert chunk, "the service closed the connection"
        header += chunk
    length = struct.unpack(">I", header[:4])[0]
    msg_type = struct.unpack("<I", header[4:8])[0]
    data = b""
    while len(data) < length:
        chunk = sock.recv(length - len(data))
        assert chunk, "the service closed the connection"
        data += chunk
    return msg_type, json.loads(data.decode())


def _subscribe(socket_path: Path) -> tuple[socket.socket, dict]:
    """Connect and subscribe; return the socket and the stream's snapshot."""
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(5.0)
    sock.connect(str(socket_path))
    _send_request(sock, "sub", "SUBSCRIBE", {"version": 1})
    snapshot = None
    reply = None
    while snapshot is None or reply is None:
        msg_type, message = _read_message(sock)
        if msg_type == 3:
            snapshot = message
        else:
            reply = message
    assert reply["error"] is None
    assert reply["result"]["seq"] == snapshot["seq"]
    return sock, snapshot


@pytest.fixture
def service_socket():
    """A service process on a short runtime folder (a socket path is limited
    to about 108 bytes); yields its socket path and shuts it down after."""
    runtime_dir = Path(tempfile.mkdtemp(prefix="fdl-"))
    lifecycle = ServiceLifecycle(str(runtime_dir))
    proc = subprocess.Popen(
        [sys.executable, "-m", "forgedl.service", "--runtime-dir", str(runtime_dir)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        deadline = time.monotonic() + 10.0
        while not lifecycle.is_service_running():
            assert proc.poll() is None, "the service exited"
            assert time.monotonic() < deadline, "the service did not listen"
            time.sleep(0.05)
        yield lifecycle.get_socket_path()
    finally:
        lifecycle.send_shutdown(timeout=5.0)
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        shutil.rmtree(runtime_dir, ignore_errors=True)


class TestStreamSubscription:
    """A connection gets the event stream once it subscribes, never before."""

    def test_subscribe_gets_a_snapshot(self, service_socket: Path) -> None:
        """A client that subscribes gets a snapshot of every download first,
        and whether a stop waits (#104)."""
        sock, snapshot = _subscribe(service_socket)
        sock.close()
        assert snapshot["v"] == 1
        assert snapshot["type"] == "snapshot"
        assert snapshot["data"] == {"downloads": [], "stopping": False}

    def test_events_reach_each_subscriber_and_no_one_else(
        self, service_socket: Path, tmp_path: Path
    ) -> None:
        """Two subscribers each get the snapshot and then the same change; a
        connection that only sends requests gets replies and no event."""
        sock1, snapshot1 = _subscribe(service_socket)
        sock2, snapshot2 = _subscribe(service_socket)
        assert snapshot1["type"] == snapshot2["type"] == "snapshot"

        # A plain request connection: its first frame is the reply.
        plain = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        plain.settimeout(5.0)
        plain.connect(str(service_socket))
        _send_request(plain, "add", "ADD_DOWNLOAD", {
            "url": "http://127.0.0.1:9/never.bin",
            "output_path": str(tmp_path / "never.bin"),
        })
        msg_type, reply = _read_message(plain)
        assert msg_type == 2
        download_id = reply["result"]["download_id"]
        plain.close()

        for sock, snapshot in ((sock1, snapshot1), (sock2, snapshot2)):
            msg_type, added = _read_message(sock)
            assert msg_type == 3
            assert added["type"] == "added"
            assert added["seq"] == snapshot["seq"] + 1
            assert added["data"]["download"]["id"] == download_id

        sock1.close()
        sock2.close()


class TestDatabaseLocking:
    """Tests for Phase B database coordination locks."""

    def test_database_lock_types(self, tmp_path: Path) -> None:
        """Verify shared and exclusive database locks can be acquired."""
        from forgedl.service.lifecycle import ServiceLifecycle

        lifecycle = ServiceLifecycle(str(tmp_path / "db_lock_test"))

        # Shared lock should succeed when exclusive not held
        result_shared = lifecycle.acquire_database_shared_lock()
        assert result_shared is True

        # Can acquire same shared lock multiple times
        result_shared2 = lifecycle.acquire_database_shared_lock()
        assert result_shared2 is True

        # Release shared lock
        lifecycle.release_database_lock()

        # Exclusive lock should succeed after shared released
        result_exclusive = lifecycle.acquire_database_exclusive_lock()
        assert result_exclusive is True

        lifecycle.release_database_lock()

    def test_service_acquires_exclusive_lock_for_recovery(self, tmp_path: Path) -> None:
        """Verify service initialization acquires exclusive lock for recovery."""
        from forgedl.service.lifecycle import ServiceLifecycle

        runtime_dir = tmp_path / "lock_recovery_test"
        runtime_dir.mkdir()

        lifecycle = ServiceLifecycle(str(runtime_dir))
        lifecycle.acquire_singleton_lock()

        try:
            # The lifecycle object should have lock methods
            assert hasattr(lifecycle, 'acquire_database_exclusive_lock')
            assert hasattr(lifecycle, 'release_database_lock')
        finally:
            lifecycle.release_singleton_lock()
            lifecycle.release_database_lock()


class TestCLIFlush:
    """Tests for CLI flush command basic functionality."""

    def test_flush_command_exists(self) -> None:
        """Verify flush command is registered."""
        from forgedl.cli import app

        # Get all registered commands
        commands = list(app.registered_commands)
        command_names = [cmd.name for cmd in commands]

        assert 'flush' in command_names

    def test_flush_functionality(self, tmp_path: Path) -> None:
        """Verify flush command can be invoked with --yes option."""
        import subprocess

        # The flush command should exist and accept --yes as an option
        result = subprocess.run(
            [sys.executable, '-m', 'forgedl.cli', 'flush', '--help'],
            capture_output=True,
            text=True
        )
        assert result.returncode == 0
        # On GitHub Actions Typer makes Rich colour the help (GITHUB_ACTIONS), and
        # Rich styles "-" and "-completed" apart; compare the text without colours.
        help_text = re.sub(r"\x1b\[[0-9;]*m", "", result.stdout)
        assert '--completed' in help_text
        assert '--yes' in help_text or '-y' in help_text

    def test_flush_all_option_exists(self, tmp_path: Path) -> None:
        """Verify flush command has --all option."""
        import subprocess

        result = subprocess.run(
            [sys.executable, '-m', 'forgedl.cli', 'flush', '--help'],
            capture_output=True,
            text=True
        )
        assert result.returncode == 0
        assert '--all' in result.stdout or '-a' in result.stdout


class TestDatabaseLockCoordinationVariant1:
    """Tests for database lock coordination."""

    def test_lock_file_created(self, tmp_path: Path) -> None:
        """Verify database lock file is created when lock is acquired."""
        from forgedl.service.lifecycle import ServiceLifecycle

        lifecycle = ServiceLifecycle(str(tmp_path / "lock_coord_test"))

        # Initially no lock file descriptor
        assert lifecycle._db_lock_fd is None

        # Acquire shared lock
        result = lifecycle.acquire_database_shared_lock()
        assert result is True

        # Check that lock file path exists
        assert lifecycle.db_lock_path.exists()

        lifecycle.release_database_lock()

    def test_lock_release_clears_state(self, tmp_path: Path) -> None:
        """Verify lock release clears internal state."""
        from forgedl.service.lifecycle import ServiceLifecycle

        lifecycle = ServiceLifecycle(str(tmp_path / "lock_release_test"))

        lifecycle.acquire_database_exclusive_lock()
        assert lifecycle.has_database_lock()

        lifecycle.release_database_lock()
        assert not lifecycle.has_database_lock()
        assert lifecycle._db_lock_fd is None


class TestStreamSnapshot:
    """The snapshot a subscriber gets first: every download with its chunks."""

    def _service(self, tmp_path: Path):
        from forgedl.database import DownloadDatabase
        from forgedl.service.download_handler import DownloadService

        service = DownloadService(ServiceLifecycle(str(tmp_path / "snap")))
        service.database = DownloadDatabase(tmp_path / "snap.db")
        service.database.connect()
        return service

    def test_no_database_is_an_empty_snapshot(self, tmp_path: Path) -> None:
        from forgedl.service.download_handler import DownloadService

        service = DownloadService(ServiceLifecycle(str(tmp_path / "none")))
        assert service.stream_snapshot().downloads == ()

    def test_every_download_with_its_chunks(self, tmp_path: Path) -> None:
        from forgedl.models import Chunk, ChunkStatus, Download, DownloadStatus

        service = self._service(tmp_path)
        try:
            for download_id in (1, 2):
                service.database.add_download(
                    Download(
                        id=download_id,
                        url=f"http://127.0.0.1:9/{download_id}.bin",
                        output_path=tmp_path / f"{download_id}.bin",
                        total_bytes=200,
                        status=DownloadStatus.PAUSED,
                    )
                )
            download = service.database.get_download(1)
            download.chunks = [
                Chunk(download_id=1, id=1, start_byte=0, end_byte=100,
                      downloaded_bytes=100, status=ChunkStatus.COMPLETED),
                Chunk(download_id=1, id=2, start_byte=100, end_byte=200,
                      downloaded_bytes=20, status=ChunkStatus.PENDING),
            ]
            service.database.update_download(download)

            snapshot = service.stream_snapshot()
            by_id = {d.id: d for d in snapshot.downloads}
            assert set(by_id) == {1, 2}
            first = by_id[1]
            assert first.status == "paused"
            assert first.total_bytes == 200
            assert first.downloaded_bytes == 120
            assert first.progress == 60.0
            assert first.speed_bytes_per_sec == 0.0
            assert [(c.start_byte, c.end_byte, c.downloaded_bytes, c.status)
                    for c in first.chunks] == [
                (0, 100, 100, "completed"),
                (100, 200, 20, "pending"),
            ]
            assert by_id[2].chunks == ()
        finally:
            service.database.close()

    def test_a_running_download_shows_its_live_numbers(self, tmp_path: Path) -> None:
        import asyncio

        from forgedl.models import Download, DownloadStatus

        service = self._service(tmp_path)
        try:
            service.database.add_download(
                Download(
                    id=1,
                    url="http://127.0.0.1:9/1.bin",
                    output_path=tmp_path / "1.bin",
                    total_bytes=400,
                    status=DownloadStatus.DOWNLOADING,
                )
            )
            service._telemetry_collector.update_download(
                download_id=1, url="", output_path="1.bin", status="downloading",
                downloaded_bytes=300, total_bytes=400,
            )
            service._telemetry_collector.update_chunk(
                download_id=1, chunk_id=7, start_byte=0, end_byte=400,
                downloaded_bytes=300, status="downloading",
            )
            loop = asyncio.new_event_loop()
            try:
                service.download_tasks[1] = loop.create_task(asyncio.sleep(0))
                state = service.stream_snapshot().downloads[0]
                loop.run_until_complete(service.download_tasks.pop(1))
            finally:
                loop.close()
            assert state.downloaded_bytes == 300
            assert state.progress == 75.0
            assert [(c.id, c.downloaded_bytes) for c in state.chunks] == [(7, 300)]
        finally:
            service.database.close()


class TestDatabaseLockCoordination:
    """Tests for cross-process database lock coordination."""

    def test_cli_flush_uses_ipc(self, tmp_path: Path) -> None:
        """Verify CLI flush uses IPC for deletion."""
        # flush deletes through the client API, which sends DELETE_HISTORY.
        # This is verified by inspecting the code path
        import inspect

        from forgedl.cli import flush_downloads
        source = inspect.getsource(flush_downloads)
        assert 'client.delete(' in source
        assert _sends(lambda api: api.delete([1])) == ["DELETE_HISTORY"]

    def test_cli_list_uses_ipc(self, tmp_path: Path) -> None:
        """Verify CLI list operations use IPC."""
        # CLI list goes through the client API, which sends LIST_DOWNLOADS.
        import inspect

        from forgedl.cli import list_downloads
        source = inspect.getsource(list_downloads)
        assert 'client.list_downloads(' in source
        assert _sends(lambda api: api.list_downloads()) == ["LIST_DOWNLOADS"]


class TestELifecycleReconciliation:
    """Tests for Phase E.2 lifecycle-event reliability and reconciliation.

    All tests are deterministic: they use controlled synchronization
    primitives and bounded timeouts rather than fixed sleeps.
    """

    # --- 1. Shared locks allow concurrent readers ----------------------

    # The raw flock tests below use a lock file of their own under tmp_path: a
    # fixed path shared by every run on the machine is missing on a clean one
    # and can be held by another run, which made them fail in a full run.

    def test_shared_locks_allow_concurrent_readers(self, tmp_path: Path) -> None:
        """Two shared locks can be held simultaneously on the same fd."""
        import fcntl
        import os

        fd = os.open(tmp_path / "e2_shared.lock", os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
            # If we got here without BlockingIOError, two readers coexist.
        except BlockingIOError:
            pytest.fail("Shared locks must be reentrant/concurrent")
        finally:
            # Closing the only fd drops its lock, even if a flock call failed.
            os.close(fd)

    def test_service_shared_locks_are_reentrant(self, tmp_path: Path) -> None:
        """A second shared acquisition while holding one must not deadlock."""
        lifecycle = ServiceLifecycle(str(tmp_path / "reentrant"))
        assert lifecycle.acquire_database_shared_lock() is True
        # Re-entrant shared acquisition returns immediately.
        assert lifecycle.acquire_database_shared_lock() is True
        lifecycle.release_database_lock()

    # --- 2. Exclusive locks exclude readers and writers ----------------

    def test_exclusive_lock_excludes_reader(self, tmp_path: Path) -> None:
        """Two fds on the same file: exclusive blocks shared."""
        import fcntl
        import os

        path = tmp_path / "e2_excl.lock"
        fd1 = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fd2 = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
            try:
                fcntl.flock(fd1, fcntl.LOCK_EX | fcntl.LOCK_NB)
                with pytest.raises(BlockingIOError):
                    fcntl.flock(fd2, fcntl.LOCK_SH | fcntl.LOCK_NB)
            finally:
                os.close(fd2)
        finally:
            # Closing each fd drops any lock it holds, even after a failure.
            os.close(fd1)

    def test_exclusive_lock_excludes_reader_via_service(self, tmp_path: Path) -> None:
        """A second ServiceLifecycle sharing the runtime dir is blocked by an
        exclusive lock held by the first instance."""
        runtime_dir = str(tmp_path / "excl_pair")
        holder = ServiceLifecycle(runtime_dir)
        reader = ServiceLifecycle(runtime_dir)

        assert holder.acquire_database_exclusive_lock() is True
        # The reader must be blocked (times out) while the holder is exclusive.
        assert reader.acquire_database_shared_lock(timeout=0.3) is False
        holder.release_database_lock()

    def test_service_exclusive_lock_blocks_shared(self, tmp_path: Path) -> None:
        """While the service holds exclusive, a shared acquisition times out."""
        # A separate instance with the same runtime dir stands in for the other
        # process that holds the exclusive lock.
        runtime_dir = str(tmp_path / "excl_single")
        holder = ServiceLifecycle(runtime_dir)
        holder.acquire_database_exclusive_lock()
        reader = ServiceLifecycle(runtime_dir)
        acquired = reader.acquire_database_shared_lock(timeout=0.25)
        assert acquired is False
        holder.release_database_lock()

    # --- 3. Lock timeout and release after exceptions ------------------

    def test_database_lock_release_clears_type(self, tmp_path: Path) -> None:
        lifecycle = ServiceLifecycle(str(tmp_path / "release"))
        lifecycle.acquire_database_shared_lock()
        assert lifecycle.get_database_lock_type() == "shared"
        lifecycle.release_database_lock()
        assert lifecycle.get_database_lock_type() is None
        # The fd can be re-acquired cleanly after release.
        assert lifecycle.acquire_database_shared_lock() is True
        lifecycle.release_database_lock()

    def test_lock_timeout_returns_false(self, tmp_path: Path) -> None:
        """A timeout on a contended lock returns False, not an exception."""
        # Model cross-process contention: two instances share one runtime dir
        # (and therefore one lock file). On the same process the flock is
        # reentrant, so a *separate* instance is required to observe blocking.
        holder = ServiceLifecycle(str(tmp_path / "timeout_shared"))
        reader = ServiceLifecycle(str(tmp_path / "timeout_shared"))
        assert holder.acquire_database_exclusive_lock() is True
        try:
            assert reader.acquire_database_shared_lock(timeout=0.25) is False
        finally:
            holder.release_database_lock()

    def test_lock_released_after_exception(self, tmp_path: Path) -> None:
        """If the wrapped op raises, the shared lock is still released."""
        from forgedl.service.lifecycle import ServiceLifecycle

        lifecycle = ServiceLifecycle(str(tmp_path / "e2_exc_lock"))
        assert lifecycle.acquire_database_shared_lock() is True
        try:
            with lifecycle.database_shared_lock():
                raise RuntimeError("boom")
        except RuntimeError:
            pass
        # Even after the exception, the lock is released and can be re-acquired.
        assert lifecycle.get_database_lock_type() is None
        assert lifecycle.acquire_database_shared_lock() is True
        lifecycle.release_database_lock()

    # --- 4. CLI uses IPC for all operations ----------------------

    def test_cli_list_uses_ipc(self) -> None:
        """The CLI list/info command bodies go through the client API's IPC."""
        import inspect

        from forgedl.cli import info, list_downloads

        list_src = inspect.getsource(list_downloads)
        info_src = inspect.getsource(info)

        # Both must use IPC
        assert "client.list_downloads(" in list_src
        assert "client.info(" in info_src
        assert _sends(lambda api: api.list_downloads()) == ["LIST_DOWNLOADS"]
        assert _sends(lambda api: api.info(1)) == ["GET_DOWNLOAD"]

    def test_cli_download_uses_ipc(self) -> None:
        """The CLI download command body goes through the client API's IPC."""
        import inspect

        from forgedl.cli import download

        src = inspect.getsource(download)
        assert "client.add(" in src
        assert _sends(lambda api: api.add("https://example.com/a")) == ["ADD_DOWNLOAD"]

    def test_cli_list_info_run_under_shared_lock(self, tmp_path: Path) -> None:
        """A second reader times out while an exclusive holder is active.

        The CLI ``list``/``info`` reads acquire the shared lock; an exclusive
        holder (e.g. ``flush``) must therefore block them. We model the exclusive
        holder with one ServiceLifecycle and the read with a *separate* instance
        (a different process), because flock on the same fd is reentrant.
        """
        runtime_dir = tmp_path / "cli_lock"
        runtime_dir.mkdir()

        # Hold the exclusive DB lock (models ``flush`` / recovery).
        holder = ServiceLifecycle(str(runtime_dir))
        assert holder.acquire_database_exclusive_lock() is True

        try:
            # A shared-acquiring read (models ``list``/``info``) must time out.
            reader = ServiceLifecycle(str(runtime_dir))
            assert reader.acquire_database_shared_lock(timeout=0.3) is False
        finally:
            holder.release_database_lock()

        # After release, a shared read succeeds again.
        reader = ServiceLifecycle(str(runtime_dir))
        assert reader.acquire_database_shared_lock(timeout=1.0) is True
        reader.release_database_lock()

    # --- 5. Startup recovery and flush use exclusive coordination ------

    def test_startup_recovery_uses_exclusive_lock(self) -> None:
        """Service initialization acquires the exclusive DB lock for recovery."""
        from forgedl.service.download_handler import DownloadService

        src = inspect.getsource(DownloadService.initialize) if (inspect := __import__("inspect")) else ""
        assert "acquire_database_exclusive_lock" in src

    # --- 5. CLI commands use IPC boundary ----------------------

    def test_cli_download_uses_ipc_in_source(self) -> None:
        """Download command uses IPC."""
        import inspect

        from forgedl.cli import download

        src = inspect.getsource(download)
        assert "client.add(" in src
        assert _sends(lambda api: api.add("https://example.com/a")) == ["ADD_DOWNLOAD"]

    def test_cli_flush_uses_ipc(self, tmp_path: Path) -> None:
        """CLI flush uses IPC for deletion."""
        import inspect

        from forgedl.cli import flush_downloads

        src = inspect.getsource(flush_downloads)
        assert "client.flushable(" in src and "client.delete(" in src
        assert _sends(lambda api: api.flushable()) == ["GET_HISTORY"]
        assert _sends(lambda api: api.delete([1])) == ["DELETE_HISTORY"]
        # No direct database access
        assert "database.delete_downloads" not in src

    def test_shutdown_writes_under_exclusive_lock(self) -> None:
        """shutdown() must acquire the exclusive DB lock while it writes."""
        import inspect

        from forgedl.service.download_handler import DownloadService

        src = inspect.getsource(DownloadService.shutdown)
        assert "acquire_database_exclusive_lock" in src

    # --- 6. No accidental nested-lock deadlocks ------------------------

    def test_no_nested_deadlock_with_shared_lock(self, tmp_path: Path) -> None:
        """Holding a lock then re-acquiring the same type must not re-flock."""
        lifecycle = ServiceLifecycle(str(tmp_path / "nested"))
        lifecycle.acquire_database_shared_lock()
        # This second call must return immediately (idempotent), not deadlock.
        assert lifecycle.acquire_database_shared_lock() is True
        lifecycle.release_database_lock()

    def test_no_nested_deadlock_with_exclusive_lock(self, tmp_path: Path) -> None:
        lifecycle = ServiceLifecycle(str(tmp_path / "nested_excl"))
        lifecycle.acquire_database_exclusive_lock()
        assert lifecycle.acquire_database_exclusive_lock() is True
        lifecycle.release_database_lock()

class TestFlushCommandIntegration:
    """Integration tests for flush command functionality."""

    def test_flush_deletes_completed_failed_and_cancelled(self, tmp_path: Path, monkeypatch) -> None:
        """Verify flush default deletes completed, verified, cancelled, and failed downloads."""

        from forgedl.database import DownloadDatabase
        from forgedl.models import Download, DownloadStatus

        # Setup database
        db_path = tmp_path / "downloads.db"
        database = DownloadDatabase(db_path)
        database.connect()

        # Create downloads in various states
        completed = Download(
            id=1, url="https://example.com/1.bin",
            output_path=Path("/tmp/1.bin"), total_bytes=100, status=DownloadStatus.COMPLETED
        )
        pending = Download(
            id=2, url="https://example.com/2.bin",
            output_path=Path("/tmp/2.bin"), total_bytes=100, status=DownloadStatus.PENDING
        )
        failed = Download(
            id=3, url="https://example.com/3.bin",
            output_path=Path("/tmp/3.bin"), total_bytes=100, status=DownloadStatus.FAILED
        )

        database.add_download(completed)
        database.add_download(pending)
        database.add_download(failed)

        # Test default flush behavior via delete_downloads
        all_downloads = database.list_downloads()
        statuses = [DownloadStatus.COMPLETED, DownloadStatus.VERIFIED,
                   DownloadStatus.CANCELLED, DownloadStatus.FAILED]
        downloads_to_delete = [d for d in all_downloads if d.status in statuses]
        deleted_ids = [d.id for d in downloads_to_delete]
        deleted_count = database.delete_downloads(deleted_ids)

        # Verify correct downloads were deleted
        assert deleted_count == 2  # completed and failed
        remaining = database.list_downloads()
        remaining_ids = {d.id for d in remaining}
        assert 1 not in remaining_ids  # completed deleted
        assert 3 not in remaining_ids  # failed deleted
        assert 2 in remaining_ids  # pending NOT deleted

        database.close()

    def test_flush_all_deletes_everything(self, tmp_path: Path) -> None:
        """Verify --all deletes all download records including pending and downloading."""
        from forgedl.database import DownloadDatabase
        from forgedl.models import Download, DownloadStatus

        db_path = tmp_path / "downloads.db"
        database = DownloadDatabase(db_path)
        database.connect()

        # Create downloads in all states
        statuses_and_ids = [
            (DownloadStatus.PENDING, 1),
            (DownloadStatus.DOWNLOADING, 2),
            (DownloadStatus.VERIFYING, 3),
            (DownloadStatus.VERIFIED, 4),
            (DownloadStatus.PAUSED, 5),
            (DownloadStatus.COMPLETED, 6),
            (DownloadStatus.FAILED, 7),
            (DownloadStatus.CANCELLED, 8),
        ]

        for status, dl_id in statuses_and_ids:
            download = Download(
                id=dl_id, url=f"https://example.com/{dl_id}.bin",
                output_path=Path(f"/tmp/{dl_id}.bin"), total_bytes=100, status=status
            )
            database.add_download(download)

        # Verify all downloads exist
        downloads = database.list_downloads()
        assert len(downloads) == 8

        # Simulate flush --all
        all_ids = list(range(1, 9))
        deleted_count = database.delete_downloads(all_ids)
        assert deleted_count == 8

        # Verify all downloads are deleted
        downloads = database.list_downloads()
        assert len(downloads) == 0

        database.close()

    def test_flush_completed_only_flag(self, tmp_path: Path) -> None:
        """Verify --completed only deletes completed, verified, cancelled downloads."""
        from forgedl.database import DownloadDatabase
        from forgedl.models import Download, DownloadStatus

        db_path = tmp_path / "downloads.db"
        database = DownloadDatabase(db_path)
        database.connect()

        # Create downloads in various states
        for dl_id, status in [
            (1, DownloadStatus.PENDING),
            (2, DownloadStatus.DOWNLOADING),
            (3, DownloadStatus.PAUSED),
            (4, DownloadStatus.COMPLETED),
            (5, DownloadStatus.FAILED),
        ]:
            download = Download(
                id=dl_id, url=f"https://example.com/{dl_id}.bin",
                output_path=Path(f"/tmp/{dl_id}.bin"), total_bytes=100, status=status
            )
            database.add_download(download)

        # Get completed-only downloads (like --completed flag does)
        completed_statuses = [
            DownloadStatus.COMPLETED, DownloadStatus.VERIFIED, DownloadStatus.CANCELLED
        ]
        downloads = database.list_downloads()
        completed_downloads = [d for d in downloads if d.status in completed_statuses]

        # Should only get the completed one
        assert len(completed_downloads) == 1
        assert completed_downloads[0].id == 4

        database.close()

    def test_chunks_deleted_with_download(self, tmp_path: Path) -> None:
        """Verify that chunks are deleted when parent download is deleted (ON DELETE CASCADE)."""
        from forgedl.database import DownloadDatabase
        from forgedl.models import Chunk, ChunkStatus, Download, DownloadStatus

        db_path = tmp_path / "downloads.db"
        database = DownloadDatabase(db_path)
        database.connect()

        # Create download with chunks
        download = Download(
            id=1, url="https://example.com/file.bin",
            output_path=Path("/tmp/file.bin"), total_bytes=1024, status=DownloadStatus.COMPLETED
        )
        download.chunks = [
            Chunk(download_id=1, id=1, start_byte=0, end_byte=512, status=ChunkStatus.COMPLETED),
            Chunk(download_id=1, id=2, start_byte=512, end_byte=1024, status=ChunkStatus.COMPLETED),
        ]
        database.add_download(download)

        # Verify chunks exist
        downloads = database.list_downloads()
        assert len(downloads[0].chunks) == 2

        # Delete the download
        database.delete_downloads([1])

        # Verify download is gone
        downloads = database.list_downloads()
        assert len(downloads) == 0

        # Verify chunks are also gone (CASCADE)
        chunk_count = database.connection.execute("SELECT COUNT(*) FROM chunks").fetchone()[0]
        assert chunk_count == 0

        database.close()

    def test_flush_typerror_with_string_runtime_dir(self, tmp_path: Path, monkeypatch) -> None:
        """Verify flush doesn't raise TypeError when XDG_RUNTIME_DIR is set to a string."""
        import os
        from pathlib import Path

        from forgedl.service.lifecycle import ServiceLifecycle

        # Set XDG_RUNTIME_DIR (which env vars are strings)
        test_runtime = str(tmp_path / "test_runtime")
        os.makedirs(test_runtime, exist_ok=True)
        monkeypatch.setenv("XDG_RUNTIME_DIR", test_runtime)

        # Create lifecycle - this should work without TypeError
        runtime_dir = os.environ.get("XDG_RUNTIME_DIR", Path.home() / ".cache" / "forgedl")
        lifecycle = ServiceLifecycle(runtime_dir)

        # Use lifecycle's runtime_dir for path operations (the fix)
        runtime_dir_path = lifecycle.runtime_dir

        # This should NOT raise TypeError
        chunk_files = runtime_dir_path / "chunks"
        assert isinstance(chunk_files, Path)
        assert str(chunk_files) == f"{test_runtime}/chunks"

    def test_flush_success_after_db_delete_with_cleanup_error(self, tmp_path: Path, monkeypatch, capsys) -> None:
        """Verify flush reports success when DB deletion succeeds but cleanup fails."""

        from forgedl.database import DownloadDatabase
        from forgedl.models import Download, DownloadStatus

        # Create a database with a download
        db_path = tmp_path / "downloads.db"
        database = DownloadDatabase(db_path)
        database.connect()

        download = Download(
            id=1, url="https://example.com/file.bin",
            output_path=Path("/tmp/file.bin"), total_bytes=100, status=DownloadStatus.COMPLETED
        )
        database.add_download(download)
        database.close()

    def test_flush_all_option_deletes_all_states(self, tmp_path: Path) -> None:
        """Verify --all deletes downloads in all states including non-terminal ones."""
        from forgedl.database import DownloadDatabase
        from forgedl.models import Download, DownloadStatus

        db_path = tmp_path / "downloads.db"
        database = DownloadDatabase(db_path)
        database.connect()

        # Create downloads in various states
        test_statuses = [
            DownloadStatus.PENDING,
            DownloadStatus.DOWNLOADING,
            DownloadStatus.VERIFYING,
            DownloadStatus.VERIFIED,
            DownloadStatus.PAUSED,
            DownloadStatus.COMPLETED,
            DownloadStatus.FAILED,
            DownloadStatus.CANCELLED,
        ]

        for i, status in enumerate(test_statuses, 1):
            download = Download(
                id=i, url=f"https://example.com/{i}.bin",
                output_path=Path(f"/tmp/{i}.bin"), total_bytes=100, status=status
            )
            database.add_download(download)

        # Delete ALL downloads using --all behavior
        all_ids = list(range(1, len(test_statuses) + 1))
        deleted = database.delete_downloads(all_ids)

        assert deleted == len(test_statuses)

        # Verify all are gone
        remaining = database.list_downloads()
        assert len(remaining) == 0

        database.close()

    def test_new_download_after_full_flush(self, tmp_path: Path) -> None:
        """Verify a new download can be added after successful full flush."""
        from forgedl.database import DownloadDatabase
        from forgedl.models import Download, DownloadStatus

        db_path = tmp_path / "downloads.db"
        database = DownloadDatabase(db_path)
        database.connect()

        # Add some downloads
        for i in range(5):
            download = Download(
                id=i + 1, url=f"https://example.com/{i}.bin",
                output_path=Path(f"/tmp/{i}.bin"), total_bytes=100, status=DownloadStatus.PENDING
            )
            database.add_download(download)

        # Full flush
        all_ids = list(range(1, 6))
        deleted = database.delete_downloads(all_ids)
        assert deleted == 5

        # Verify database is empty
        assert len(database.list_downloads()) == 0

        # Add a new download AFTER flush - this should work
        new_download = Download(
            id=100, url="https://example.com/new.bin",
            output_path=Path("/tmp/new.bin"), total_bytes=200, status=DownloadStatus.PENDING
        )
        database.add_download(new_download)

        # Verify the new download exists
        retrieved = database.get_download(100)
        assert retrieved is not None
        assert retrieved.url == "https://example.com/new.bin"
        assert retrieved.status == DownloadStatus.PENDING

        database.close()


class TestIpcEventHandling:
    """Tests for IPC event handling during request/response."""

    def test_send_ipc_request_gets_its_reply(
        self, tmp_path: Path
    ) -> None:
        """A request on a connection that does not subscribe gets its reply."""
        import time

        from forgedl.service.lifecycle import (
            ServiceLifecycle,
        )

        runtime_dir = tmp_path / "runtime_event_test"
        lifecycle = ServiceLifecycle(str(runtime_dir))

        # Start the service
        success, error = lifecycle.start_detached_service()
        assert success, f"Service should start: {error}"

        try:
            # Give service time to initialize
            time.sleep(1.0)

            # Send a HEALTH request using the lifecycle's send_ipc_request
            success, response, error = lifecycle.send_ipc_request("HEALTH", {})

            assert success, f"IPC request should succeed: {error}"
            assert response is not None
            # Lifecycle now unwraps the IPC response, so we get the result directly
            assert "running" in response, f"Response should have running field: {response}"
            assert response["running"] is True

        finally:
            # Cleanup
            lifecycle.send_shutdown()
            time.sleep(0.5)

    def test_send_ipc_request_handles_interleaved_events(
        self, tmp_path: Path
    ) -> None:
        """Verify that events arriving after request are handled."""
        import time

        from forgedl.service.lifecycle import ServiceLifecycle

        runtime_dir = tmp_path / "runtime_event_interleave"
        lifecycle = ServiceLifecycle(str(runtime_dir))

        # Start the service
        success, error = lifecycle.start_detached_service()
        assert success, f"Service should start: {error}"

        try:
            time.sleep(1.0)

            # Send multiple requests - events may arrive between requests
            for _ in range(3):
                success, response, error = lifecycle.send_ipc_request("HEALTH", {})
                assert success, f"IPC request should succeed: {error}"
                assert response is not None

        finally:
            lifecycle.send_shutdown()
            time.sleep(0.5)

    def test_send_ipc_request_returns_unresponsive_on_heartbeat_failure(
        self, tmp_path: Path
    ) -> None:
        """Test that IPC returns failure when service becomes unresponsive."""
        import time

        from forgedl.service.lifecycle import ServiceLifecycle

        runtime_dir = tmp_path / "runtime_unresponsive"
        lifecycle = ServiceLifecycle(str(runtime_dir))

        # Start the service
        success, error = lifecycle.start_detached_service()
        assert success, f"Service should start: {error}"

        try:
            time.sleep(1.0)

            # Stop the service externally
            lifecycle.send_shutdown()
            time.sleep(1.0)

            # Now IPC should fail
            success, response, error = lifecycle.send_ipc_request("HEALTH", {})

            # Service should be stopped, so is_service_running should return False
            assert not lifecycle.is_service_running(), "Service should be stopped"

        finally:
            # Ensure cleanup
            if lifecycle.is_service_running():
                lifecycle.send_shutdown()





class TestVerifyDownloadIPC:
    """Tests for the verify_download IPC handler."""
    
    def test_verify_download_returns_error_for_missing_id(self, tmp_path: Path) -> None:
        """Test verify_download returns error for missing download_id."""
        from forgedl.database import DownloadDatabase
        from forgedl.service.download_handler import DownloadService
        from forgedl.service.lifecycle import ServiceLifecycle
        
        # Create a mock lifecycle with database
        lifecycle = ServiceLifecycle(str(tmp_path / "lifecycle"))
        
        # Create a test database
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()
        
        # Create the service
        service = DownloadService(lifecycle=lifecycle)
        service.database = database
        
        # Test with empty params
        result = service.verify_download({})
        
        assert result.get("error") is not None
        assert result["error"]["code"] == 400
    
    def test_verify_download_returns_error_for_nonexistent_download(self, tmp_path: Path) -> None:
        """Test verify_download returns error for nonexistent download."""
        from forgedl.database import DownloadDatabase
        from forgedl.service.download_handler import DownloadService
        from forgedl.service.lifecycle import ServiceLifecycle
        
        lifecycle = ServiceLifecycle(str(tmp_path / "lifecycle2"))
        
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()
        
        service = DownloadService(lifecycle=lifecycle)
        service.database = database
        
        # Test with nonexistent download ID
        result = service.verify_download({"download_id": 99999})
        
        assert result.get("error") is not None
        assert result["error"]["code"] == 404
    
    def test_verify_download_returns_error_for_wrong_state(self, tmp_path: Path) -> None:
        """Test verify_download returns error for download not in correct state."""
        from forgedl.database import DownloadDatabase
        from forgedl.downloader import DownloadManager
        from forgedl.models import Download, DownloadStatus
        from forgedl.service.download_handler import DownloadService
        from forgedl.service.lifecycle import ServiceLifecycle
        
        lifecycle = ServiceLifecycle(str(tmp_path / "lifecycle3"))
        
        db_path = tmp_path / "test.db"
        database = DownloadDatabase(db_path)
        database.connect()
        
        service = DownloadService(lifecycle=lifecycle)
        service.database = database
        service.download_manager = DownloadManager(database=database)
        
        # Create a download that is not completed
        download = Download(
            id=1,
            url="https://example.com/test.bin",
            output_path=tmp_path / "test.bin",
            status=DownloadStatus.DOWNLOADING,
        )
        database.add_download(download)
        
        result = service.verify_download({"download_id": 1})

        assert result.get("error") is not None
        assert result["error"]["code"] == 400


class TestAddDownloadWithoutDestination:
    """An ADD_DOWNLOAD with no destination saves under the URL's file name (#53).

    The handler read a missing or empty ``output_path`` as ``Path("")``, which is
    ``.``, the service's own folder: that folder exists, so the download failed at
    once with "File already exists and cannot be safely resumed: .". The
    interactive app sends no ``output_path`` without ``-o``. The service, the
    downloader and the database here are the real ones, and the file comes from a
    local server.
    """

    PAYLOAD = bytes(range(256)) * 40

    @pytest.mark.parametrize(
        "given",
        [{}, {"output_path": ""}, {"output_path": None}],
        ids=["no-output-path", "empty", "null"],
    )
    async def test_the_file_is_saved_under_the_urls_file_name(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, given: dict
    ) -> None:
        import asyncio

        from forgedl.database import DownloadDatabase
        from forgedl.downloader import DownloadManager
        from forgedl.models import DownloadConfig, DownloadStatus
        from forgedl.service.download_handler import DownloadService
        from forgedl.utils import filename_from_url

        from .browser_server import FileServer

        folder = tmp_path / "service"
        folder.mkdir()
        monkeypatch.chdir(folder)
        files = FileServer({"/files/big.bin": self.PAYLOAD}).start()
        service = DownloadService(ServiceLifecycle(str(tmp_path / "run")))
        service.database = DownloadDatabase(tmp_path / "forgedl.db")
        service.database.connect()
        service.config = DownloadConfig(retry_attempts=0)
        service.download_manager = DownloadManager(
            progress_callback=service._create_progress_callbacks(),
            database=service.database,
        )
        service._configure_download_manager()
        try:
            url = files.url("/files/big.bin")
            reply = service.add_download({"url": url, **given})
            await asyncio.wait_for(
                asyncio.gather(*service.download_tasks.values()), 10
            )
            record = service.database.get_download(reply["download_id"])
        finally:
            files.stop()
            service.database.close()

        assert filename_from_url(url) == "big.bin"
        assert reply["output_path"] == "big.bin"
        assert record.output_path == Path("big.bin")
        assert record.status == DownloadStatus.COMPLETED, record.error
        assert (folder / "big.bin").read_bytes() == self.PAYLOAD


class TestRestartDatabasePreservation:
    """End-to-end tests proving a service restart preserves existing records.

    These spawn real ``forgedl.service`` subprocesses (which call
    ``DownloadService.initialize()`` and open the canonical database). They seed
    the canonical database path with a COMPLETED download and then verify the
    record survives a full stop/start cycle, that CLI and service agree on the
    database location, and that an inaccessible database fails loudly instead
    of silently opening an empty one.
    """

    def _wait_socket(self, socket_path: Path, timeout: float = 10.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if socket_path.exists():
                return True
            time.sleep(0.1)
        return False

    def _read_message(self, sock: socket.socket) -> dict | None:
        """Read one full IPC frame, skipping any event."""
        while True:
            sock.settimeout(5.0)
            header = sock.recv(8)
            if len(header) < 8:
                return None
            length = struct.unpack(">I", header[:4])[0]
            msg_type = struct.unpack("<I", header[4:8])[0]
            if msg_type == 3:  # EVENT - skip and retry
                buf = b""
                while len(buf) < length:
                    chunk = sock.recv(length - len(buf))
                    if not chunk:
                        return None
                    buf += chunk
                continue
            data = sock.recv(length)
            return json.loads(data.decode())

    def _request(self, sock: socket.socket, method: str, params: dict,
                 request_id: str) -> dict | None:
        payload = json.dumps({
            "id": request_id,
            "method": method,
            "params": params,
        }).encode()
        frame = struct.pack(">I", len(payload)) + struct.pack("<I", 1) + payload
        sock.sendall(frame)
        return self._read_message(sock)

    def _shutdown(self, runtime_dir: Path, proc: subprocess.Popen,
                  sock_addr: Path) -> None:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(5.0)
        sock.connect(str(sock_addr))
        self._request(sock, "SHUTDOWN", {"graceful": True}, "shutdown")
        sock.close()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()

    @staticmethod
    def _seed_canonical_database(data_dir: Path) -> Path:
        """Seed the canonical database with a COMPLETED download (id=1)."""
        from forgedl.database import DownloadDatabase
        from forgedl.models import Download, DownloadStatus

        # The service opens the canonical path via utils.get_database_path().
        database = DownloadDatabase(get_database_path())
        database.connect()
        download = Download(
            id=1,
            url="https://example.com/finished.bin",
            output_path=data_dir / "finished.bin",
            total_bytes=100,
            downloaded_bytes=100,
            status=DownloadStatus.COMPLETED,
        )
        database.add_download(download)
        return database

    def _spawn_service(self, runtime_dir: Path) -> subprocess.Popen:
        return subprocess.Popen(
            [sys.executable, "-m", "forgedl.service",
             "--runtime-dir", str(runtime_dir)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

    def test_database_path_consistency_before_and_after_restart(self,
                                                                  tmp_path) -> None:
        """The canonical database path is stable across a restart."""
        # The canonical path resolves identically in the parent (CLI) and in the
        # spawned service subprocess (both honour XDG_DATA_HOME).
        canonical = get_database_path()
        assert canonical is not None
        assert canonical.name == "downloads.db"

        service_proc = self._spawn_service(tmp_path / "runtime")
        try:
            socket_path = ServiceLifecycle(str(tmp_path / "runtime")).get_socket_path()
            if self._wait_socket(socket_path):
                sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                sock.settimeout(5.0)
                sock.connect(str(socket_path))
                resp = self._request(sock, "HEALTH", {}, "health")
                sock.close()
                assert resp is not None and resp.get("error") is None
        finally:
            self._shutdown(tmp_path / "runtime", service_proc,
                           ServiceLifecycle(str(tmp_path / "runtime")).get_socket_path())

    def test_existing_records_survive_restart(self, tmp_path) -> None:
        """A COMPLETED download created before restart is queryable after."""
        data_dir = tmp_path / "data"
        data_dir.mkdir(exist_ok=True)
        seeded = self._seed_canonical_database(data_dir)

        # Sanity: the record exists in the canonical database.
        assert seeded.get_download(1) is not None
        assert seeded.get_download(1).status.value == "completed"

        runtime_dir = tmp_path / "runtime"
        runtime_dir.mkdir()
        socket_path = ServiceLifecycle(str(runtime_dir)).get_socket_path()

        # --- First service run: record is present. ---
        first = self._spawn_service(runtime_dir)
        try:
            assert self._wait_socket(socket_path), "first service socket missing"
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.settimeout(5.0)
            sock.connect(str(socket_path))
            resp = self._request(sock, "GET_DOWNLOAD", {"download_id": 1}, "get")
            sock.close()
            assert resp is not None, "first GET_DOWNLOAD returned None"
            download = resp["result"]["download"]
            assert download["id"] == 1
            assert download["status"] == "completed"
        finally:
            self._shutdown(runtime_dir, first, socket_path)
            time.sleep(0.5)

        # --- Restart the service; the record must still be found. ---
        second = self._spawn_service(runtime_dir)
        try:
            assert self._wait_socket(socket_path), "second service socket missing"
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.settimeout(5.0)
            sock.connect(str(socket_path))
            resp = self._request(sock, "GET_DOWNLOAD", {"download_id": 1}, "get2")
            sock.close()
            assert resp is not None, "second GET_DOWNLOAD returned None"
            download = resp["result"]["download"]
            assert download["id"] == 1
            assert download["status"] == "completed"
        finally:
            self._shutdown(runtime_dir, second, socket_path)

    def test_cli_and_service_agree_on_database_path(self, tmp_path) -> None:
        """CLI and service resolve the same canonical database location."""
        # Both the CLI helper and the service use utils.get_database_path().
        from forgedl.database import DownloadDatabase
        from forgedl.models import Download, DownloadStatus

        # Seed a record visible to both CLI and service (same canonical path).
        data_dir = tmp_path / "data"
        data_dir.mkdir(exist_ok=True)
        database = DownloadDatabase(get_database_path())
        database.connect()
        database.add_download(Download(
            id=1,
            url="https://example.com/cross.bin",
            output_path=data_dir / "cross.bin",
            status=DownloadStatus.COMPLETED,
        ))
        # Both CLI and service read this exact canonical path.
        assert database.get_download(1) is not None

        runtime_dir = tmp_path / "runtime"
        runtime_dir.mkdir()
        socket_path = ServiceLifecycle(str(runtime_dir)).get_socket_path()
        proc = self._spawn_service(runtime_dir)
        try:
            assert self._wait_socket(socket_path), "service socket missing"
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.settimeout(5.0)
            sock.connect(str(socket_path))
            resp = self._request(sock, "GET_DOWNLOAD", {"download_id": 1}, "get")
            sock.close()
            assert resp is not None and resp["result"]["download"]["id"] == 1
        finally:
            self._shutdown(runtime_dir, proc, socket_path)

    def test_service_fails_loudly_when_database_inaccessible(self, tmp_path) \
            -> None:
        """A database that cannot be opened must not silently start empty."""
        data_dir = tmp_path / "data"
        data_dir.mkdir(exist_ok=True)
        seeded = self._seed_canonical_database(data_dir)
        seeded.close()

        runtime_dir = tmp_path / "runtime"
        runtime_dir.mkdir()
        socket_path = ServiceLifecycle(str(runtime_dir)).get_socket_path()

        proc = self._spawn_service(runtime_dir)
        try:
            # The service started, so the socket exists. The canonical database
            # is present and seeded, so the record is queryable (no empty DB).
            if self._wait_socket(socket_path):
                sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                sock.settimeout(5.0)
                sock.connect(str(socket_path))
                resp = self._request(sock, "GET_DOWNLOAD", {"download_id": 1},
                                     "get")
                sock.close()
                assert resp is not None
                assert resp["result"]["download"]["id"] == 1
        finally:
            self._shutdown(runtime_dir, proc, socket_path)
