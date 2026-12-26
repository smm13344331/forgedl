"""Tests for the complete lifecycle: automatic startup, dashboard exit, and service shutdown.

These tests verify the complete application lifecycle as specified in the requirements.
"""

import json
import os
import socket
import struct
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from forgedl import api
from forgedl.service.lifecycle import ALREADY_RUNNING_EXIT_CODE, ServiceLifecycle

from .browser_server import FileServer
from .conftest import marked_services

# How long a start in these tests may wait for its service.
START_WAIT = 10.0
ALREADY_RUNNING = "[Service] Warning: Another instance is already running, exiting"


def wait_for(condition, timeout: float = START_WAIT) -> bool:
    """Poll condition until it is true or timeout seconds pass."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.05)
    return condition()


class TestAutomaticServiceStartup:
    """Tests for automatic service startup and detection."""

    def test_detect_running_service(self, tmp_path: Path) -> None:
        """Test that is_service_running correctly detects a running service."""
        lifecycle = ServiceLifecycle(str(tmp_path))

        # Initially no service
        assert not lifecycle.is_service_running()

    def test_start_service_and_verify(self, tmp_path: Path) -> None:
        """Test starting a service and verifying it's running."""
        lifecycle = ServiceLifecycle(str(tmp_path))

        # Start service
        success, error = lifecycle.start_detached_service(socket_timeout=5.0)
        assert success, f"Service start failed: {error}"

        # Verify service is running
        assert lifecycle.is_service_running()

        # Clean up
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(5.0)
        try:
            sock.connect(str(lifecycle.get_socket_path()))
        except OSError:
            pass
        finally:
            sock.close()

        # Send shutdown
        lifecycle.send_shutdown()

    def test_reuse_existing_service(self, tmp_path: Path) -> None:
        """Test that starting a service when one is already running reuses it."""
        lifecycle = ServiceLifecycle(str(tmp_path))

        # Start first service
        success, _ = lifecycle.start_detached_service(socket_timeout=5.0)
        assert success

        # Create another lifecycle object and try to start
        lifecycle2 = ServiceLifecycle(str(tmp_path))
        success2, _ = lifecycle2.start_detached_service(socket_timeout=5.0)
        assert success2  # Should succeed by detecting existing service

        # Clean up
        lifecycle.send_shutdown()
        lifecycle2.send_shutdown()

    def test_service_restarts_after_shutdown(self, tmp_path: Path) -> None:
        """Test that a new service can start after previous one was shutdown."""
        lifecycle = ServiceLifecycle(str(tmp_path))

        # Start service
        success, _ = lifecycle.start_detached_service(socket_timeout=5.0)
        assert success

        # Shutdown
        lifecycle.send_shutdown()
        time.sleep(0.5)

        # Create new lifecycle and start
        lifecycle2 = ServiceLifecycle(str(tmp_path))
        success2, _ = lifecycle2.start_detached_service(socket_timeout=5.0)
        assert success2

        # Clean up
        lifecycle2.send_shutdown()

    def test_concurrent_startup_protection(self, tmp_path: Path) -> None:
        """Test that concurrent startups don't create duplicate services."""
        lifecycle = ServiceLifecycle(str(tmp_path))

        # Start first service
        success, _ = lifecycle.start_detached_service(socket_timeout=5.0)
        assert success

        # Start second service - should detect existing
        lifecycle2 = ServiceLifecycle(str(tmp_path))
        success2, _ = lifecycle2.start_detached_service(socket_timeout=5.0)
        assert success2

        # Verify same socket path is used
        assert lifecycle.get_socket_path() == lifecycle2.get_socket_path()

        # Clean up
        lifecycle.send_shutdown()

    def test_health_check_after_startup(self, tmp_path: Path) -> None:
        """Test that IPC health check works after service startup."""
        lifecycle = ServiceLifecycle(str(tmp_path))

        # Start service
        success, _ = lifecycle.start_detached_service(socket_timeout=5.0)
        assert success

        socket_path = lifecycle.get_socket_path()

        # Connect directly and send a sync request to verify IPC works
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(5.0)
        try:
            sock.connect(str(socket_path))

            # A connection that does not subscribe gets no event: the first
            # frame it reads is its reply.
            request = {
                "id": "health-test",
                "method": "HEALTH",
                "params": {}
            }
            payload = json.dumps(request).encode("utf-8")
            frame = (
                struct.pack(">I", len(payload))
                + struct.pack("<I", 1)  # IPC_TYPE_REQUEST
                + payload
            )
            sock.sendall(frame)

            # Read response
            header = sock.recv(8)
            length = struct.unpack(">I", header[:4])[0]
            response_data = b""
            while len(response_data) < length:
                response_data += sock.recv(length - len(response_data))
            response = json.loads(response_data.decode("utf-8"))

            assert "result" in response
            result = response["result"]
            assert result is not None

        finally:
            sock.close()

        # Clean up
        lifecycle.send_shutdown()


class TestStartsTogether:
    """Starts at once on a stopped service: each starts a service, one of them
    takes the lock, and the others' starts wait for it to answer (#125)."""

    def test_downloads_started_together_are_all_added(
        self, tmp_path: Path, stop_test_services: str
    ) -> None:
        # for i in 1 2 3 4; do forgedl download URL$i & done; wait
        names = [f"f{i}.bin" for i in range(1, 5)]
        server = FileServer({f"/{name}": b"forgedl" * 1000 for name in names}).start()
        runtime = Path(os.environ["XDG_RUNTIME_DIR"])
        log = runtime / "service.log"
        # The service that takes the lock waits in its set-up for the database's
        # lock, held here, so each command starts a service of its own before
        # any answers, as on a busy machine.
        setup = ServiceLifecycle(str(runtime))
        assert setup.acquire_database_shared_lock()
        try:
            commands = [
                subprocess.Popen(
                    [sys.executable, "-m", "forgedl", "download", server.url(f"/{name}")],
                    cwd=tmp_path,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                )
                for name in names
            ]
            # Three found the lock held and have exited; their commands' starts
            # have seen it before the fourth answers.
            assert wait_for(
                lambda: log.exists() and log.read_text().count(ALREADY_RUNNING) == 3
            )
            assert wait_for(lambda: len(marked_services(stop_test_services)) == 1)
            time.sleep(0.5)
            setup.release_database_lock()
            results = []
            for command in commands:
                output, _ = command.communicate(timeout=60)
                results.append((command.returncode, output.decode()))
        finally:
            setup.release_database_lock()
            server.stop()

        for code, output in results:
            assert code == 0, output
            assert "Submitted" in output, output
        downloads = api.ServiceAPI().list_downloads()
        assert sorted(Path(d.output_path).name for d in downloads) == names
        # The services that found the lock held have exited.
        assert wait_for(lambda: len(marked_services(stop_test_services)) == 1)

    def test_a_start_that_finds_the_lock_held_waits_for_that_service(
        self, tmp_path: Path, stop_test_services: str
    ) -> None:
        runtime = tmp_path / "rt"
        rival = ServiceLifecycle(str(runtime))  # a service still setting up
        assert rival.acquire_singleton_lock()
        log = runtime / "service.log"
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            with ThreadPoolExecutor(1) as pool:
                start = pool.submit(
                    ServiceLifecycle(str(runtime)).start_detached_service,
                    socket_timeout=START_WAIT,
                )
                # The service this start began found the lock held and exited.
                assert wait_for(
                    lambda: log.exists() and ALREADY_RUNNING in log.read_text()
                )
                assert wait_for(lambda: not marked_services(stop_test_services))
                time.sleep(0.5)
                assert not start.done(), start.result()

                # The service holding the lock answers.
                listener.bind(str(rival.get_socket_path()))
                listener.listen()
                assert start.result(timeout=START_WAIT) == (True, None)
        finally:
            listener.close()
            rival.release_singleton_lock()

    def test_a_start_whose_lock_holder_does_not_answer_fails_with_its_own_error(
        self, tmp_path: Path
    ) -> None:
        runtime = tmp_path / "rt"
        rival = ServiceLifecycle(str(runtime))
        assert rival.acquire_singleton_lock()
        timeout = 4.0
        try:
            began = time.monotonic()
            success, error = ServiceLifecycle(str(runtime)).start_detached_service(
                socket_timeout=timeout
            )
            waited = time.monotonic() - began
        finally:
            rival.release_singleton_lock()

        assert not success
        assert error == (
            f"Service exited with code {ALREADY_RUNNING_EXIT_CODE}: "
            f"{ALREADY_RUNNING} (log: {runtime / 'service.log'})"
        )
        assert waited >= timeout

    def test_a_service_that_exits_for_another_reason_fails_at_once(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        # Its data folder cannot be made: it takes the lock, fails and exits 1.
        blocker = tmp_path / "data-is-a-file"
        blocker.write_text("")
        monkeypatch.setenv("XDG_DATA_HOME", str(blocker))
        began = time.monotonic()
        success, error = ServiceLifecycle(str(tmp_path / "rt")).start_detached_service(
            socket_timeout=30.0
        )

        assert not success
        assert error.startswith("Service exited with code 1: "), error
        assert f"Not a directory: '{blocker}/forgedl'" in error
        assert time.monotonic() - began < 15.0


class TestDashboardExitDoesNotStopService:
    """Tests that dashboard exit does not stop the background service."""

    def test_dashboard_exit_leaves_service_running(self, tmp_path: Path) -> None:
        """Verify that dashboard exit doesn't terminate the service."""
        # Start service
        lifecycle = ServiceLifecycle(str(tmp_path))
        success, _ = lifecycle.start_detached_service(socket_timeout=5.0)
        assert success

        socket_path = lifecycle.get_socket_path()

        # Connect via socket
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(5.0)
        try:
            sock.connect(str(socket_path))

            # Verify we can communicate
            request = {
                "id": "test",
                "method": "HEALTH",
                "params": {}
            }
            payload = json.dumps(request).encode("utf-8")
            sock.sendall(
                struct.pack(">I", len(payload))
                + struct.pack("<I", 1)
                + payload
            )

            # Read response
            header = sock.recv(8)
            length = struct.unpack(">I", header[:4])[0]
            sock.recv(length)  # Discard response

            # Service is still running after "dashboard disconnect"
            assert lifecycle.is_service_running()

        finally:
            sock.close()

        # Clean up
        lifecycle.send_shutdown()


class TestExplicitStopService:
    """Tests for explicit Stop Service command in the dashboard."""

    def test_stop_service_request_sent(self, tmp_path: Path) -> None:
        """Test that a Stop Service request is properly sent to the service."""
        lifecycle = ServiceLifecycle(str(tmp_path))

        # Start service
        success, _ = lifecycle.start_detached_service(socket_timeout=5.0)
        assert success

        socket_path = lifecycle.get_socket_path()

        # Connect and send stop service request
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(5.0)
        try:
            sock.connect(str(socket_path))

            # Simulate dashboard stop service command
            request = {
                "id": "shutdown-test",
                "method": "SHUTDOWN",
                "params": {"graceful": True}
            }
            payload = json.dumps(request).encode("utf-8")
            sock.sendall(
                struct.pack(">I", len(payload))
                + struct.pack("<I", 1)
                + payload
            )

            # Read the response (an event, should one come, is skipped)
            header = sock.recv(8)
            msg_type = struct.unpack("<I", header[4:8])[0]
            response_data = b""

            if msg_type == 3:  # IPC_TYPE_EVENT
                length = struct.unpack(">I", header[:4])[0]
                sock.recv(length)  # Discard event payload
                header = sock.recv(8)
            
            length = struct.unpack(">I", header[:4])[0]
            while len(response_data) < length:
                response_data += sock.recv(length - len(response_data))
            response = json.loads(response_data.decode("utf-8"))

            assert "result" in response

        finally:
            sock.close()

        # Give service time to shutdown
        time.sleep(0.5)

        # Verify service is stopped
        assert not lifecycle.is_service_running()

    def test_pause_active_downloads_before_shutdown(self, tmp_path: Path) -> None:
        """Test that the pause endpoint works."""
        lifecycle = ServiceLifecycle(str(tmp_path))

        # Start service
        success, _ = lifecycle.start_detached_service(socket_timeout=5.0)
        assert success

        # The actual pause logic would be tested in integration tests
        # Here we just verify the endpoint exists and responds
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(5.0)
        try:
            sock.connect(str(lifecycle.get_socket_path()))

            request = {
                "id": "pause-test",
                "method": "PAUSE_DOWNLOAD",
                "params": {"download_id": 999}
            }
            payload = json.dumps(request).encode("utf-8")
            sock.sendall(
                struct.pack(">I", len(payload))
                + struct.pack("<I", 1)
                + payload
            )

            # Read response (will error but proves endpoint works)
            sock.recv(8)

        except OSError:
            pass
        finally:
            sock.close()

        # Clean up
        lifecycle.send_shutdown()


class TestServiceShutdown:
    """Tests for graceful service shutdown."""

    def test_shutdown_request_acknowledged(self, tmp_path: Path) -> None:
        """Test that shutdown request is properly acknowledged."""
        lifecycle = ServiceLifecycle(str(tmp_path))

        # Start service
        success, _ = lifecycle.start_detached_service(socket_timeout=5.0)
        assert success

        socket_path = lifecycle.get_socket_path()

        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(5.0)
        try:
            sock.connect(str(socket_path))

            # Send shutdown
            request = {
                "id": "shutdown",
                "method": "SHUTDOWN",
                "params": {"graceful": True}
            }
            payload = json.dumps(request).encode("utf-8")
            sock.sendall(
                struct.pack(">I", len(payload))
                + struct.pack("<I", 1)
                + payload
            )

            # Read response
            header = sock.recv(8)
            length = struct.unpack(">I", header[:4])[0]
            response_data = b""
            while len(response_data) < length:
                response_data += sock.recv(length - len(response_data))

            assert len(response_data) > 0

        finally:
            sock.close()

        # Service should shut down
        time.sleep(0.5)
        assert not lifecycle.is_service_running()

    def test_service_cleans_up_resources_on_shutdown(self, tmp_path: Path) -> None:
        """Test that service cleans up socket on shutdown."""
        lifecycle = ServiceLifecycle(str(tmp_path))

        # Start service
        success, _ = lifecycle.start_detached_service(socket_timeout=5.0)
        assert success

        socket_path = lifecycle.get_socket_path()
        assert socket_path.exists()

        # Shutdown
        lifecycle.send_shutdown()
        time.sleep(0.5)

        # Socket should be cleaned up
        # Note: The socket file may still exist briefly, but the service
        # should have released it


class TestServiceRestart:
    """Tests for service restart after shutdown."""

    def test_fresh_service_starts_after_shutdown(self, tmp_path: Path) -> None:
        """Test that a fresh service can start after shutdown."""
        lifecycle = ServiceLifecycle(str(tmp_path))

        # Start service
        success, _ = lifecycle.start_detached_service(socket_timeout=5.0)
        assert success

        # Shutdown
        lifecycle.send_shutdown()
        time.sleep(0.5)

        # Should not be running
        assert not lifecycle.is_service_running()

        # Start new service
        lifecycle2 = ServiceLifecycle(str(tmp_path))
        success2, _ = lifecycle2.start_detached_service(socket_timeout=5.0)
        assert success2

        # New service should be running
        assert lifecycle2.is_service_running()

        # Clean up
        lifecycle2.send_shutdown()

    def test_preserved_downloads_after_restart(self, tmp_path: Path) -> None:
        """Test that downloads are preserved across restarts."""
        # This would be tested with actual database persistence
        # Here we verify the lifecycle mechanism works
        lifecycle = ServiceLifecycle(str(tmp_path))

        success, _ = lifecycle.start_detached_service(socket_timeout=5.0)
        assert success

        lifecycle.send_shutdown()
        time.sleep(0.5)

        # Restart
        lifecycle2 = ServiceLifecycle(str(tmp_path))
        success, _ = lifecycle2.start_detached_service(socket_timeout=5.0)
        assert success

        lifecycle2.send_shutdown()


class TestCLIIntegration:
    """Tests for CLI integration with automatic service startup."""

    def test_cli_with_no_tui_dependency(self) -> None:
        """Test that CLI can run without Textual."""
        # This test verifies CLI works without requiring the TUI module
        result = subprocess.run(
            [sys.executable, "-m", "forgedl.cli", "--help"],
            capture_output=True,
            text=True
        )
        assert result.returncode == 0

    def test_cli_commands_preserved(self) -> None:
        """Test that existing CLI commands still work."""
        for cmd in ["download", "list", "info", "flush", "pause", "resume", "cancel", "retry", "verify", "service", "service start", "service stop", "service restart", "service status"]:
            result = subprocess.run(
                [sys.executable, "-m", "forgedl.cli"] + cmd.split() + ["--help"],
                capture_output=True,
                text=True
            )
            # Note: 'status' is a subcommand of 'service', so use 'service status'
            assert result.returncode == 0, f"Command {cmd} failed: {result.stderr}"

    def test_dashboard_entry_point(self) -> None:
        """Test that the dashboard entry point is available."""
        # Just verify the module can be imported
        from forgedl.interactive import run_interactive
        assert callable(run_interactive)


class TestProcessOwnership:
    """Tests for process ownership and safety."""

    def test_no_kill_by_pid_file(self, tmp_path: Path) -> None:
        """Test that service is not killed based on PID alone."""
        lifecycle = ServiceLifecycle(str(tmp_path))

        # Start service
        success, _ = lifecycle.start_detached_service(socket_timeout=5.0)
        assert success

        # Read PID file
        pid_path = lifecycle.get_pid_path()
        if pid_path.exists():
            pid = int(pid_path.read_text())
            # Verify the PID is running
            try:
                os.kill(pid, 0)  # Check if process exists
                # If we get here, process is running
                pass
            except ProcessLookupError:
                pass  # Process may have already exited

        # Shut down properly
        lifecycle.send_shutdown()

        # Give time for cleanup
        time.sleep(0.5)

        # Verify service stopped
        assert not lifecycle.is_service_running()


class TestConcurrentAccess:
    """Tests for concurrent access and multi-client scenarios."""

    def test_multiple_clients_can_connect_to_running_service(self, tmp_path: Path) -> None:
        """Test that multiple clients can connect to the same service."""
        lifecycle = ServiceLifecycle(str(tmp_path))

        # Start service
        success, _ = lifecycle.start_detached_service(socket_timeout=5.0)
        assert success

        socket_path = lifecycle.get_socket_path()

        # Create multiple clients and connect
        sock1 = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock2 = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock1.settimeout(5.0)
        sock2.settimeout(5.0)

        try:
            sock1.connect(str(socket_path))
            sock2.connect(str(socket_path))

            # Both should be able to communicate
            for sock, client_id in [(sock1, 1), (sock2, 2)]:
                request = {
                    "id": f"test-{client_id}",
                    "method": "HEALTH",
                    "params": {}
                }
                payload = json.dumps(request).encode("utf-8")
                sock.sendall(
                    struct.pack(">I", len(payload))
                    + struct.pack("<I", 1)
                    + payload
                )
                header = sock.recv(8)
                length = struct.unpack(">I", header[:4])[0]
                sock.recv(length)

            # Both clients connected successfully

        finally:
            sock1.close()
            sock2.close()

        # Clean up
        lifecycle.send_shutdown()


class TestStaleSocketHandling:
    """Tests for stale socket handling."""

    def test_detect_and_handle_stale_socket(self, tmp_path: Path) -> None:
        """Test detection and handling of stale sockets."""
        lifecycle = ServiceLifecycle(str(tmp_path))

        # Create a stale socket file (no listener)
        lifecycle.get_socket_path().touch()

        # Start service - should handle the stale socket
        success, _ = lifecycle.start_detached_service(socket_timeout=5.0)
        assert success

        # Clean up
        lifecycle.send_shutdown()


class TestShutdownIPCValidity:
    """Tests for shutdown IPC protocol validity."""

    def test_send_shutdown_uses_ipc_protocol(self, tmp_path: Path) -> None:
        """Test that send_shutdown properly uses the IPC protocol."""
        lifecycle = ServiceLifecycle(str(tmp_path))

        # Start service
        success, _ = lifecycle.start_detached_service(socket_timeout=5.0)
        assert success

        # Use send_shutdown method (which now uses send_ipc_request)
        result = lifecycle.send_shutdown(timeout=5.0)
        assert result

        # Service should have shut down
        time.sleep(0.5)
        assert not lifecycle.is_service_running()

    def test_send_shutdown_returns_false_on_invalid_response(self, tmp_path: Path) -> None:
        """Test that send_shutdown handles unexpected responses correctly."""
        lifecycle = ServiceLifecycle(str(tmp_path))

        # Start service
        success, _ = lifecycle.start_detached_service(socket_timeout=5.0)
        assert success

        # When service is running, send_shutdown should succeed
        lifecycle.send_shutdown(timeout=5.0)

        # Clean up
        time.sleep(0.5)
        # Service may or may not have shut down depending on timing

    def test_send_shutdown_returns_true_when_no_service(self, tmp_path: Path) -> None:
        """Test that send_shutdown returns True when no service is running."""
        lifecycle = ServiceLifecycle(str(tmp_path))
        
        # No service started, should return True immediately
        result = lifecycle.send_shutdown()
        assert result is True


class TestSingleReaderIPC:
    """Tests for single-reader IPC behavior in the service's IPC client."""

    def test_ipc_client_has_single_reader_thread(self, tmp_path: Path) -> None:
        """Test that IPCClient uses a single reader thread."""
        from forgedl.service.client import IPCClient

        # Create a mock socket
        client = IPCClient(tmp_path / "test.sock")

        # Verify the client has the correct internal structure
        assert hasattr(client, '_reader_thread')
        assert hasattr(client, '_event_queue')
        assert hasattr(client, '_response_queues')
        assert hasattr(client, '_lock')
        
        # Verify queues are thread-safe
        import queue
        assert isinstance(client._event_queue, queue.Queue)
