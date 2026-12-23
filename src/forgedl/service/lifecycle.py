"""Service lifecycle management: singleton lock and process control.

This module handles:
- Singleton service lock (prevents multiple service instances)
- Phase B database coordination locks (shared for reads, exclusive for writes)
- Service startup and readiness detection
- Graceful shutdown
"""

import json
import os
import signal
import socket
import struct
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Optional, Tuple

# fcntl is Unix-specific
try:
    import fcntl
    FLOCK_AVAILABLE = True
except ImportError:
    FLOCK_AVAILABLE = False

# IPC types
IPC_TYPE_REQUEST = 1
IPC_TYPE_RESPONSE = 2
IPC_TYPE_EVENT = 3
FRAME_HEADER_SIZE = 8  # 4 bytes length + 4 bytes type


# Database lock types used to track which lock the object currently holds.
_SHARED = "shared"
_EXCLUSIVE = "exclusive"


class ServiceLifecycle:
    """Manages service singleton lock and lifecycle."""

    SERVICE_LOCK_NAME = "forgedl-service.lock"
    SOCKET_NAME = "forgedl.sock"
    TELEMETRY_SOCKET_NAME = "forgedl-telemetry.sock"
    PID_FILE_NAME = "forgedl.pid"

    # Database lock file name (shared for CLI reads, exclusive for flush/recovery)
    DB_LOCK_NAME = "forgedl-db.lock"

    def __init__(self, runtime_dir: Optional[str] = None) -> None:
        """Initialize lifecycle manager.

        Args:
            runtime_dir: XDG_RUNTIME_DIR path. If None, uses default.
        """
        if runtime_dir is None:
            self.runtime_dir = Path(os.environ.get(
                "XDG_RUNTIME_DIR",
                Path.home() / ".cache" / "forgedl"
            ))
        else:
            self.runtime_dir = Path(runtime_dir)

        self.lock_path = self.runtime_dir / self.SERVICE_LOCK_NAME
        self.socket_path = self.runtime_dir / self.SOCKET_NAME
        self.pid_path = self.runtime_dir / self.PID_FILE_NAME
        self.db_lock_path = self.runtime_dir / self.DB_LOCK_NAME

        self._lock_fd: Optional[int] = None
        self._db_lock_fd: Optional[int] = None
        self._db_lock_type: Optional[str] = None
        self._running = False

    def get_socket_path(self) -> Path:
        """Return the socket path."""
        return self.socket_path

    def get_telemetry_socket_path(self) -> Path:
        """Return the telemetry socket path."""
        return self.runtime_dir / self.TELEMETRY_SOCKET_NAME

    def get_pid_path(self) -> Path:
        """Return the PID file path."""
        return self.pid_path

    def get_lock_path(self) -> Path:
        """Return the lock file path."""
        return self.lock_path

    def has_singleton_lock(self) -> bool:
        """Check if this process holds the singleton lock."""
        return self._lock_fd is not None

    def get_lock_fd(self) -> Optional[int]:
        """Return the lock file descriptor."""
        return self._lock_fd

    def get_db_lock_path(self) -> Path:
        """Return the database lock file path."""
        return self.db_lock_path

    def is_service_running(self) -> bool:
        """Check if a service is already running by testing socket connection.

        This tests if a socket exists and accepts connections.
        Does NOT send IPC requests to avoid depending on running service.

        Returns:
            True if socket exists and accepts connections, False otherwise.
        """
        if not self.socket_path.exists():
            return False

        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(0.5)
        try:
            sock.connect(str(self.socket_path))
            sock.close()
            return True
        except (ConnectionRefusedError, OSError, FileNotFoundError):
            sock.close()
            return False

    def acquire_singleton_lock(self) -> bool:
        """Try to acquire the singleton lock non-blocking.

        The service acquires this lock on startup and holds it for its lifetime.
        This prevents multiple service instances.

        Returns:
            True if lock was acquired, False if another process has it.
        """
        if not FLOCK_AVAILABLE:
            return True  # No locking on non-Unix systems

        self.runtime_dir.mkdir(parents=True, exist_ok=True)

        try:
            self._lock_fd = os.open(
                str(self.lock_path),
                os.O_RDWR | os.O_CREAT,
                0o600
            )

            fcntl.flock(self._lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True

        except (BlockingIOError, OSError):
            if self._lock_fd is not None:
                try:
                    os.close(self._lock_fd)
                except OSError:
                    pass
            self._lock_fd = None
            return False

    def release_singleton_lock(self) -> None:
        """Release the singleton lock (called during shutdown).

        This should only be called once.
        """
        if self._lock_fd is not None:
            try:
                fcntl.flock(self._lock_fd, fcntl.LOCK_UN)
                os.close(self._lock_fd)
            except (OSError, FileNotFoundError):
                pass
            self._lock_fd = None

    def acquire_database_shared_lock(self, timeout: float = 30.0) -> bool:
        """Acquire a shared database lock for read operations.

        This allows concurrent reads but blocks during exclusive operations.
        CLI operations (list, info) should use this for database reads.

        Safe to call while a lock is already held by this object: acquiring
        the same lock type again is idempotent and returns True immediately
        without re-f locking the same descriptor, which prevents accidental
        nested-lock deadlocks.

        Args:
            timeout: Seconds to wait for an exclusive holder to release.

        Returns:
            True if lock was acquired, False if timeout.
        """
        if not FLOCK_AVAILABLE:
            return True

        self.runtime_dir.mkdir(parents=True, exist_ok=True)

        try:
            if self._db_lock_fd is None:
                self._db_lock_fd = os.open(
                    str(self.db_lock_path),
                    os.O_RDWR | os.O_CREAT,
                    0o600
                )

            # Idempotent when already holding the same (shared) lock.
            if self._db_lock_type == _SHARED:
                return True

            try:
                fcntl.flock(self._db_lock_fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
                self._db_lock_type = _SHARED
                return True
            except BlockingIOError:
                # Someone has an exclusive lock; wait for it to release using a
                # bounded retry loop instead of a blocking ``flock``.
                #
                # ``select()`` is unreliable here: a ``flock()``-guarded fd does
                # not generate pollable wakeup events on Linux, so ``select`` can
                # return "ready" immediately while another process holds the
                # lock, and a subsequent blocking ``flock`` would then hang.
                # Polling with ``LOCK_NB`` avoids that: each retry either acquires
                # the lock or is told to back off.
                deadline = time.monotonic() + timeout
                while True:
                    try:
                        fcntl.flock(self._db_lock_fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
                        self._db_lock_type = _SHARED
                        return True
                    except BlockingIOError:
                        if time.monotonic() >= deadline:
                            return False
                        time.sleep(0.02)
        except OSError:
            return False

    def acquire_database_exclusive_lock(self, timeout: float = 30.0) -> bool:
        """Acquire an exclusive database lock.

        This blocks shared lock holders and is used for:
        - Flush operations (deletes)
        - Startup recovery (modifies interrupted downloads)

        Idempotent when the object already holds an exclusive lock, so a
        caller that already owns the lock cannot deadlock by re-acquiring it.

        Args:
            timeout: Seconds to wait for shared holders to release.

        Returns:
            True if lock was acquired, False if timeout.
        """
        if not FLOCK_AVAILABLE:
            return True

        self.runtime_dir.mkdir(parents=True, exist_ok=True)

        try:
            if self._db_lock_fd is None:
                self._db_lock_fd = os.open(
                    str(self.db_lock_path),
                    os.O_RDWR | os.O_CREAT,
                    0o600
                )

            # Idempotent when already holding the exclusive lock.
            if self._db_lock_type == _EXCLUSIVE:
                return True

            try:
                fcntl.flock(self._db_lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                self._db_lock_type = _EXCLUSIVE
                return True
            except BlockingIOError:
                # Shared holders block acquisition; wait with a bounded timeout
                # using a non-blocking retry loop. A blocking ``flock`` would hang
                # here because ``select`` cannot detect when a ``flock``-guarded
                # fd becomes available.
                deadline = time.monotonic() + timeout
                while True:
                    try:
                        fcntl.flock(self._db_lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        self._db_lock_type = _EXCLUSIVE
                        return True
                    except BlockingIOError:
                        if time.monotonic() >= deadline:
                            return False
                        time.sleep(0.02)
        except OSError:
            return False

    def release_database_lock(self) -> None:
        """Release the database lock.

        Should be called after database operations complete. Clears both the
        file descriptor and the tracked lock type so the descriptor can be
        re-opened and re-acquired cleanly on a later operation.
        """
        if self._db_lock_fd is not None:
            try:
                fcntl.flock(self._db_lock_fd, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(self._db_lock_fd)
            except OSError:
                pass
            self._db_lock_fd = None
            self._db_lock_type = None

    def has_database_lock(self) -> bool:
        """Check if this process holds a database lock."""
        return self._db_lock_fd is not None

    def get_database_lock_type(self) -> Optional[str]:
        """Return which database lock this object holds, if any."""
        return self._db_lock_type

    @contextmanager
    def database_shared_lock(self, timeout: float = 30.0):
        """Context manager: acquire a shared DB lock for a read operation."""
        acquired = self.acquire_database_shared_lock(timeout=timeout)
        try:
            yield acquired
        finally:
            self.release_database_lock()

    @contextmanager
    def database_exclusive_lock(self, timeout: float = 30.0):
        """Context manager: acquire an exclusive DB lock for a write op."""
        acquired = self.acquire_database_exclusive_lock(timeout=timeout)
        try:
            yield acquired
        finally:
            self.release_database_lock()

    def wait_for_database_lock(self, timeout: float = 30.0) -> bool:
        """Wait for shared lock holders to release, then acquire exclusive.

        Used by flush so a CLI read in progress cannot block flush forever:
        we block on the exclusive acquisition with a bounded timeout instead
        of polling. Returns True if the exclusive lock was acquired,
        False on timeout.
        """
        if not FLOCK_AVAILABLE:
            return True

        self.runtime_dir.mkdir(parents=True, exist_ok=True)

        try:
            if self._db_lock_fd is None:
                self._db_lock_fd = os.open(
                    str(self.db_lock_path),
                    os.O_RDWR | os.O_CREAT,
                    0o600
                )
            # Block (with an overall timeout) waiting for shared holders to go
            # away. ``select`` cannot detect when a ``flock``-guarded fd becomes
            # available, so poll with ``LOCK_NB`` on a retry loop instead; a
            # blocking ``flock`` would hang while shared holders are active.
            deadline = time.monotonic() + timeout
            while True:
                try:
                    fcntl.flock(self._db_lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    self._db_lock_type = _EXCLUSIVE
                    return True
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        return False
                    time.sleep(0.02)
        except OSError:
            return False

    def check_and_clean_stale_socket(self) -> bool:
        """Check for and clean up a stale socket.

        This MUST be called by the service AFTER acquiring the singleton lock.
        Only the lock owner may remove the socket file.

        Returns:
            True if a stale socket was removed, False otherwise.
        """
        # Only the lock owner can clean the socket
        if not self._lock_fd:
            raise RuntimeError(
                "check_and_clean_stale_socket must only be called by the lock owner"
            )

        if not self.socket_path.exists():
            return False

        # Check if there's an active listener
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(0.5)
        try:
            sock.connect(str(self.socket_path))
            sock.close()
            return False  # Active service, don't touch
        except (ConnectionRefusedError, OSError, FileNotFoundError):
            sock.close()

        # Socket exists but no listener - remove it
        try:
            os.unlink(str(self.socket_path))
            return True
        except OSError:
            return False

    def cleanup_runtime_files(self) -> None:
        """Remove socket and PID files.

        Note: The singleton lock file is NOT removed - it persists after
        service termination so that future services can detect it exists
        and clean it up.
        """
        # Remove socket
        try:
            if self.socket_path.exists():
                os.unlink(str(self.socket_path))
        except OSError:
            pass

        # Remove PID file
        try:
            if self.pid_path.exists():
                os.unlink(str(self.pid_path))
        except OSError:
            pass

    def _read_exact(self, sock: socket.socket, size: int, timeout: float = 5.0) -> Optional[bytes]:
        """Read exactly 'size' bytes from socket."""
        data = b""
        sock.settimeout(timeout)
        while len(data) < size:
            try:
                chunk = sock.recv(size - len(data))
                if not chunk:
                    return None
                data += chunk
            except socket.timeout:
                return None
        return data

    def send_shutdown(self, timeout: float = 5.0) -> bool:
        """Send shutdown request to the service.

        Args:
            timeout: Seconds to wait for shutdown.

        Returns:
            True if shutdown acknowledged, False otherwise.
        """
        if not self.is_service_running():
            return True  # Nothing to shut down

        # Use the canonical send_ipc_request method for proper framing
        # and response validation
        success, response, error = self.send_ipc_request(
            "SHUTDOWN",
            {"graceful": True},
            timeout=timeout
        )

        # A successful shutdown means the service accepted the request
        # The response should contain a status indicating shutdown was initiated
        if success and response is not None:
            # Check for explicit error in response
            if isinstance(response, dict):
                if response.get("error"):
                    return False
                # Shutdown initiated means the service accepted the request
                if response.get("status") in ("shutdown_initiated", "shutdown_complete"):
                    return True
            # If we got a response at all, the service processed our request
            return True

        return False

    def stop_service(self, timeout: float = 5.0) -> bool:
        """Stop the service gracefully by sending SHUTDOWN request.

        NOTE: This client-side method only sends the shutdown request.
        The service performs its own cleanup (socket, pid) and releases
        its own lock on shutdown. The client should NOT release the lock
        or clean up runtime files.

        Args:
            timeout: Seconds to wait for shutdown.

        Returns:
            True if shutdown request was acknowledged, False otherwise.
        """
        return self.send_shutdown(timeout)

    def start_detached_service(
        self,
        socket_timeout: float = 5.0
    ) -> Tuple[bool, Optional[str]]:
        """Start the service as a detached subprocess.

        The launcher only starts the service - it does NOT remove any
        runtime files. Only the service process (with lock ownership)
        can clean up stale sockets.

        Args:
            socket_timeout: Max seconds to wait for socket readiness.

        Returns:
            Tuple of (success, error_message).
        """
        # Don't start if already running
        if self.is_service_running():
            return True, None

        # Check for stale socket - but DO NOT remove it
        # The service will clean up any stale socket after acquiring lock
        if self.socket_path.exists():
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.settimeout(0.5)
            try:
                sock.connect(str(self.socket_path))
                sock.close()
                return True, None  # Active service exists
            except (ConnectionRefusedError, OSError):
                sock.close()
                # Socket exists but no listener - stale socket
                # Will be cleaned up by the service after it acquires lock

        # Start detached process
        log_path = self.runtime_dir / "service.log"
        self.runtime_dir.mkdir(parents=True, exist_ok=True)

        try:
            proc = subprocess.Popen(
                [
                    sys.executable,
                    "-m", "forgedl.service",
                    "--runtime-dir", str(self.runtime_dir),
                ],
                stdin=subprocess.DEVNULL,
                stdout=open(str(log_path), "a"),
                stderr=subprocess.STDOUT,
                start_new_session=True,
                close_fds=True,
            )
        except Exception as e:
            return False, f"Failed to start service: {e}"

        # Wait for socket readiness
        start = time.monotonic()
        while time.monotonic() - start < socket_timeout:
            if self.is_service_running():
                return True, None

            # Check if process died
            if proc.poll() is not None:
                return False, f"Service exited with code {proc.returncode}"

            time.sleep(0.05)

        # Timeout - kill the process
        try:
            proc.kill()
            proc.wait(timeout=2)
        except (ProcessLookupError, subprocess.TimeoutExpired):
            pass

        return False, "Service failed to start within timeout"

    def send_ipc_request(
        self,
        method: str,
        params: dict,
        timeout: float = 30.0
    ) -> Tuple[bool, Optional[dict], Optional[str]]:
        """Send an IPC request and wait for response.

        Args:
            method: IPC method name.
            params: Request parameters.
            timeout: Request timeout in seconds.

        Returns:
            Tuple of (success, response_dict, error_message).
        """
        if not self.is_service_running():
            return False, None, "Service not running"

        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(timeout)

        try:
            sock.connect(str(self.socket_path))

            # Read any pending INITIAL_SYNC event that arrives on connect
            # The server sends INITIAL_SYNC immediately after a new connection
            # This may arrive before we send our request
            try:
                header = self._read_exact(sock, FRAME_HEADER_SIZE, timeout=0.5)
                if header:
                    length = struct.unpack(">I", header[:4])[0]
                    msg_type = struct.unpack("<I", header[4:8])[0]
                    if msg_type == IPC_TYPE_EVENT:
                        # Read and discard the event payload
                        self._read_exact(sock, length, timeout=0.5)
                        # Event received and discarded, client is ready for request
            except Exception:
                pass  # Ignore errors during event discard

            request = {
                "id": f"req-{int(time.time() * 1000)}",
                "method": method,
                "params": params
            }
            payload = json.dumps(request).encode("utf-8")

            frame = (
                struct.pack(">I", len(payload)) +
                struct.pack("<I", IPC_TYPE_REQUEST) +
                payload
            )
            sock.sendall(frame)

            # Read response header
            header = self._read_exact(sock, FRAME_HEADER_SIZE)
            if not header:
                return False, None, "Connection closed"

            length = struct.unpack(">I", header[:4])[0]
            msg_type = struct.unpack("<I", header[4:8])[0]

            # Loop to discard any interleaved EVENT frames (like INITIAL_SYNC or
            # progress events) until we get a RESPONSE.
            # The service may push lifecycle events at any time.
            while msg_type == IPC_TYPE_EVENT:
                # Read and discard the event payload
                event_payload = self._read_exact(sock, length)
                if event_payload is None:
                    return False, None, "Connection closed while reading event"
                # Read the next frame header
                header = self._read_exact(sock, FRAME_HEADER_SIZE)
                if not header:
                    return False, None, "Connection closed"
                length = struct.unpack(">I", header[:4])[0]
                msg_type = struct.unpack("<I", header[4:8])[0]

            if msg_type != IPC_TYPE_RESPONSE:
                return False, None, f"Unexpected message type: {msg_type}"

            # Read payload
            response_data = self._read_exact(sock, length)
            if not response_data:
                return False, None, "Connection closed"

            response = json.loads(response_data.decode("utf-8"))
            # Unwrap the IPC response structure: {"id": ..., "result": <data>, "error": ...}
            # The IPC server wraps responses, so extract the actual result
            if "result" in response:
                return True, response["result"], None
            return True, response, None

        except json.JSONDecodeError as e:
            return False, None, f"Invalid JSON response: {e}"
        except (ConnectionRefusedError, OSError, socket.timeout):
            return False, None, "Connection failed"
        finally:
            sock.close()