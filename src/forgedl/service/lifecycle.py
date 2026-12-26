"""Service lifecycle management: singleton lock and process control.

This module handles:
- Singleton service lock (prevents multiple service instances)
- Phase B database coordination locks (shared for reads, exclusive for writes)
- Service startup and readiness detection
- Graceful shutdown
"""

import hashlib
import os
import stat
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

from .client import IPCClient, socket_accepts

# fcntl is Unix-specific
try:
    import fcntl
    FLOCK_AVAILABLE = True
except ImportError:
    FLOCK_AVAILABLE = False


# Database lock types used to track which lock the object currently holds.
_SHARED = "shared"
_EXCLUSIVE = "exclusive"

# sun_path in struct sockaddr_un holds 108 bytes on Linux (104 on macOS and the
# BSDs); a socket path must fit in it with its terminating NUL byte.
UNIX_SOCKET_PATH_LIMIT = (
    104 if sys.platform == "darwin" or "bsd" in sys.platform else 108
)

# The service logs its own start error to standard error on a line that starts
# with this (forgedl.logs.StartOutputFormatter); the launcher reads it back
# from the service's standard error, in the runtime folder's service.log, when
# a start fails.
SERVICE_ERROR_PREFIX = "[Service] Error:"

# How much of the service's log a failed start reads back.
_START_LOG_READ_LIMIT = 64 * 1024

# The service's exit code when another service holds the singleton lock. The
# launcher that started it then waits for that service to answer (#125):
# commands started together while no service runs each start one, and only
# one of those can take the lock.
ALREADY_RUNNING_EXIT_CODE = 3

# How long a stop gives the running downloads to finish before the service
# pauses the rest and exits: ``service stop``'s default ``--timeout``.
SHUTDOWN_TIMEOUT = 5.0
# How long a client waits for the answer to ``SHUTDOWN``: the service answers
# at once, then stops.
SHUTDOWN_REPLY_TIMEOUT = 5.0


def socket_path_fits(path: Path) -> bool:
    """Return True if a Unix socket can be bound at path (it is short enough)."""
    return len(os.fsencode(path)) < UNIX_SOCKET_PATH_LIMIT


def socket_fallback_bases() -> list[Path]:
    """Folders the short fallback socket folder may be made in, in order.

    The system temporary folder comes first, so the service and every client
    find the same folder whatever their TMPDIR; TMPDIR's folder is the second
    choice.
    """
    bases: list[Path] = []
    for base in ("/tmp", tempfile.gettempdir()):
        path = Path(base)
        if path not in bases:
            bases.append(path)
    return bases


def private_dir_problem(folder: Path, uid: int) -> str | None:
    """Make folder a private 0700 folder owned by uid, or say why it cannot be.

    The folder is created if it is missing. An existing one must be a real
    folder (not a link) owned by uid; its mode is set to 0700 if it is not.

    Returns:
        None when the folder is usable, otherwise the reason it is not.
    """
    try:
        os.mkdir(folder, 0o700)
    except FileExistsError:
        pass
    except OSError as e:
        return f"{folder} cannot be created ({e.strerror})"

    try:
        info = os.lstat(folder)
    except OSError as e:
        return f"{folder} cannot be read ({e.strerror})"
    if not stat.S_ISDIR(info.st_mode):
        return f"{folder} is not a folder"
    if info.st_uid != uid:
        return f"{folder} is owned by user id {info.st_uid}, not {uid}"
    if stat.S_IMODE(info.st_mode) != 0o700:
        try:
            os.chmod(folder, 0o700)
        except OSError as e:
            return f"{folder} cannot be made private ({e.strerror})"
    return None


def resolve_socket_path(
    runtime_dir: Path, socket_name: str
) -> tuple[Path, str | None]:
    """Return the IPC socket's path for a runtime folder.

    The socket lives in the runtime folder when its path fits the Unix limit.
    When it would not, it moves to a short fallback folder, ``forgedl-<uid>``
    (0700, owned by the user) under the system temporary folder, named for a
    hash of the runtime folder's real path: the service and every client of
    the same runtime folder find the same path there, and services of
    different runtime folders do not meet.

    Returns:
        (socket path, error). error is None when the socket can be bound;
        otherwise it names the path that is too long, the limit and why no
        fallback folder can be used, and the path returned is the runtime
        folder's own.
    """
    socket_path = runtime_dir / socket_name
    if socket_path_fits(socket_path):
        return socket_path, None

    digest = hashlib.sha256(
        os.fsencode(os.path.realpath(runtime_dir))
    ).hexdigest()[:16]
    uid = os.getuid()
    problems = []
    for base in socket_fallback_bases():
        folder = base / f"forgedl-{uid}"
        short_socket = folder / f"{digest}.sock"
        if not socket_path_fits(short_socket):
            problems.append(f"{short_socket} is too long as well")
            continue
        problem = private_dir_problem(folder, uid)
        if problem is not None:
            problems.append(problem)
            continue
        return short_socket, None

    error = (
        f"The socket path {socket_path} is {len(os.fsencode(socket_path))} bytes, "
        f"and a Unix socket path must be shorter than {UNIX_SOCKET_PATH_LIMIT} "
        f"bytes. No short fallback folder can be used: {'; '.join(problems)}."
    )
    return socket_path, error


def read_start_error(
    log_path: Path, offset: int = 0, last_line: bool = True
) -> str | None:
    """Return the service's own start error from its log.

    Only what was written after ``offset`` (the log's size when the start
    began) is read. The cause is, in order: the service's last
    ``[Service] Error:`` line, the last line of a traceback, or, when
    ``last_line`` is True, the log's last line.
    """
    try:
        with open(log_path, "rb") as log:
            log.seek(offset)
            text = log.read(_START_LOG_READ_LIMIT).decode("utf-8", "replace")
    except OSError:
        return None

    lines = [line.rstrip() for line in text.splitlines() if line.strip()]
    for line in reversed(lines):
        if line.startswith(SERVICE_ERROR_PREFIX):
            cause = line[len(SERVICE_ERROR_PREFIX):].strip()
            if cause:
                return cause
    tracebacks = [i for i, line in enumerate(lines) if line.startswith("Traceback ")]
    if tracebacks:
        # The exception's own line is the first unindented line after the
        # last traceback's frames.
        for line in lines[tracebacks[-1] + 1:]:
            if not line[0].isspace():
                return line.strip()
    if last_line and lines:
        return lines[-1].strip()
    return None


class ServiceLifecycle:
    """Manages service singleton lock and lifecycle."""

    SERVICE_LOCK_NAME = "forgedl-service.lock"
    SOCKET_NAME = "forgedl.sock"
    PID_FILE_NAME = "forgedl.pid"

    # Database lock file name (shared for CLI reads, exclusive for flush/recovery)
    DB_LOCK_NAME = "forgedl-db.lock"

    def __init__(self, runtime_dir: str | None = None) -> None:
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
        # The socket is in the runtime folder unless its path is too long for
        # a Unix socket; see resolve_socket_path. socket_path_error says why
        # the service cannot start when no short path can be used.
        self.socket_path, self.socket_path_error = resolve_socket_path(
            self.runtime_dir, self.SOCKET_NAME
        )
        self.pid_path = self.runtime_dir / self.PID_FILE_NAME
        self.db_lock_path = self.runtime_dir / self.DB_LOCK_NAME

        self._lock_fd: int | None = None
        self._db_lock_fd: int | None = None
        self._db_lock_type: str | None = None
        self._running = False

    def get_socket_path(self) -> Path:
        """Return the socket path."""
        return self.socket_path

    def get_pid_path(self) -> Path:
        """Return the PID file path."""
        return self.pid_path

    def get_lock_path(self) -> Path:
        """Return the lock file path."""
        return self.lock_path

    def has_singleton_lock(self) -> bool:
        """Check if this process holds the singleton lock."""
        return self._lock_fd is not None

    def get_lock_fd(self) -> int | None:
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
        return socket_accepts(self.socket_path, timeout=0.5)

    def service_holds_lock(self) -> bool:
        """Whether a service holds the singleton lock.

        A service holds it from its start until just before it exits, also
        while it pauses its downloads with its loop busy, or while it is
        stopped (SIGSTOP). A shared lock is tried and let go at once: the
        service's own lock refuses it.
        """
        if not FLOCK_AVAILABLE:
            return False
        try:
            fd = os.open(str(self.lock_path), os.O_RDONLY)
        except OSError:
            return False  # no service has started here
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        except OSError:
            return False
        else:
            fcntl.flock(fd, fcntl.LOCK_UN)
            return False
        finally:
            os.close(fd)

    def is_service_alive(self) -> bool:
        """Whether a service is still there: it holds the singleton lock, or
        something listens on its socket.

        A stop waits on this, not on :meth:`is_service_running`: a service
        that accepts nothing for a while leaves each poll's connection in its
        socket's backlog, and once that is full a connect times out as if the
        service were gone. A service also closes its socket a moment before
        it lets its lock go, and a new one cannot start until it has.
        """
        return self.service_holds_lock() or self.is_service_running()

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

    def get_database_lock_type(self) -> str | None:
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
        if socket_accepts(self.socket_path, timeout=0.5):
            return False  # Active service, don't touch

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

    def send_shutdown(self, timeout: float = SHUTDOWN_TIMEOUT) -> bool:
        """Send shutdown request to the service.

        Args:
            timeout: Seconds the service waits for its running downloads to
                finish; it then pauses the rest and exits.

        Returns:
            True if shutdown acknowledged, False otherwise.
        """
        if not self.is_service_running():
            return True  # Nothing to shut down

        # Use the canonical send_ipc_request method for proper framing
        # and response validation
        success, response, error = self.send_ipc_request(
            "SHUTDOWN",
            {"graceful": True, "timeout": timeout},
            timeout=SHUTDOWN_REPLY_TIMEOUT,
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

    def stop_service(self, timeout: float = SHUTDOWN_TIMEOUT) -> bool:
        """Stop the service gracefully by sending SHUTDOWN request.

        NOTE: This client-side method only sends the shutdown request.
        The service performs its own cleanup (socket, pid) and releases
        its own lock on shutdown. The client should NOT release the lock
        or clean up runtime files.

        Args:
            timeout: Seconds the service waits for its running downloads, as
                for :meth:`send_shutdown`.

        Returns:
            True if shutdown request was acknowledged, False otherwise.
        """
        return self.send_shutdown(timeout)

    def start_detached_service(
        self,
        socket_timeout: float = 5.0,
        log_level: str | None = None,
    ) -> tuple[bool, str | None]:
        """Start the service as a detached subprocess.

        The launcher only starts the service - it does NOT remove any
        runtime files. Only the service process (with lock ownership)
        can clean up stale sockets.

        A service that exits because another one holds the singleton lock
        (:data:`ALREADY_RUNNING_EXIT_CODE`) is not a failure: another command
        started that one at the same time, and the launcher waits, within
        ``socket_timeout``, for it to answer.

        Args:
            socket_timeout: Max seconds to wait for socket readiness.
            log_level: The service's ``--log-level`` (``debug``, ``info``,
                ``warning`` or ``error``); None for its default, ``info``.

        Returns:
            Tuple of (success, error_message). When the service exits, or
            neither it nor the one holding the lock answers in time,
            error_message carries the service's own start error
            from its standard error (``service.log`` in the runtime folder;
            the service's own log is in the state folder, see
            :mod:`forgedl.logs`).
        """
        # No socket path can be bound: say why instead of starting a service
        # that would fail.
        if self.socket_path_error:
            return False, self.socket_path_error

        # Don't start if already running
        if self.is_service_running():
            return True, None

        # Check for stale socket - but DO NOT remove it
        # The service will clean up any stale socket after acquiring lock
        if socket_accepts(self.socket_path, timeout=0.5):
            return True, None  # Active service exists
        # A socket with no listener is stale: the service cleans it up after
        # it acquires the lock

        # Start detached process
        log_path = self.runtime_dir / "service.log"
        self.runtime_dir.mkdir(parents=True, exist_ok=True)

        # The log is appended to: what this start writes begins at its size now.
        try:
            log_offset = log_path.stat().st_size
        except OSError:
            log_offset = 0

        command = [
            sys.executable,
            "-m", "forgedl.service",
            "--runtime-dir", str(self.runtime_dir),
        ]
        if log_level is not None:
            command += ["--log-level", log_level]

        try:
            with open(log_path, "ab") as log_file:
                proc = subprocess.Popen(
                    command,
                    stdin=subprocess.DEVNULL,
                    stdout=log_file,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                    close_fds=True,
                )
        except (OSError, subprocess.SubprocessError) as e:
            # The log could not be opened, or the interpreter not run.
            return False, f"Failed to start service: {e}"

        # Wait for socket readiness
        start = time.monotonic()
        while time.monotonic() - start < socket_timeout:
            if self.is_service_running():
                return True, None

            # A service that exited failed to start, unless it found another
            # one holding the lock: that one answers once it is set up, and
            # the wait goes on for it.
            exited = proc.poll() is not None
            if exited and proc.returncode != ALREADY_RUNNING_EXIT_CODE:
                return False, self._exit_failure(proc, log_path, log_offset)

            time.sleep(0.05)

        if proc.poll() is not None:
            # It exited: with ALREADY_RUNNING_EXIT_CODE, the service that holds
            # the lock did not answer in time.
            return False, self._exit_failure(proc, log_path, log_offset)

        # Timeout - kill the process
        try:
            proc.kill()
            proc.wait(timeout=2)
        except (ProcessLookupError, subprocess.TimeoutExpired):
            pass

        return False, self._start_failure(
            "Service failed to start within timeout",
            log_path,
            log_offset,
            last_line=False,
        )

    @classmethod
    def _exit_failure(
        cls, proc: subprocess.Popen, log_path: Path, log_offset: int
    ) -> str:
        """Describe a start whose service exited: its code and its last word."""
        return cls._start_failure(
            f"Service exited with code {proc.returncode}",
            log_path,
            log_offset,
            last_line=True,
        )

    @staticmethod
    def _start_failure(
        summary: str, log_path: Path, log_offset: int, last_line: bool
    ) -> str:
        """Describe a failed start with the service's own error from its log.

        A service that exited said why on its last line, so that line is the
        cause when there is no error line; a slow service's last line is not
        an error, so a timeout names only an error line or a traceback.
        """
        cause = read_start_error(log_path, log_offset, last_line=last_line)
        if cause:
            return f"{summary}: {cause} (log: {log_path})"
        return f"{summary} (log: {log_path})"

    def send_ipc_request(
        self,
        method: str,
        params: dict,
        timeout: float = 30.0
    ) -> tuple[bool, dict | None, str | None]:
        """Send an IPC request and wait for response.

        Args:
            method: IPC method name.
            params: Request parameters.
            timeout: Request timeout in seconds.

        Returns:
            Tuple of (success, response_dict, error_message). The response is
            the reply's ``result``, unwrapped from ``{"id", "result", "error"}``.
        """
        if not self.is_service_running():
            return False, None, "Service not running"

        # One connection per request. The client's reader thread routes the
        # reply by its id. The connection does not subscribe, so the service
        # sends it no events.
        with IPCClient(self.socket_path) as client:
            if not client.connect(timeout=timeout):
                return False, None, "Connection failed"
            result, error = client.send_request(method, params, timeout=timeout)
        if error is not None:
            return False, None, error
        return True, result, None