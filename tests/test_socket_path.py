"""Socket paths for a long runtime folder, and a failed start's cause (#14).

A Unix socket path must be shorter than UNIX_SOCKET_PATH_LIMIT bytes (108 on
Linux). When the runtime folder's path is too long for the service's socket,
the service and every client use the same short fallback folder; when no
fallback can be used, a start fails naming the path and the limit. A start that
fails reports the service's own error from its log.
"""

import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import pytest
from rich.console import Console
from typer.testing import CliRunner

import forgedl.cli as cli
from forgedl.service import lifecycle as lifecycle_module
from forgedl.service.client import IPCClient
from forgedl.service.lifecycle import (
    UNIX_SOCKET_PATH_LIMIT,
    ServiceLifecycle,
    private_dir_problem,
    read_start_error,
    socket_path_fits,
)

from .conftest import is_running, marked_services, stop_services

START_TIMEOUT = 15.0


def long_runtime_dir(parent: Path, length: int = 150, fill: str = "x") -> Path:
    """Return a runtime folder under parent whose path is length characters.

    Under a parent that is already too long for that, the path is longer.
    """
    base = str(parent / "runtime-")
    return Path(base + fill * max(length - len(base), 3))


def wait_for(condition, timeout: float = 10.0) -> bool:
    """Poll condition until it is true or timeout seconds pass."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.05)
    return condition()


def wide_console(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the CLI's messages on one line each, so they can be matched."""
    monkeypatch.setattr(cli, "console", Console(width=2000))


@pytest.fixture
def short_base():
    """A short folder under /tmp, to stand for the system temporary folder."""
    base = Path(tempfile.mkdtemp(prefix="fdl-", dir="/tmp"))
    yield base
    shutil.rmtree(base, ignore_errors=True)


class TestSocketPathResolution:
    """Where the socket goes for a short and for a long runtime folder."""

    def test_short_runtime_dir_keeps_the_socket(self, short_base: Path) -> None:
        lifecycle = ServiceLifecycle(str(short_base / "rt"))

        assert lifecycle.socket_path_error is None
        assert lifecycle.get_socket_path() == short_base / "rt" / "forgedl.sock"

    def test_long_runtime_dir_moves_the_socket_to_private_fallback(
        self, tmp_path: Path
    ) -> None:
        runtime_dir = long_runtime_dir(tmp_path)
        assert len(str(runtime_dir)) == max(150, len(str(tmp_path)) + 12)
        assert not socket_path_fits(runtime_dir / "forgedl.sock")

        lifecycle = ServiceLifecycle(str(runtime_dir))

        assert lifecycle.socket_path_error is None
        socket_path = lifecycle.get_socket_path()
        assert socket_path_fits(socket_path)
        folder = socket_path.parent
        assert folder.name == f"forgedl-{os.getuid()}"
        info = os.lstat(folder)
        assert stat.S_ISDIR(info.st_mode)
        assert info.st_uid == os.getuid()
        assert stat.S_IMODE(info.st_mode) == 0o700
        # Only the socket moves: the lock and pid files stay in the runtime folder.
        assert lifecycle.get_lock_path().parent == runtime_dir
        assert lifecycle.get_pid_path().parent == runtime_dir

    def test_every_client_of_a_runtime_dir_finds_the_same_socket(
        self, tmp_path: Path
    ) -> None:
        runtime_dir = long_runtime_dir(tmp_path)
        runtime_dir.mkdir()
        # The same folder named through a link resolves to the same socket.
        (tmp_path / "link").symlink_to(tmp_path)
        through_link = tmp_path / "link" / runtime_dir.name

        service = ServiceLifecycle(str(runtime_dir))
        client = ServiceLifecycle(str(runtime_dir))
        linked_client = ServiceLifecycle(str(through_link))
        other = ServiceLifecycle(str(long_runtime_dir(tmp_path, fill="y")))

        assert client.get_socket_path() == service.get_socket_path()
        assert linked_client.get_socket_path() == service.get_socket_path()
        assert other.get_socket_path() != service.get_socket_path()
        assert other.get_socket_path().parent == service.get_socket_path().parent

    def test_an_unusable_fallback_folder_is_passed_over(
        self, short_base: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        (short_base / f"forgedl-{os.getuid()}").write_text("a file, not a folder")
        monkeypatch.setattr(
            lifecycle_module, "socket_fallback_bases", lambda: [short_base, Path("/tmp")]
        )

        lifecycle = ServiceLifecycle(str(long_runtime_dir(tmp_path)))

        assert lifecycle.socket_path_error is None
        assert lifecycle.get_socket_path().parent == Path(f"/tmp/forgedl-{os.getuid()}")

    def test_no_usable_fallback_fails_naming_the_path_and_the_limit(
        self, short_base: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        (short_base / f"forgedl-{os.getuid()}").write_text("a file, not a folder")
        monkeypatch.setattr(
            lifecycle_module, "socket_fallback_bases", lambda: [short_base]
        )
        runtime_dir = long_runtime_dir(tmp_path)

        lifecycle = ServiceLifecycle(str(runtime_dir))

        error = lifecycle.socket_path_error
        assert error is not None
        assert str(runtime_dir / "forgedl.sock") in error
        assert f"shorter than {UNIX_SOCKET_PATH_LIMIT} bytes" in error
        assert f"{short_base}/forgedl-{os.getuid()} is not a folder" in error

        success, start_error = lifecycle.start_detached_service(
            socket_timeout=START_TIMEOUT
        )
        assert not success
        assert start_error == error
        # It failed before starting anything.
        assert not (runtime_dir / "service.log").exists()

    def test_cli_service_start_says_why_no_socket_path_can_be_used(
        self, short_base: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        (short_base / f"forgedl-{os.getuid()}").write_text("a file, not a folder")
        monkeypatch.setattr(
            lifecycle_module, "socket_fallback_bases", lambda: [short_base]
        )
        runtime_dir = long_runtime_dir(tmp_path)
        monkeypatch.setenv("XDG_RUNTIME_DIR", str(runtime_dir))
        wide_console(monkeypatch)

        result = CliRunner().invoke(cli.app, ["service", "start"])

        assert result.exit_code == 1
        assert str(runtime_dir / "forgedl.sock") in result.output
        assert f"shorter than {UNIX_SOCKET_PATH_LIMIT} bytes" in result.output


class TestPrivateDirProblem:
    """The fallback folder is private (0700) and the user's own."""

    def test_creates_a_missing_folder_private_whatever_the_umask(
        self, tmp_path: Path
    ) -> None:
        folder = tmp_path / "private"
        old_umask = os.umask(0o277)
        try:
            assert private_dir_problem(folder, os.getuid()) is None
        finally:
            os.umask(old_umask)
        assert stat.S_IMODE(os.lstat(folder).st_mode) == 0o700

    def test_makes_an_open_folder_private(self, tmp_path: Path) -> None:
        folder = tmp_path / "open"
        folder.mkdir()
        folder.chmod(0o755)

        assert private_dir_problem(folder, os.getuid()) is None
        assert stat.S_IMODE(os.lstat(folder).st_mode) == 0o700

    def test_refuses_a_link(self, tmp_path: Path) -> None:
        target = tmp_path / "target"
        target.mkdir(mode=0o700)
        link = tmp_path / "link"
        link.symlink_to(target)

        assert private_dir_problem(link, os.getuid()) == f"{link} is not a folder"

    def test_refuses_a_file(self, tmp_path: Path) -> None:
        path = tmp_path / "file"
        path.write_text("")

        assert private_dir_problem(path, os.getuid()) == f"{path} is not a folder"

    def test_refuses_a_folder_owned_by_someone_else(self, tmp_path: Path) -> None:
        folder = tmp_path / "theirs"
        folder.mkdir(mode=0o700)
        other_uid = os.getuid() + 1

        problem = private_dir_problem(folder, other_uid)

        assert problem == (
            f"{folder} is owned by user id {os.getuid()}, not {other_uid}"
        )


class TestReadStartError:
    """The cause of a failed start, read back from the service's log."""

    def test_the_service_error_line_wins(self, tmp_path: Path) -> None:
        log = tmp_path / "service.log"
        log.write_text(
            "[Service] Initialized with 0 recovered downloads\n"
            "[Service] Error: AF_UNIX path too long\n"
            "Traceback (most recent call last):\n"
            '  File "x.py", line 1, in <module>\n'
            "OSError: AF_UNIX path too long\n"
        )

        assert read_start_error(log) == "AF_UNIX path too long"

    def test_only_what_this_start_wrote_is_read(self, tmp_path: Path) -> None:
        log = tmp_path / "service.log"
        log.write_text("[Service] Error: an older start's error\n")
        offset = log.stat().st_size
        with log.open("a") as f:
            f.write("[Service] Another instance is already running, exiting\n")

        assert read_start_error(log, offset) == (
            "[Service] Another instance is already running, exiting"
        )
        assert read_start_error(log, offset, last_line=False) is None

    def test_a_traceback_gives_its_exception_line(self, tmp_path: Path) -> None:
        log = tmp_path / "service.log"
        log.write_text(
            "Traceback (most recent call last):\n"
            '  File "x.py", line 1, in <module>\n'
            "    import nothing\n"
            "ModuleNotFoundError: No module named 'nothing'\n"
            "a later line\n"
        )

        assert read_start_error(log, last_line=False) == (
            "ModuleNotFoundError: No module named 'nothing'"
        )

    def test_a_missing_or_empty_log_gives_nothing(self, tmp_path: Path) -> None:
        log = tmp_path / "service.log"
        assert read_start_error(log) is None
        log.write_text("")
        assert read_start_error(log) is None


class TestLongRuntimeDirService:
    """A service whose runtime folder's path is 150 characters starts and serves."""

    def test_service_starts_and_clients_connect(self, tmp_path: Path) -> None:
        runtime_dir = long_runtime_dir(tmp_path)
        lifecycle = ServiceLifecycle(str(runtime_dir))

        success, error = lifecycle.start_detached_service(socket_timeout=START_TIMEOUT)
        assert success, f"Service should start: {error}"
        socket_path = lifecycle.get_socket_path()
        try:
            client = ServiceLifecycle(str(runtime_dir))
            assert client.is_service_running()
            ok, response, request_error = client.send_ipc_request("HEALTH", {})
            assert ok, request_error
            assert response["running"] is True

            # A subscriber (the dashboard, the interactive app) gets the
            # service's event stream through the same socket.
            with IPCClient(client.get_socket_path()) as subscriber:
                assert subscriber.connect(timeout=5.0)
                assert subscriber.subscribe(timeout=5.0) is None
                snapshot = subscriber.read_event(timeout=5.0)
                assert snapshot is not None and snapshot["type"] == "snapshot"
        finally:
            lifecycle.send_shutdown()

        # The service removes its socket from the fallback folder as it stops.
        assert wait_for(lambda: not socket_path.exists())

    def test_cli_starts_reports_and_stops_the_service(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("XDG_RUNTIME_DIR", str(long_runtime_dir(tmp_path)))
        wide_console(monkeypatch)
        runner = CliRunner()

        result = runner.invoke(
            cli.app, ["service", "start", "--timeout", str(START_TIMEOUT)]
        )
        assert result.exit_code == 0, result.output
        try:
            result = runner.invoke(cli.app, ["service", "status"])
            assert "Service status: RUNNING" in result.output, result.output
        finally:
            result = runner.invoke(cli.app, ["service", "stop"])
        assert result.exit_code == 0, result.output
        assert "Service stopped successfully" in result.output


class TestStartFailure:
    """A start that fails reports the service's own error and leaves nothing running."""

    def test_service_start_prints_the_service_error(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        stop_test_services: str,
    ) -> None:
        # The database folder cannot be made under a file, so the service's
        # start fails in its own process, after the CLI launched it.
        blocker = tmp_path / "data-is-a-file"
        blocker.write_text("")
        monkeypatch.setenv("XDG_DATA_HOME", str(blocker))
        wide_console(monkeypatch)

        result = CliRunner().invoke(
            cli.app, ["service", "start", "--timeout", str(START_TIMEOUT)]
        )

        assert result.exit_code == 1
        assert "Service exited with code 1" in result.output, result.output
        assert f"Not a directory: '{blocker}/forgedl'" in result.output
        assert "within timeout" not in result.output
        # The service that failed exited by itself.
        assert wait_for(lambda: not marked_services(stop_test_services))

    def test_a_start_that_fails_after_initialize_exits(
        self, tmp_path: Path, stop_test_services: str
    ) -> None:
        # A folder where the socket goes: the service initializes, then fails to
        # bind, and must still exit, with code 1.
        lifecycle = ServiceLifecycle(str(tmp_path / "rt"))
        socket_path = lifecycle.get_socket_path()
        socket_path.mkdir(parents=True)
        try:
            success, error = lifecycle.start_detached_service(
                socket_timeout=START_TIMEOUT
            )
        finally:
            socket_path.rmdir()

        assert not success
        assert error.startswith("Service exited with code 1: "), error
        assert f"Is a directory: '{socket_path}'" in error
        # Its standard error (read back above) holds the error line; its own
        # log, in the state folder, holds every line up to it.
        start_output = (tmp_path / "rt" / "service.log").read_text()
        assert f"[Service] Error: [Errno 21] Is a directory: '{socket_path}'" in (
            start_output
        )
        log_text = (tmp_path / "state" / "forgedl" / "service.log").read_text()
        assert "INFO forgedl.service.download_handler: Initialized with 0 " in log_text
        assert "ERROR forgedl.service: [Errno 21] Is a directory" in log_text
        assert wait_for(lambda: not marked_services(stop_test_services))


class TestServiceCleanupHelpers:
    """The conftest helpers that stop the services a test started."""

    def test_a_started_service_is_found_by_its_mark_and_stopped(
        self, tmp_path: Path, stop_test_services: str
    ) -> None:
        lifecycle = ServiceLifecycle(str(tmp_path / "rt"))
        success, error = lifecycle.start_detached_service(socket_timeout=START_TIMEOUT)
        assert success, f"Service should start: {error}"
        pid = int(lifecycle.get_pid_path().read_text())

        assert marked_services(stop_test_services) == [pid]
        assert marked_services("another-run:1") == []

        assert stop_services([pid]) == [pid]
        assert marked_services(stop_test_services) == []
        assert not lifecycle.is_service_running()

    def test_a_service_left_running_fails_the_run(self, tmp_path: Path) -> None:
        # A run of its own, with this conftest, whose one test passes but leaves
        # a service running (a session fixture that never stops it).
        inner = tmp_path / "inner"
        inner.mkdir()
        shutil.copy(Path(__file__).with_name("conftest.py"), inner / "conftest.py")
        (inner / "test_leak.py").write_text(
            "import pytest\n"
            "from forgedl.service.lifecycle import ServiceLifecycle\n"
            "\n"
            "\n"
            "@pytest.fixture(scope='session')\n"
            "def leaked_service(tmp_path_factory):\n"
            "    lifecycle = ServiceLifecycle(str(tmp_path_factory.mktemp('rt')))\n"
            "    success, error = lifecycle.start_detached_service(socket_timeout=15)\n"
            "    assert success, error\n"
            "    yield lifecycle\n"
            "\n"
            "\n"
            "def test_uses_a_service(leaked_service):\n"
            "    assert leaked_service.is_service_running()\n"
        )

        result = subprocess.run(
            [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "."],
            cwd=inner,
            capture_output=True,
            text=True,
            timeout=60,
        )

        output = result.stdout + result.stderr
        assert "1 passed" in output, output
        assert result.returncode == pytest.ExitCode.TESTS_FAILED, output
        match = re.search(
            r"1 forgedl\.service process\(es\) started by the tests outlived "
            r"them \(pids (\d+)\); they were stopped\.",
            output,
        )
        assert match, output
        pid = int(match.group(1))
        assert wait_for(lambda: not is_running(pid))
