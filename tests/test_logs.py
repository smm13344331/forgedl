"""Logging and error handling (#8).

- ``forgedl.logs``: the service's log file in the XDG state folder, rotated,
  its level, and the ``[Service] Error:`` line the launcher reads back.
- The service writes that log file, at the level ``--log-level`` gives.
- A broad catch left in the library and the service logs what it caught.

Every test here runs with ``XDG_STATE_HOME`` in its own temporary folder
(``tests/conftest.py``), so nothing is written to the user's state folder.
"""

from __future__ import annotations

import logging
import time
from logging.handlers import RotatingFileHandler
from pathlib import Path

import pytest
from typer.testing import CliRunner

import forgedl.api as api
import forgedl.cli as cli
from forgedl import logs
from forgedl.downloader import DownloadError, DownloadManager, unexpected_failure
from forgedl.interactive.app_state import AppState
from forgedl.models import Download, DownloadConfig
from forgedl.progress import ProgressCallbacks, ProgressTracker
from forgedl.service.ipc import IPC_TYPE_REQUEST, IPCFrame, IPCServer
from forgedl.service.lifecycle import (
    SERVICE_ERROR_PREFIX,
    ServiceLifecycle,
    read_start_error,
)

START_TIMEOUT = 15.0


@pytest.fixture
def service_logging():
    """Undo what log_to_stderr and open_service_log set up in this process."""
    root = logging.getLogger()
    package = logging.getLogger(logs.PACKAGE_LOGGER)
    levels = (root.level, package.level)
    yield
    for handler in list(root.handlers):
        ours = isinstance(handler, RotatingFileHandler) or isinstance(
            handler.formatter, logs.StartOutputFormatter
        )
        if ours:
            root.removeHandler(handler)
            handler.close()
    root.setLevel(levels[0])
    package.setLevel(levels[1])


def wait_for(condition, timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.05)
    return condition()


# ---------------------------------------------------------------------------
# Where the log goes, and at what level
# ---------------------------------------------------------------------------
class TestStateFolder:
    def test_the_log_is_in_the_xdg_state_folder(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "st"))
        assert logs.state_dir() == tmp_path / "st" / "forgedl"
        assert logs.service_log_path() == tmp_path / "st" / "forgedl" / "service.log"

    @pytest.mark.parametrize("value", [None, "", "relative/state"])
    def test_without_an_absolute_xdg_state_home_it_is_the_default(
        self, value: str | None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        if value is None:
            monkeypatch.delenv("XDG_STATE_HOME", raising=False)
        else:
            monkeypatch.setenv("XDG_STATE_HOME", value)
        assert logs.state_dir() == Path.home() / ".local" / "state" / "forgedl"


class TestLevels:
    @pytest.mark.parametrize(
        ("name", "level"),
        [("debug", logging.DEBUG), ("INFO", logging.INFO), (" Warning ", logging.WARNING),
         ("error", logging.ERROR)],
    )
    def test_a_level_by_its_name(self, name: str, level: int) -> None:
        assert logs.parse_level(name) == level

    def test_an_unknown_level_is_refused_with_the_names(self) -> None:
        with pytest.raises(ValueError) as refused:
            logs.parse_level("loud")
        assert str(refused.value) == (
            "Unknown log level 'loud': use one of debug, info, warning, error"
        )


class TestServiceLogging:
    def test_records_go_to_the_rotated_log_file_from_the_level_up(
        self, tmp_path: Path, service_logging
    ) -> None:
        logs.log_to_stderr(logging.INFO)
        path = logs.open_service_log(tmp_path / "state" / "service.log")
        assert path == tmp_path / "state" / "service.log"
        handlers = [
            h for h in logging.getLogger().handlers if isinstance(h, RotatingFileHandler)
        ]
        assert [(h.maxBytes, h.backupCount) for h in handlers] == [(1024 * 1024, 5)]

        log = logging.getLogger("forgedl.some_module")
        log.debug("not kept at info")
        log.info("kept at info")
        logging.getLogger("aiohttp.client").info("another library's info")
        for handler in handlers:
            handler.flush()
        text = path.read_text()
        assert "INFO forgedl.some_module: kept at info" in text
        assert "not kept at info" not in text
        assert "another library's info" not in text

    def test_debug_keeps_the_debug_records(self, tmp_path: Path, service_logging) -> None:
        logs.log_to_stderr(logging.DEBUG)
        path = logs.open_service_log(tmp_path / "service.log")
        logging.getLogger("forgedl.some_module").debug("a detail")
        for handler in logging.getLogger().handlers:
            handler.flush()
        assert "DEBUG forgedl.some_module: a detail" in path.read_text()

    def test_warnings_and_errors_also_go_to_stderr_as_the_launcher_reads_them(
        self, tmp_path: Path, service_logging, capsys
    ) -> None:
        logs.log_to_stderr(logging.INFO)
        log = logging.getLogger("forgedl.service")
        log.info("not on stderr")
        log.warning("Could not write PID file")
        log.error("AF_UNIX path too long")
        err = capsys.readouterr().err
        assert err.splitlines() == [
            "[Service] Warning: Could not write PID file",
            "[Service] Error: AF_UNIX path too long",
        ]
        start_output = tmp_path / "service.log"
        start_output.write_text(err)
        assert err.splitlines()[1].startswith(SERVICE_ERROR_PREFIX)
        assert read_start_error(start_output) == "AF_UNIX path too long"

    def test_the_log_file_rotates_and_keeps_five_old_files(
        self, tmp_path: Path, service_logging, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(logs, "LOG_MAX_BYTES", 2000)
        logs.log_to_stderr(logging.INFO)
        path = logs.open_service_log(tmp_path / "service.log")
        log = logging.getLogger("forgedl.some_module")
        for n in range(400):
            log.info("line %d %s", n, "x" * 60)
        names = sorted(p.name for p in tmp_path.iterdir())
        assert names == [
            "service.log", *(f"service.log.{n}" for n in range(1, 6))
        ]
        assert all(p.stat().st_size <= 2000 for p in tmp_path.iterdir())
        assert "line 399" in path.read_text()

    def test_a_log_file_that_cannot_be_opened_is_a_warning(
        self, tmp_path: Path, service_logging, capsys
    ) -> None:
        blocker = tmp_path / "a-file"
        blocker.write_text("")
        logs.log_to_stderr(logging.INFO)
        assert logs.open_service_log(blocker / "forgedl" / "service.log") is None
        err = capsys.readouterr().err
        assert err.startswith(
            f"[Service] Warning: Cannot write the log file {blocker}/forgedl/service.log"
        )
        assert err.rstrip().endswith("logging to standard error only")


class TestServiceLogLevel:
    def test_a_service_started_at_debug_writes_its_log_in_the_state_folder(
        self, tmp_path: Path, stop_test_services: str
    ) -> None:
        lifecycle = ServiceLifecycle(str(tmp_path / "rt"))
        success, error = lifecycle.start_detached_service(
            socket_timeout=START_TIMEOUT, log_level="debug"
        )
        assert success, error
        log_path = tmp_path / "state" / "forgedl" / "service.log"
        try:
            assert wait_for(
                lambda: log_path.exists() and "Initialized with" in log_path.read_text()
            )
            text = log_path.read_text()
            assert f"INFO forgedl.service: Logging to {log_path} at level debug" in text
            assert "DEBUG forgedl.service: Runtime folder " in text
            # Its standard error, the launcher's file, holds no info line.
            assert "Initialized with" not in (tmp_path / "rt" / "service.log").read_text()
        finally:
            assert lifecycle.send_shutdown(timeout=5.0)
            assert wait_for(lambda: not lifecycle.is_service_running())

    def test_service_start_passes_the_log_level_on(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        starts: list[dict] = []

        class Lifecycle:
            def is_service_running(self) -> bool:
                return False

            def start_detached_service(self, **kwargs):
                starts.append(kwargs)
                return True, None

        monkeypatch.setattr(api, "get_lifecycle", Lifecycle)
        result = CliRunner().invoke(cli.app, ["service", "start", "--log-level", "DEBUG"])
        assert result.exit_code == 0, result.output
        result = CliRunner().invoke(cli.app, ["service", "start"])
        assert result.exit_code == 0, result.output
        assert [s["log_level"] for s in starts] == ["debug", None]

    def test_an_unknown_log_level_is_a_usage_error(self) -> None:
        result = CliRunner().invoke(cli.app, ["service", "start", "--log-level", "loud"])
        assert result.exit_code == 2
        assert "Unknown log level 'loud'" in result.output


# ---------------------------------------------------------------------------
# A caught error is logged
# ---------------------------------------------------------------------------
class TestCaughtErrorsAreLogged:
    def test_a_progress_callback_that_fails_is_logged(self, caplog) -> None:
        def failing(progress) -> None:
            raise RuntimeError("Callback failed")

        tracker = ProgressTracker(ProgressCallbacks(on_download_progress=failing))
        with caplog.at_level("ERROR", logger="forgedl.progress"):
            tracker.update_download(
                download_id=3,
                url="https://example.com/file.bin",
                filename="file.bin",
                downloaded_bytes=100,
                total_bytes=1000,
                status="downloading",
            )
        [record] = caplog.records
        assert record.getMessage() == "The progress callback failed for download 3"
        assert str(record.exc_info[1]) == "Callback failed"

    async def test_a_request_that_fails_is_logged_and_answered(self, caplog) -> None:
        class Handler:
            def boom(self, params: dict) -> dict:
                raise RuntimeError("broken handler")

        server = IPCServer(Path("/nonexistent/s.sock"), Handler)
        frame = IPCFrame(0, IPC_TYPE_REQUEST, {"id": "r1", "method": "BOOM", "params": {}})
        with caplog.at_level("ERROR", logger="forgedl.service.ipc"):
            reply = await server._route_request(frame, Handler())
        assert reply["error"] == {"code": 500, "message": "broken handler"}
        [record] = caplog.records
        assert record.getMessage() == "Request BOOM (r1) failed"
        assert str(record.exc_info[1]) == "broken handler"

    def test_a_state_subscriber_that_fails_is_logged(self, caplog) -> None:
        state = AppState()
        seen = []
        calls = []

        def bad(snapshot) -> None:
            calls.append(snapshot)
            if len(calls) > 1:  # the first call is subscribe's own
                raise RuntimeError("bad subscriber")

        state.subscribe(bad)
        state.subscribe(seen.append)
        with caplog.at_level("ERROR", logger="forgedl.interactive.app_state"):
            state.set_connection(service_connected=True)
        assert len(seen) == 2  # the next subscriber still hears of the change
        [record] = caplog.records
        assert record.getMessage() == "A subscriber to the app's state failed"
        assert str(record.exc_info[1]) == "bad subscriber"

    def test_expected_failures_are_told_from_bugs(self) -> None:
        assert not unexpected_failure(DownloadError("HTTP 404"))
        assert not unexpected_failure(OSError("disk full"))
        assert not unexpected_failure(ValueError("Only HTTP and HTTPS URLs are supported"))
        assert unexpected_failure(RuntimeError("a bug"))
        assert unexpected_failure(KeyError("a bug"))

    @pytest.mark.parametrize(
        ("error", "traceback"),
        [(DownloadError("HTTP 404"), False), (RuntimeError("a bug"), True)],
    )
    async def test_a_failed_download_is_logged_with_a_traceback_only_for_a_bug(
        self, error: Exception, traceback: bool, tmp_path: Path, caplog,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async def fail(*args, **kwargs) -> None:
            raise error

        manager = DownloadManager()
        monkeypatch.setattr(manager, "_download_with_session", fail)
        download = Download(
            id=4, url="http://127.0.0.1:9/a.bin", output_path=tmp_path / "a.bin"
        )
        with caplog.at_level("WARNING", logger="forgedl.downloader"):
            await manager.download(download, DownloadConfig(retry_attempts=0))
        assert download.status.value == "failed"
        assert download.error == str(error)
        [record] = caplog.records
        assert record.levelname == "WARNING"
        assert record.getMessage() == f"Download 4 failed: {error}"
        assert bool(record.exc_info) is traceback
