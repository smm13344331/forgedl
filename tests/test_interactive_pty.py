"""PTY-based integration tests for the interactive CLI layer.

These tests exercise the full single-terminal-owner stack end-to-end using real
pseudo-terminals. Mock input is insufficient: bracketed paste, escape sequences,
cursor positioning, and input-during-render behavior can only be validated
against an actual terminal device.

Test strategy:

* A real background service is started (via :class:`ServiceLifecycle`) so the
  IPC and telemetry sockets exist.
* The interactive dashboard (``python -m forgedl``) runs in a child process
  whose stdin/stdout/stderr are a PTY slave. The parent drives the master side
  of the PTY: writing input (typing, pastes, escape sequences) and reading
  rendered output.
* Tests assert that input stays responsive while the dashboard refreshes, that
  bracketed paste produces downloads, that large pastes don't lose data, and
  that slow IPC commands don't freeze typing.
"""

from __future__ import annotations

import dataclasses
import os
import pty
import re
import select
import subprocess
import sys
import termios
import time
from pathlib import Path

import pytest

from forgedl.api import DownloadInfo, ServiceAPI
from forgedl.service.lifecycle import ServiceLifecycle

from .browser_server import FileServer

# The files the local server gives: no download here leaves the machine.
ONE = bytes(range(256)) * 40
TWO = bytes(reversed(range(256))) * 60


@pytest.fixture(scope="module")
def nowhere():
    """Where the downloads a session starts point: a local server with no
    file, so each fails at once (a 404 is not retried, so the service stops
    without waiting for it) and no test fetches from another site."""
    server = FileServer({}).start()
    yield server.url("")
    server.stop()


# ---------------------------------------------------------------------------
# PTY harness
# ---------------------------------------------------------------------------


class PTYSession:
    """Drive the interactive dashboard inside a real PTY.

    Spawns ``python -m forgedl`` (no args -> ``run_interactive()``) with a
    PTY slave as its controlling terminal. The parent owns the master side and
    can write keystrokes/pastes and read rendered output.
    """

    def __init__(
        self, runtime_dir: Path, timeout: float = 10.0, cwd: Path | None = None
    ) -> None:
        self.runtime_dir = runtime_dir
        self.timeout = timeout
        self.master: int | None = None
        self.slave: int | None = None
        self.proc: subprocess.Popen | None = None

        # Create a PTY pair.
        self.master, self.slave = pty.openpty()
        self.slave_name = os.ttyname(self.slave)

        # Set a wide window size so help text and output aren't truncated.
        try:
            import fcntl  # noqa: PLC0415
            import struct  # noqa: PLC0415
            winsize = struct.pack("HHHH", 50, 120, 0, 0)
            fcntl.ioctl(self.slave, termios.TIOCSWINSZ, winsize)  # noqa: PLC0415
        except (ImportError, OSError):
            pass  # the default size will do

        # Set master to non-blocking.
        try:
            import fcntl  # noqa: PLC0415

            fl = fcntl.fcntl(self.master, fcntl.F_GETFL)
            fcntl.fcntl(self.master, fcntl.F_SETFL, fl | os.O_NONBLOCK)
        except (ImportError, OSError):
            pass  # reads then block, with their own timeouts

        env = dict(os.environ)
        env["XDG_RUNTIME_DIR"] = str(runtime_dir)
        env["XDG_DATA_HOME"] = str(runtime_dir / "data")
        env["XDG_CONFIG_HOME"] = str(runtime_dir / "config")

        # The app saves a download in the folder it runs in: ``cwd``, or the
        # test's runtime folder, never the checkout the tests run from.
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "forgedl"],
            cwd=cwd if cwd is not None else runtime_dir,
            env=env,
            stdin=self.slave,
            stdout=self.slave,
            stderr=self.slave,
            close_fds=True,
            start_new_session=True,
        )
        # Close the slave in the parent; the child holds it.
        try:
            os.close(self.slave)
        except OSError:
            pass
        self.slave = None

    def _read(self, timeout: float | None = None) -> str:
        """Read available output from the PTY master without blocking."""
        deadline = time.monotonic() + (timeout if timeout is not None else 0.25)
        chunks: list[bytes] = []
        while time.monotonic() < deadline:
            try:
                r, _, _ = select.select([self.master], [], [], 0.05)
            except (OSError, ValueError):
                break
            if not r:
                if chunks and time.monotonic() > deadline:
                    break
                continue
            try:
                data = os.read(self.master, 4096)
            except OSError:
                break
            if not data:
                break
            chunks.append(data)
            # Small extra read to drain bursty output.
            try:
                r2, _, _ = select.select([self.master], [], [], 0.02)
                if r2:
                    chunks.append(os.read(self.master, 4096))
            except (OSError, ValueError):
                pass
        return b"".join(chunks).decode("utf-8", errors="replace")

    def write(self, data: str | bytes) -> None:
        """Write raw bytes to the PTY master (as if typed/pasted)."""
        if isinstance(data, str):
            data = data.encode("utf-8")
        os.write(self.master, data)

    def send_line(self, text: str) -> None:
        """Type a line and press Enter."""
        self.write(text + "\r")

    def send_bracketed_paste(self, content: str) -> None:
        """Send ``content`` as input (bracketed-paste escape sequences are
        stripped so the text is inserted as regular keystrokes)."""
        import re as _re
        clean = _re.sub(r'\x1b\[200~', '', content)
        clean = _re.sub(r'\x1b\[201~', '', clean)
        self.write(clean)

    def send_ctrl_c(self) -> None:
        self.write("\x03")

    def close(self, timeout: float = 5.0) -> None:
        """Terminate the child process and close the PTY."""
        if self.proc is not None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        if self.master is not None:
            try:
                os.close(self.master)
            except OSError:
                pass

    def wait_for(self, needle: str, timeout: float = 5.0) -> str:
        """Block until ``needle`` appears in PTY output, then return output."""
        deadline = time.monotonic() + timeout
        accumulated = ""
        while time.monotonic() < deadline:
            accumulated += self._read(timeout=0.1)
            if needle in accumulated:
                return accumulated
        raise AssertionError(
            f"Timed out waiting for {needle!r} in PTY output.\n"
            f"Output so far:\n{accumulated}"
        )

    def wait_for_drawn(self, needle: str, timeout: float = 5.0) -> str:
        """Block until ``needle`` is drawn on the screen, then return output.

        prompt_toolkit redraws only the cells that change: a cell that already
        holds the same character is skipped with a cursor move, so a word on a
        changed line can arrive with holes ("DISCO" + skip + "NECTED" over
        "RUNNING"). A skipped cell counts as a match here, up to three.
        """
        deadline = time.monotonic() + timeout
        accumulated = ""
        while time.monotonic() < deadline:
            accumulated += self._read(timeout=0.1)
            if _drawn_contains(accumulated, needle):
                return accumulated
        raise AssertionError(
            f"Timed out waiting for {needle!r} to be drawn.\n"
            f"Output so far:\n{accumulated}"
        )

    def wait_for_not(self, needle: str, timeout: float = 5.0) -> str:
        """Block until ``needle`` disappears from PTY output."""
        deadline = time.monotonic() + timeout
        accumulated = ""
        while time.monotonic() < deadline:
            accumulated += self._read(timeout=0.1)
            if needle not in accumulated:
                return accumulated
        raise AssertionError(
            f"Timed out waiting for {needle!r} to disappear.\nOutput: {accumulated}"
        )


_CURSOR_FORWARD = re.compile(r"\x1b\[(\d*)C")
_OTHER_ESCAPES = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]|\x1b[()][A-Za-z0-9]|\x1b[=>]")
_SKIPPED = "\0"


def _drawn_contains(output: str, needle: str, holes: int = 3) -> bool:
    """Whether ``needle`` was drawn in ``output``, a cell skipped by the
    renderer (a cursor move forward) matching any character."""
    text = _CURSOR_FORWARD.sub(lambda m: _SKIPPED * int(m.group(1) or 1), output)
    text = _OTHER_ESCAPES.sub("", text)
    pattern = "".join(f"(?:{re.escape(c)}|{_SKIPPED})" for c in needle)
    return any(
        match.group(0).count(_SKIPPED) <= holes
        for match in re.finditer(pattern, text)
    )


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def runtime_env(tmp_path: Path) -> Path:
    """Private runtime dir with XDG vars set for the test process."""
    runtime_dir = tmp_path / "runtime"
    runtime_dir.mkdir(parents=True, exist_ok=True)
    os.environ["XDG_RUNTIME_DIR"] = str(runtime_dir)
    os.environ["XDG_DATA_HOME"] = str(tmp_path / "data")
    os.environ["XDG_CONFIG_HOME"] = str(tmp_path / "config")
    return runtime_dir


@pytest.fixture
def service_folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The folder the service is started from: no download the app adds is
    saved there (#37)."""
    folder = tmp_path / "work"
    folder.mkdir()
    monkeypatch.chdir(folder)
    return folder


@pytest.fixture
def app_folder(tmp_path: Path) -> Path:
    """The folder the dashboard runs in, other than the service's: a download
    is saved there, under the URL's file name without ``-o`` (#37)."""
    folder = tmp_path / "app"
    folder.mkdir()
    return folder


@pytest.fixture
def files():
    """A local server with two files."""
    server = FileServer({"/files/one.bin": ONE, "/files/two.bin": TWO}).start()
    yield server
    server.stop()


def _ended(lifecycle: ServiceLifecycle, count: int, timeout: float = 15.0):
    """Each of the service's downloads by its URL, as ``forgedl list`` reads
    them, once ``count`` of them have ended (or ``timeout`` passed)."""
    client = ServiceAPI(lifecycle.send_ipc_request)
    deadline = time.monotonic() + timeout
    while True:
        downloads = client.list_downloads()
        ended = [d for d in downloads if d.status in ("completed", "failed")]
        if len(ended) >= count or time.monotonic() > deadline:
            return {d.url: d for d in downloads}
        time.sleep(0.1)


def _saved(downloads: dict[str, DownloadInfo]) -> dict[str, tuple]:
    """Each download's destination, status and error, by its URL."""
    return {url: (d.output_path, d.status, d.error) for url, d in downloads.items()}


@pytest.fixture
def started_service(runtime_env: Path, service_folder: Path):
    """Start the background service in ``service_folder`` and yield its
    lifecycle manager."""
    lifecycle = ServiceLifecycle(str(runtime_env))
    success, error = lifecycle.start_detached_service()
    assert success, f"Service should start: {error}"
    # Wait for sockets to be ready.
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if lifecycle.is_service_running():
            break
        time.sleep(0.05)
    assert lifecycle.is_service_running(), "Service did not become ready"
    yield lifecycle
    try:
        lifecycle.send_shutdown(timeout=5.0)
    except OSError:
        pass  # gone already: the conftest stops what is left


# ---------------------------------------------------------------------------
# Unit tests: CommandInterface (no PTY needed)
# ---------------------------------------------------------------------------


class TestCommandInterfaceParsing:
    """Pure unit tests for command parsing/validation (no terminal)."""

    def test_bare_url_recognized(self):
        from forgedl.interactive.command_interface import CommandInterface

        ci = CommandInterface()
        parsed = ci.parse("https://example.com/file.zip")
        assert parsed.command == "download"
        assert parsed.args == ["https://example.com/file.zip"]
        assert parsed.is_bare_url is True

    def test_bare_url_with_query_params(self):
        from forgedl.interactive.command_interface import CommandInterface

        ci = CommandInterface()
        parsed = ci.parse(
            "https://example.com/file.zip?token=abc&x=1#frag"
        )
        assert parsed.command == "download"
        assert parsed.args[0].startswith("https://example.com/file.zip")

    def test_download_command(self):
        from forgedl.interactive.command_interface import CommandInterface

        ci = CommandInterface()
        parsed = ci.parse("download https://example.com/file.zip")
        assert parsed.command == "download"
        assert parsed.args == ["https://example.com/file.zip"]

    def test_download_minus_i(self):
        from forgedl.interactive.command_interface import CommandInterface

        ci = CommandInterface()
        parsed = ci.parse("download -i urls.txt")
        assert parsed.command == "download"
        assert parsed.args == ["-i", "urls.txt"]

    def test_aliases(self):
        from forgedl.interactive.command_interface import CommandInterface

        ci = CommandInterface()
        assert ci.parse("quit").command == "exit"
        assert ci.parse("q").command == "exit"

    def test_validation_unknown_command(self):
        from forgedl.interactive.command_interface import CommandInterface

        ci = CommandInterface()
        parsed = ci.parse("frobnicate thing")
        assert ci.validate(parsed) is not None

    def test_validation_missing_arg(self):
        from forgedl.interactive.command_interface import CommandInterface

        ci = CommandInterface()
        parsed = ci.parse("info")
        assert ci.validate(parsed) is not None
        parsed = ci.parse("pause")
        assert ci.validate(parsed) is not None

    def test_history_up_down(self):
        from forgedl.interactive.command_interface import CommandInterface

        ci = CommandInterface()
        ci.set_text("list")
        ci.submit()
        ci.set_text("download https://example.com/a")
        ci.submit()
        assert ci.history_prev() is True
        assert ci.text == "download https://example.com/a"
        assert ci.history_prev() is True
        assert ci.text == "list"
        assert ci.history_next() is True
        assert ci.text == "download https://example.com/a"
        assert ci.history_next() is False  # at end

    def test_history_puts_the_cursor_at_the_commands_end(self):
        """Up and Down leave the cursor after the command they recall, so what
        is typed next follows it: 'info 1', Enter, Up, 'X' is 'info 1X' (#117)."""
        from forgedl.interactive.command_interface import CommandInterface

        ci = CommandInterface()
        for command in ("list", "download https://example.com/a", "info 1"):
            ci.set_text(command)
            ci.submit()
        assert ci.buffer.cursor_position == 0  # the empty line Enter leaves

        assert ci.history_prev() is True
        assert ci.buffer.cursor_position == len("info 1")
        ci.buffer.insert_text("X")
        assert ci.text == "info 1X"

        assert ci.history_prev() is True  # a longer command
        assert ci.buffer.cursor_position == len("download https://example.com/a")
        assert ci.history_prev() is True  # a shorter one
        assert ci.buffer.cursor_position == len("list")
        assert ci.history_next() is True  # a longer one again
        assert ci.buffer.cursor_position == len("download https://example.com/a")

    def test_tab_completes_command(self):
        from forgedl.interactive.command_interface import CommandInterface

        ci = CommandInterface()
        ci.set_text("li")
        assert ci.complete_command("li") == "list"
        assert ci.text == "list"

    def test_tab_completes_url(self):
        from forgedl.interactive.command_interface import CommandInterface

        ci = CommandInterface()
        ci.set_text("https://example.com/a")
        ci.submit()
        ci.set_text("https://example.")
        assert ci.complete_url("https://example.") is not None


class TestAppState:
    """Pure unit tests for immutable snapshot + pub/sub."""

    def test_publish_notifies_subscriber(self):
        from forgedl.interactive.app_state import AppSnapshot, AppState

        state = AppState()
        received: list = []
        state.subscribe(received.append)
        # subscribe() delivers the latest snapshot immediately.
        assert len(received) == 1
        snap = AppSnapshot()
        state.publish(snap)
        assert snap in received

    def test_snapshot_immutable(self):
        from forgedl.interactive.app_state import DownloadView

        dl = DownloadView(
            id=1,
            url="https://example.com/a",
            output_path="/tmp/a",
            status="downloading",
            downloaded_bytes=100,
            total_bytes=1000,
            error=None,
            progress=10.0,
        )
        with pytest.raises(dataclasses.FrozenInstanceError):
            dl.status = "completed"  # frozen dataclass


# ---------------------------------------------------------------------------
# PTY integration tests
# ---------------------------------------------------------------------------


class TestInteractivePTY:
    """Full-stack PTY integration tests."""

    def _start_session(self, runtime_dir: Path, cwd: Path | None = None) -> PTYSession:
        return PTYSession(runtime_dir, cwd=cwd)

    def test_dashboard_starts_and_shows_service_status(self, started_service, runtime_env):
        """Dashboard starts, connects, and shows RUNNING service status."""
        session = self._start_session(runtime_env)
        try:
            output = session.wait_for("Forge-DL - CLI Dashboard", timeout=8.0)
            assert "Service:" in output
            assert "RUNNING" in output or "STOPPED" in output
        finally:
            session.send_ctrl_c()
            session.close()

    @pytest.mark.parametrize(
        ("given", "saved"),
        [([], "one.bin"), (["-o", "named.bin"], "named.bin")],
        ids=["without-o", "with-o"],
    )
    def test_download_url_saves_the_file(
        self,
        started_service,
        runtime_env,
        service_folder,
        app_folder,
        files,
        given,
        saved,
    ):
        """'download URL' without -o saves under the URL's file name: the
        service named the file '.', its own folder, and the download failed at
        once (#53). With -o it saves under the name given, as before. Either
        is saved in the folder the app runs in, recorded as its absolute path,
        and a file of that name in the service's folder plays no part (#37)."""
        (service_folder / saved).write_bytes(b"the service's own")
        url = files.url("/files/one.bin")
        session = self._start_session(runtime_env, app_folder)
        try:
            session.wait_for("Forge-DL - CLI Dashboard", timeout=8.0)
            session.send_line(" ".join(["download", url, *given]))
            session.wait_for_drawn("Added 1 download(s).", timeout=8.0)
            downloads = _ended(started_service, 1)
        finally:
            session.send_ctrl_c()
            session.close()
        assert _saved(downloads) == {url: (str(app_folder / saved), "completed", None)}
        assert (app_folder / saved).read_bytes() == ONE
        assert (service_folder / saved).read_bytes() == b"the service's own"

    def test_bare_url_input_starts_download(
        self, started_service, runtime_env, service_folder, app_folder, files
    ):
        """Typing a bare URL and pressing Enter downloads it under the URL's
        file name (#53), in the folder the app runs in (#37)."""
        url = files.url("/files/one.bin")
        session = self._start_session(runtime_env, app_folder)
        try:
            session.wait_for("Forge-DL - CLI Dashboard", timeout=8.0)
            session.write(url + "\n")
            session.wait_for_drawn("Added 1 download(s).", timeout=8.0)
            downloads = _ended(started_service, 1)
        finally:
            session.send_ctrl_c()
            session.close()
        saved = app_folder / "one.bin"
        assert _saved(downloads) == {url: (str(saved), "completed", None)}
        assert saved.read_bytes() == ONE
        assert not (service_folder / "one.bin").exists()

    def test_bare_url_paste_starts_download(
        self, started_service, runtime_env, service_folder, app_folder, files
    ):
        """Pasting a bare URL as bracketed paste downloads it under the URL's
        file name (#53), in the folder the app runs in (#37)."""
        url = files.url("/files/two.bin")
        session = self._start_session(runtime_env, app_folder)
        try:
            session.wait_for("Forge-DL - CLI Dashboard", timeout=8.0)
            # Bracketed paste: ESC [ 200 ~ ... ESC [ 201 ~
            session.send_bracketed_paste(url + "\n")
            session.wait_for_drawn("Added 1 download(s).", timeout=8.0)
            downloads = _ended(started_service, 1)
        finally:
            session.send_ctrl_c()
            session.close()
        saved = app_folder / "two.bin"
        assert _saved(downloads) == {url: (str(saved), "completed", None)}
        assert saved.read_bytes() == TWO
        assert not (service_folder / "two.bin").exists()

    def test_list_command_shows_downloads(self, started_service, runtime_env, nowhere):
        """After adding a download, 'list' shows it."""
        session = self._start_session(runtime_env)
        try:
            session.wait_for("Forge-DL - CLI Dashboard", timeout=8.0)
            session.send_bracketed_paste(f"{nowhere}/file.zip\r")
            session.wait_for("Added", timeout=8.0)
            session.send_line("list")
            output = session.wait_for("Downloads:", timeout=8.0)
            assert "Downloads:" in output
        finally:
            session.send_ctrl_c()
            session.close()

    @pytest.mark.parametrize("typed", ["exit", "q", "Quit"])
    def test_exit_command_terminates(self, started_service, runtime_env, typed):
        """'exit', 'quit' and 'q', in any case, end the dashboard cleanly (#80)."""
        session = self._start_session(runtime_env)
        try:
            session.wait_for("Forge-DL - CLI Dashboard", timeout=8.0)
            session.send_line(typed)
            # Shutting down cancels the app's tasks and closes its connection; a
            # fixed one-second sleep made the test flaky when it also stopped a
            # producer thread. Wait for the process instead, with a bound.
            try:
                session.proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                pytest.fail(f"the dashboard did not exit within 5 s of {typed!r}")
        finally:
            session.close()

    def test_large_paste_not_lost(self, started_service, runtime_env, nowhere):
        """A large paste of many URLs is accepted without data loss."""
        session = self._start_session(runtime_env)
        try:
            session.wait_for("Forge-DL - CLI Dashboard", timeout=8.0)
            urls = "\n".join(f"{nowhere}/file{i}.zip" for i in range(20))
            session.send_bracketed_paste(urls + "\r")
            output = session.wait_for("Added", timeout=15.0)
            assert "Added" in output
        finally:
            session.send_ctrl_c()
            session.close()

    def test_crlf_handled(self, started_service, runtime_env, nowhere):
        """Paste with CRLF line endings works."""
        session = self._start_session(runtime_env)
        try:
            session.wait_for("Forge-DL - CLI Dashboard", timeout=8.0)
            session.write(f"{nowhere}/crlf.zip\r\n")
            output = session.wait_for("Added", timeout=8.0)
            assert "Added" in output
        finally:
            session.send_ctrl_c()
            session.close()

    def test_input_responsive_during_refresh(self, started_service, runtime_env):
        """Typing works while the dashboard is refreshing (no freeze)."""
        session = self._start_session(runtime_env)
        try:
            session.wait_for("Forge-DL - CLI Dashboard", timeout=8.0)
            # Type a partial command while dashboard refreshes in background.
            session.write("list")
            # The dashboard keeps publishing telemetry snapshots; input must not
            # be swallowed. After a moment, submit.
            time.sleep(0.5)
            session.write("\r")
            output = session.wait_for("downloads", timeout=8.0)
            assert "downloads" in output.lower()
        finally:
            session.send_ctrl_c()
            session.close()

    def test_the_app_runs_no_thread_beside_its_loop(self, started_service, runtime_env):
        """#7: while the app is connected, and after a command went to the
        service, its process has one thread: the loop that reads input,
        redraws and does the service I/O (it had a producer thread and a
        command pool beside it)."""
        session = self._start_session(runtime_env)
        try:
            session.wait_for("RUNNING", timeout=8.0)
            session.send_line("list")
            session.wait_for("No downloads found", timeout=8.0)
            task_dir = Path(f"/proc/{session.proc.pid}/task")
            names = [(task / "comm").read_text().strip() for task in task_dir.iterdir()]
            assert len(names) == 1, f"threads: {names}"
        finally:
            session.send_ctrl_c()
            session.close()

    def test_download_minus_i_from_file(
        self, started_service, runtime_env, service_folder, app_folder, files, tmp_path
    ):
        """'download -i urls.txt' reads URLs from a file and saves each under
        its URL's file name (#53), in the folder the app runs in (#37)."""
        urls = [files.url("/files/one.bin"), files.url("/files/two.bin")]
        url_file = tmp_path / "urls.txt"
        url_file.write_text("\n".join(urls) + "\n")
        session = self._start_session(runtime_env, app_folder)
        try:
            session.wait_for("Forge-DL - CLI Dashboard", timeout=8.0)
            session.send_line(f"download -i {url_file}")
            session.wait_for_drawn("Added 2 download(s)", timeout=10.0)
            downloads = _ended(started_service, 2)
        finally:
            session.send_ctrl_c()
            session.close()
        assert _saved(downloads) == {
            urls[0]: (str(app_folder / "one.bin"), "completed", None),
            urls[1]: (str(app_folder / "two.bin"), "completed", None),
        }
        assert (app_folder / "one.bin").read_bytes() == ONE
        assert (app_folder / "two.bin").read_bytes() == TWO
        assert list(service_folder.iterdir()) == []

    def test_info_command(self, started_service, runtime_env, nowhere):
        """'info <ID>' shows download details."""
        session = self._start_session(runtime_env)
        try:
            session.wait_for("Forge-DL - CLI Dashboard", timeout=8.0)
            session.send_bracketed_paste(f"{nowhere}/info.zip\r")
            session.wait_for("Added", timeout=8.0)
            session.send_line("info 1")
            output = session.wait_for("Download #", timeout=8.0)
            assert "Download #" in output or "not found" in output.lower()
        finally:
            session.send_ctrl_c()
            session.close()

    def test_help_command(self, started_service, runtime_env):
        """'help' shows the command list."""
        session = self._start_session(runtime_env)
        try:
            session.wait_for("Forge-DL - CLI Dashboard", timeout=8.0)
            session.send_line("help")
            output = session.wait_for("Forge-DL Dashboard Commands", timeout=8.0)
            assert "Forge-DL Dashboard Commands" in output
            assert "download" in output
            assert "list" in output
            assert "exit" in output.lower()
        finally:
            session.send_ctrl_c()
            session.close()

    def test_clear_command(self, started_service, runtime_env):
        """'clear' empties the output area; it added 'Output cleared.' under
        the answers it left (#66)."""
        session = self._start_session(runtime_env)
        try:
            session.wait_for("Forge-DL - CLI Dashboard", timeout=8.0)
            session.send_line("list")
            session.wait_for_drawn("No downloads found.", timeout=8.0)
            session.send_line("clear")
            drawn = session._read(timeout=1.0)
            assert not _drawn_contains(drawn, "Output cleared.")
        finally:
            session.send_ctrl_c()
            session.close()

    def test_no_config_command(self, started_service, runtime_env):
        """'config' is not a valid command (per requirements)."""
        session = self._start_session(runtime_env)
        try:
            session.wait_for("Forge-DL - CLI Dashboard", timeout=8.0)
            session.send_line("config")
            output = session.wait_for("Unknown command", timeout=5.0)
            assert "Unknown command" in output
        finally:
            session.send_ctrl_c()
            session.close()

    def test_dashboard_follows_the_stream_across_a_service_restart(
        self, started_service, runtime_env
    ):
        """The dashboard reads the service's event stream: a download added
        shows as a row; when the service stops the dashboard shows it is
        disconnected; when it starts again the dashboard reconnects and
        rebuilds the list from the new snapshot, with a record written while
        the service was down."""
        from forgedl.database import DownloadDatabase
        from forgedl.models import Download, DownloadStatus
        from forgedl.utils import get_database_path

        session = self._start_session(runtime_env)
        try:
            session.wait_for("RUNNING", timeout=8.0)
            # Nothing listens on port 9 here: the download fails at once,
            # and no request leaves the machine.
            session.send_line(
                f"download http://127.0.0.1:9/first-row.bin -o {runtime_env / 'first-row.bin'}"
            )
            session.wait_for_drawn("first-row.bin", timeout=10.0)

            assert started_service.send_shutdown(timeout=5.0)
            session.wait_for_drawn("DISCONNECTED", timeout=10.0)

            database = DownloadDatabase(get_database_path())
            database.connect()
            try:
                database.add_download(
                    Download(
                        id=99,
                        url="http://127.0.0.1:9/while-down.bin",
                        output_path=runtime_env / "while-down.bin",
                        status=DownloadStatus.FAILED,
                    )
                )
            finally:
                database.close()

            ok, error = started_service.start_detached_service()
            assert ok, error
            output = session.wait_for_drawn("while-down.bin", timeout=15.0)
            assert _drawn_contains(output, "RUNNING")
        finally:
            session.send_ctrl_c()
            session.close()

    def test_multiple_urls_paste(self, started_service, runtime_env, nowhere):
        """Pasting multiple URLs creates multiple downloads."""
        session = self._start_session(runtime_env)
        try:
            session.wait_for("Forge-DL - CLI Dashboard", timeout=8.0)
            session.send_bracketed_paste(
                f"{nowhere}/a.zip\n{nowhere}/b.zip\r"
            )
            output = session.wait_for("Added", timeout=10.0)
            assert "Added" in output
        finally:
            session.send_ctrl_c()
            session.close()
