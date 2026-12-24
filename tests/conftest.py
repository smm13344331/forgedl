"""Shared pytest configuration for Forge-DL tests.

The service and the CLI must resolve exactly one canonical database location
(``utils.get_database_path``). The previous attempt to keep services "isolated"
by pointing them at ``runtime_dir/downloads.db`` broke that invariant and is the
cause of the post-restart records-disappeared regression.

This fixture restores a single canonical database location by isolating the
environment variables that drive it. Every test runs against a private,
temporarily-created data directory, so the suite never creates, reads from, or
otherwise touches the user's production database.

Every service a test starts is stopped when the test ends, also when its start
failed, and the run fails if a service still runs when the session ends (see
``stop_test_services`` and ``pytest_sessionfinish``).
"""

import os
import signal
import time
import uuid
from pathlib import Path

import pytest

# Every process a test starts inherits this variable, so the services a test
# started, directly or through the CLI or the dashboard, are found by it in
# /proc/<pid>/environ: "<run>:<test number>".
SERVICE_MARK_VAR = "FORGEDL_TEST_SERVICE_MARK"
_RUN_MARK = uuid.uuid4().hex
_test_count = 0

# Seconds a service has to exit after SIGTERM before it gets SIGKILL.
_STOP_GRACE = 5.0


def _is_service(argv: list[bytes]) -> bool:
    """Return True for the argv of ``python -m forgedl.service``."""
    return any(
        arg == b"-m" and nxt == b"forgedl.service"
        for arg, nxt in zip(argv, argv[1:], strict=False)
    )


def is_running(pid: int) -> bool:
    """Return True if pid is a live process (not gone and not a zombie)."""
    try:
        stat_line = Path(f"/proc/{pid}/stat").read_text()
    except OSError:
        return False
    # The state follows the command name, which is in parentheses.
    return stat_line.rpartition(")")[2].split()[0] != "Z"


def marked_services(mark: str, prefix: bool = False) -> list[int]:
    """Pids of the live forgedl services whose environment carries mark.

    With prefix, every mark that starts with mark matches. Reads /proc, so it
    finds nothing where there is none.
    """
    wanted = f"{SERVICE_MARK_VAR}={mark}".encode()
    proc = Path("/proc")
    if not proc.is_dir():
        return []
    pids = []
    for entry in proc.iterdir():
        if not entry.name.isdigit():
            continue
        try:
            argv = (entry / "cmdline").read_bytes().split(b"\0")
            if not _is_service(argv):
                continue
            environ = (entry / "environ").read_bytes().split(b"\0")
        except OSError:
            continue
        if any(
            item.startswith(wanted) if prefix else item == wanted for item in environ
        ):
            pid = int(entry.name)
            if is_running(pid):
                pids.append(pid)
    return pids


def stop_services(pids: list[int]) -> list[int]:
    """Stop the given service pids: SIGTERM, then SIGKILL after a grace time.

    Returns the pids that were still running and were stopped.
    """
    stopped = [pid for pid in pids if is_running(pid)]
    for pid in stopped:
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
    deadline = time.monotonic() + _STOP_GRACE
    alive = list(stopped)
    while alive and time.monotonic() < deadline:
        time.sleep(0.05)
        alive = [pid for pid in alive if is_running(pid)]
    for pid in alive:
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    return stopped


@pytest.fixture(autouse=True)
def stop_test_services(monkeypatch):
    """Stop every service this test started when it ends, however it ended.

    The test's processes inherit a mark of their own; at teardown each live
    service that carries it is stopped by its pid. Nothing is matched by name
    alone, so no service outside this run is touched.
    """
    global _test_count
    _test_count += 1
    mark = f"{_RUN_MARK}:{_test_count}"
    monkeypatch.setenv(SERVICE_MARK_VAR, mark)
    yield mark
    stop_services(marked_services(mark))


def pytest_configure(config):
    """Mark the whole run, so a service started outside a test is found too."""
    os.environ[SERVICE_MARK_VAR] = f"{_RUN_MARK}:session"


def pytest_sessionfinish(session, exitstatus):
    """Fail the run if a service started by its tests still runs."""
    left = stop_services(marked_services(f"{_RUN_MARK}:", prefix=True))
    if not left:
        return
    reporter = session.config.pluginmanager.get_plugin("terminalreporter")
    message = (
        f"{len(left)} forgedl.service process(es) started by the tests outlived "
        f"them (pids {', '.join(map(str, left))}); they were stopped."
    )
    if reporter is not None:
        reporter.write_line(message, red=True, bold=True)
    session.exitstatus = pytest.ExitCode.TESTS_FAILED


@pytest.fixture(autouse=True)
def isolate_forgedl_environment(tmp_path, monkeypatch):
    """Redirect Forge-DL's canonical data/runtime/config paths to a sandbox.

    ``XDG_DATA_HOME`` is the sole variable that ``utils.get_database_path`` uses to
    resolve ``<XDG_DATA_HOME>/forgedl/downloads.db``, so isolating it keeps the
    service and CLI on the same private database without diverging their path
    logic. The data directory is private and per-session, so nothing the service
    does during a test can leak into the production database.
    """
    # Point the canonical XDG directories at a private, per-session sandbox. The
    # directories need not exist here: Forge-DL creates them on demand, and the
    # service only opens the database once it actually starts.
    data_dir = tmp_path / "data"
    runtime_dir = tmp_path / "runtime"

    # Private, absolute data dir -> private canonical database.
    monkeypatch.setenv("XDG_DATA_HOME", str(data_dir))
    # Private runtime dir for IPC sockets / singleton / db coordination locks.
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(runtime_dir))
    # Private config dir so config-dependent tests stay isolated too.
    monkeypatch.setenv("XDG_CONFIG_HOME", str(runtime_dir))
    # Private state dir: the service's log file (forgedl.logs) goes there,
    # never into the user's own.
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))

    yield {
        "data_dir": runtime_dir,
        "runtime_dir": runtime_dir,
    }
