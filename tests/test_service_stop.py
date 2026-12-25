"""Stopping the service while a download runs (#39).

``service stop --timeout`` goes to the service: it waits that long for its
running downloads to finish, then pauses the rest and exits, and the CLI waits
that long and a grace more for it to go. The end-to-end tests run the real
service as its own process, with the real downloader, against a local server
that sends the file slowly, and use the commands as a user does.
"""

from __future__ import annotations

import asyncio
import threading
import time

import pytest
from typer.testing import CliRunner

import forgedl.cli as cli
from forgedl import api
from forgedl.service.__main__ import ServiceHandler, Shutdown
from forgedl.service.download_handler import DownloadService, StopDeadline
from forgedl.service.lifecycle import (
    SHUTDOWN_REPLY_TIMEOUT,
    SHUTDOWN_TIMEOUT,
    ServiceLifecycle,
)

from .browser_server import FileServer

# 2 MiB at 128 KiB a second: 16 seconds on its one connection (a file of 4 MiB
# or less is one chunk), so it still runs when restart's 10 s wait ends.
DATA = bytes(i % 251 for i in range(2 * 1024 * 1024))
RATE = 128 * 1024


# -- the request and the service's wait -------------------------------------
class TestTheShutdownRequest:
    def test_send_shutdown_sends_its_timeout(self, tmp_path, monkeypatch) -> None:
        lifecycle = ServiceLifecycle(str(tmp_path / "run"))
        sent = []

        def send(method, params, timeout=30.0):
            sent.append((method, params, timeout))
            return True, {"status": "shutdown_initiated"}, None

        monkeypatch.setattr(lifecycle, "is_service_running", lambda: True)
        monkeypatch.setattr(lifecycle, "send_ipc_request", send)

        assert lifecycle.send_shutdown(0)
        assert lifecycle.send_shutdown()
        assert sent == [
            ("SHUTDOWN", {"graceful": True, "timeout": 0}, SHUTDOWN_REPLY_TIMEOUT),
            (
                "SHUTDOWN",
                {"graceful": True, "timeout": SHUTDOWN_TIMEOUT},
                SHUTDOWN_REPLY_TIMEOUT,
            ),
        ]

    def test_the_request_gives_the_stop_its_timeout(self) -> None:
        shutdown = Shutdown()
        handler = ServiceHandler(None, shutdown)

        reply = handler.shutdown({"graceful": True, "timeout": 12})

        assert reply == {"status": "shutdown_initiated"}
        assert shutdown.event.is_set()
        assert 11.0 < shutdown.deadline.remaining() <= 12.0

    def test_a_later_ask_brings_the_deadline_closer_never_further(self) -> None:
        """#69: a stop with a shorter timeout, sent while an earlier one
        waits, ends the wait at its own timeout; a longer one changes
        nothing."""
        shutdown = Shutdown()
        handler = ServiceHandler(None, shutdown)
        handler.shutdown({"graceful": True, "timeout": 30})

        assert handler.shutdown({"graceful": True, "timeout": 60}) == {
            "status": "shutdown_initiated"
        }
        assert 29.0 < shutdown.deadline.remaining() <= 30.0
        handler.shutdown({"graceful": True, "timeout": 0})
        assert shutdown.deadline.remaining() == 0.0
        shutdown.request()  # a signal: SHUTDOWN_TIMEOUT
        assert shutdown.deadline.remaining() == 0.0

    def test_without_a_timeout_the_stop_waits_the_default(self) -> None:
        shutdown = Shutdown()

        ServiceHandler(None, shutdown).shutdown({"graceful": True})

        assert shutdown.event.is_set()
        assert SHUTDOWN_TIMEOUT == api.SHUTDOWN_TIMEOUT
        assert SHUTDOWN_TIMEOUT - 1 < shutdown.deadline.remaining() <= SHUTDOWN_TIMEOUT

    @pytest.mark.parametrize("timeout", [-1, "5", True, float("nan"), float("inf")])
    def test_a_bad_timeout_is_refused(self, timeout) -> None:
        shutdown = Shutdown()

        reply = ServiceHandler(None, shutdown).shutdown({"timeout": timeout})

        assert reply["error"]["code"] == 400
        assert not shutdown.event.is_set()


class TestTheServicesWait:
    async def test_it_ends_at_the_timeout_and_stops_the_rest(self, tmp_path) -> None:
        service = DownloadService(ServiceLifecycle(str(tmp_path / "run")))
        running = asyncio.create_task(asyncio.sleep(60))
        service.download_tasks[1] = running

        started = time.monotonic()
        await service.shutdown(timeout=0.3)
        waited = time.monotonic() - started

        assert 0.3 <= waited < 2.0
        assert running.cancelled()

    async def test_a_download_that_finishes_in_it_is_not_stopped(self, tmp_path) -> None:
        service = DownloadService(ServiceLifecycle(str(tmp_path / "run")))
        finishing = asyncio.create_task(asyncio.sleep(0.1))
        service.download_tasks[1] = finishing

        started = time.monotonic()
        await service.shutdown(timeout=10)

        assert time.monotonic() - started < 2.0
        assert finishing.done() and not finishing.cancelled()

    async def test_a_later_stop_ends_it_sooner(self, tmp_path) -> None:
        """#69: a ``stop -t 0`` that comes while a ``stop -t 30`` waits."""
        service = DownloadService(ServiceLifecycle(str(tmp_path / "run")))
        running = asyncio.create_task(asyncio.sleep(60))
        service.download_tasks[1] = running
        deadline = StopDeadline(30)
        asyncio.get_running_loop().call_later(0.3, deadline.advance, 0)

        started = time.monotonic()
        await service.shutdown(deadline=deadline)
        waited = time.monotonic() - started

        assert 0.3 <= waited < 2.0
        assert running.cancelled()

    async def test_health_says_it_is_stopping_while_it_waits(self, tmp_path) -> None:
        """#69: HEALTH in the wait is a stop's, with the seconds it has left,
        which a later stop brings closer."""
        service = DownloadService(ServiceLifecycle(str(tmp_path / "run")))
        running = asyncio.create_task(asyncio.sleep(60))
        service.download_tasks[1] = running
        before = service.health({})
        deadline = StopDeadline(30)
        stopping = asyncio.create_task(service.shutdown(deadline=deadline))
        await asyncio.sleep(0.05)

        waiting = service.health({})
        deadline.advance(1)
        sooner = service.health({})
        deadline.advance(0)
        await stopping

        assert before["running"] and not before["stopping"]
        assert before["stop_in"] is None
        assert not waiting["running"] and waiting["stopping"]
        assert waiting["active_downloads"] == 1
        assert 29.0 < waiting["stop_in"] <= 30.0
        assert 0.0 < sooner["stop_in"] <= 1.0
        assert running.cancelled()

    async def test_a_later_stop_never_makes_it_longer(self, tmp_path) -> None:
        service = DownloadService(ServiceLifecycle(str(tmp_path / "run")))
        running = asyncio.create_task(asyncio.sleep(60))
        service.download_tasks[1] = running
        deadline = StopDeadline(0.5)
        asyncio.get_running_loop().call_later(0.1, deadline.advance, 30)

        started = time.monotonic()
        await service.shutdown(deadline=deadline)
        waited = time.monotonic() - started

        assert 0.5 <= waited < 2.0
        assert running.cancelled()


# -- end to end ----------------------------------------------------------
@pytest.fixture
def slow_server():
    files = FileServer({"/slow.bin": DATA}, rate=RATE).start()
    yield files
    files.stop()


@pytest.fixture
def service():
    api.start_service(timeout=15)
    return api.ServiceAPI()


def _until(condition, what: str, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.05)
    raise AssertionError(f"not {what} after {timeout} s")


def _transfers(server: FileServer) -> list:
    """The requests for the file's bytes, past the range probe."""
    return [
        r
        for r in server.requests_for("/slow.bin")
        if r.method == "GET" and r.headers.get("Range") != "bytes=0-0"
    ]


def _run(*args: str):
    return CliRunner().invoke(cli.app, list(args))


def _start_download(server: FileServer, service: api.ServiceAPI, tmp_path) -> int:
    added = service.add(server.url("/slow.bin"), tmp_path / "slow.bin")
    _until(lambda: _transfers(server), "downloading")
    assert service.info(added.download_id).status == "downloading"
    return added.download_id


def _paused_then_resumed(server: FileServer, download_id: int, tmp_path) -> None:
    """The download is paused with the bytes it got, and ``forgedl resume``
    continues it from them on the running service."""
    shown = _run("info", str(download_id))
    paused = api.ServiceAPI().info(download_id)

    assert shown.exit_code == 0, shown.output
    assert "Status: paused" in shown.output
    assert paused.status == "paused"

    before = len(_transfers(server))
    server.rate = None  # the rest at full speed
    resumed = _run("resume", str(download_id))

    assert resumed.exit_code == 0, resumed.output
    _until(
        lambda: api.ServiceAPI().info(download_id).status == "completed",
        "completed",
    )
    assert (tmp_path / "slow.bin").read_bytes() == DATA
    again = _transfers(server)[before:]
    assert again, "the resume sent no request"
    first = again[0].headers.get("Range", "bytes=0-")
    start = int(first[len("bytes="):].partition("-")[0])
    assert start > 0, f"the resume started over: {first}"


def test_stop_with_its_defaults_pauses_a_running_download(
    slow_server, service, tmp_path
):
    download_id = _start_download(slow_server, service, tmp_path)

    started = time.monotonic()
    stopped = _run("service", "stop")
    took = time.monotonic() - started
    status = _run("service", "status")

    assert stopped.exit_code == 0, stopped.output
    assert stopped.output.strip() == "Service stopped successfully."
    # The service waited its whole default for the download, and the CLI
    # waited it out.
    assert took >= api.SHUTDOWN_TIMEOUT
    assert status.exit_code == 0, status.output
    assert "Service status: STOPPED" in status.output
    assert "UNRESPONSIVE" not in status.output

    started_again = _run("service", "start")
    assert started_again.exit_code == 0, started_again.output
    _paused_then_resumed(slow_server, download_id, tmp_path)


def test_restart_with_its_defaults_pauses_a_running_download(
    slow_server, service, tmp_path
):
    download_id = _start_download(slow_server, service, tmp_path)
    old_pid = service.health().pid

    started = time.monotonic()
    restarted = _run("service", "restart")
    took = time.monotonic() - started

    assert restarted.exit_code == 0, restarted.output
    assert restarted.output.splitlines() == [
        "Stopping existing service...",
        "Existing service stopped.",
        "Starting new service...",
        "Service restarted successfully.",
    ]
    assert took >= 10.0  # restart's default --timeout, waited out
    assert api.ServiceAPI().health().pid != old_pid

    _paused_then_resumed(slow_server, download_id, tmp_path)


def test_restart_with_no_wait_pauses_the_download_and_starts_a_service(
    slow_server, service, tmp_path
):
    """#69: ``restart -t 0`` stops the service at once and still starts the
    new one: the start has its own wait. The download may be paused before it
    kept a byte, so only its status is checked."""
    download_id = _start_download(slow_server, service, tmp_path)
    old_pid = service.health().pid

    started = time.monotonic()
    restarted = _run("service", "restart", "-t", "0")
    took = time.monotonic() - started

    assert restarted.exit_code == 0, restarted.output
    assert restarted.output.splitlines() == [
        "Stopping existing service...",
        "Existing service stopped.",
        "Starting new service...",
        "Service restarted successfully.",
    ]
    assert took < api.SHUTDOWN_TIMEOUT, took
    assert api.ServiceAPI().health().pid != old_pid
    assert api.ServiceAPI().info(download_id).status == "paused"


def test_stop_timeout_bounds_the_services_wait(slow_server, service, tmp_path):
    download_id = _start_download(slow_server, service, tmp_path)

    started = time.monotonic()
    stopped = _run("service", "stop", "--timeout", "1")
    took = time.monotonic() - started

    assert stopped.exit_code == 0, stopped.output
    assert 1.0 <= took < api.SHUTDOWN_TIMEOUT, took
    assert not api.is_running()

    _run("service", "start")
    assert api.ServiceAPI().info(download_id).status == "paused"


def test_a_stop_with_an_infinite_timeout_is_refused_and_says_why(service):
    """#69: as nan, before any request, so the service runs on untouched."""
    pid = service.health().pid

    stopped = _run("service", "stop", "--timeout", "inf")

    assert stopped.exit_code == 2, stopped.output
    assert "inf is not a number of seconds" in stopped.output
    assert service.health().pid == pid


def test_a_shorter_stop_sent_while_a_stop_waits_stops_the_service_now(
    slow_server, service, tmp_path
):
    """#69: ``service stop -t 0`` while ``service stop -t 30`` waits for a
    download: the service stops at once, and both commands succeed."""
    download_id = _start_download(slow_server, service, tmp_path)
    first: list = []
    waiting = threading.Thread(target=lambda: first.append(api.stop_service(30)))
    waiting.start()
    _until(lambda: not api.ServiceAPI().health().running, "stopping")

    started = time.monotonic()
    stopped = _run("service", "stop", "-t", "0")
    took = time.monotonic() - started
    waiting.join(timeout=5)

    assert stopped.exit_code == 0, stopped.output
    assert stopped.output.strip() == "Service stopped successfully."
    assert took < api.STOP_GRACE, took
    assert first == [True]
    assert not api.is_running()
    _run("service", "start")
    assert api.ServiceAPI().info(download_id).status == "paused"


def test_status_while_a_stop_waits_says_stopping(slow_server, service, tmp_path):
    """#69: ``service status`` while ``service stop -t 30`` waits for a
    download says the service is stopping, how long it waits and how to end
    the wait; it said ``UNRESPONSIVE`` and ``Service reports not running``."""
    _start_download(slow_server, service, tmp_path)
    first: list = []
    waiting = threading.Thread(target=lambda: first.append(api.stop_service(30)))
    waiting.start()
    _until(lambda: not api.ServiceAPI().health().running, "stopping")

    status = _run("service", "status")
    stopped = _run("service", "stop", "-t", "0")
    waiting.join(timeout=5)

    assert status.exit_code == 0, status.output
    assert "Service status: STOPPING" in status.output
    assert "Active downloads: 1" in status.output
    assert "up to " in status.output and " s more" in status.output
    assert "forgedl service stop -t 0" in status.output
    for wrong in ("UNRESPONSIVE", "stale", "IPC error", "not running"):
        assert wrong not in status.output, status.output
    assert stopped.exit_code == 0, stopped.output
    assert first == [True]
