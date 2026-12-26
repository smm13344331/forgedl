"""Stopping the service while a download runs (#39).

``service stop --timeout`` goes to the service: it waits that long for its
running downloads to finish, then pauses the rest and exits, and the CLI waits
that long and a grace more for it to go. The end-to-end tests run the real
service as its own process, with the real downloader, against a local server
that sends the file slowly, and use the commands as a user does.
"""

from __future__ import annotations

import asyncio
import gc
import os
import signal
import socket
import sys
import threading
import time
import warnings

import pytest
from rich.console import Console
from typer.testing import CliRunner

import forgedl.cli as cli
from forgedl import api
from forgedl.service.__main__ import ServiceHandler, Shutdown, run_service
from forgedl.service.download_handler import STOPPING, DownloadService, StopDeadline
from forgedl.service.framing import decode_header, decode_payload
from forgedl.service.lifecycle import (
    SHUTDOWN_REPLY_TIMEOUT,
    SHUTDOWN_TIMEOUT,
    ServiceLifecycle,
)

from .browser_server import FileServer
from .conftest import is_running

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

    async def test_it_starts_no_download_while_it_waits(self, tmp_path) -> None:
        """#69: a download added, resumed or retried in the wait ran on past
        it, since the stop waits only for the downloads running when it
        began; each request that would start one is refused."""
        service = DownloadService(ServiceLifecycle(str(tmp_path / "run")))
        running = asyncio.create_task(asyncio.sleep(60))
        service.download_tasks[1] = running
        deadline = StopDeadline(30)
        stopping = asyncio.create_task(service.shutdown(deadline=deadline))
        await asyncio.sleep(0.05)

        replies = [
            service.add_download({"url": "http://127.0.0.1/file.bin"}),
            service.resume_download({"download_id": 2}),
            service.retry_download({"download_id": 2}),
            service.bulk_resume_downloads({}),
            service.bulk_retry_downloads({}),
        ]
        tasks = dict(service.download_tasks)
        deadline.advance(0)
        await stopping

        assert [reply["error"]["code"] for reply in replies] == [503] * 5
        assert {reply["error"]["message"] for reply in replies} == {STOPPING}
        assert tasks == {1: running}

    async def test_its_subscribers_hear_that_it_is_stopping(self, tmp_path) -> None:
        """#104: the app's header said RUNNING in the wait. A subscriber gets
        a ``stopping`` event when the stop begins, and one that subscribes in
        the wait gets a snapshot that says so."""
        service = DownloadService(ServiceLifecycle(str(tmp_path / "run")))
        running = asyncio.create_task(asyncio.sleep(60))
        service.download_tasks[1] = running
        sent: dict[str, list[bytes]] = {"before": [], "in the wait": []}

        def sender(key: str):
            async def send(frame: bytes) -> None:
                sent[key].append(frame)

            return send

        service.stream.subscribe("before", sender("before"))
        deadline = StopDeadline(30)
        stopping = asyncio.create_task(service.shutdown(deadline=deadline))
        await asyncio.sleep(0.05)
        service.stream.subscribe("in the wait", sender("in the wait"))
        await asyncio.sleep(0.05)
        deadline.advance(0)
        await stopping

        def events(key: str) -> list[tuple[str, dict]]:
            payloads = (
                decode_payload(frame[8 : 8 + decode_header(frame)[0]])
                for frame in sent[key]
            )
            return [(p["type"], p["data"]) for p in payloads]

        assert events("before") == [
            ("snapshot", {"downloads": [], "stopping": False}),
            ("stopping", {}),
        ]
        assert events("in the wait") == [
            ("snapshot", {"downloads": [], "stopping": True})
        ]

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


# -- the connections at the stop --------------------------------------------
class _QuietService:
    """Stands in for the DownloadService: no stream, and a stop that takes
    ``turns`` turns of the loop, as one pausing downloads takes some."""

    stream = None

    def __init__(self, turns: int) -> None:
        self.turns = turns

    async def shutdown(self, timeout=None, deadline=None) -> dict:
        for _ in range(self.turns):
            await asyncio.sleep(0)
        return {"status": "shutdown_complete"}


@pytest.mark.parametrize("turns", [0, 1, 2, 3])
def test_a_stop_while_clients_connect_leaves_no_transport_open(tmp_path, turns):
    """#69: a stop that paused many downloads often ended the service with
    'Exception ignored in: <function _SelectorTransport.__del__>' and
    'TypeError: NoneType object is not iterable' (asyncio's Server._wakeup)
    in its log. Clients connect as the stop comes (``service stop`` and
    ``restart`` ask whether it still runs, again and again): a connection
    accepted just before the server closed got its transport after the
    close, half made, and its collection raised that (Python 3.13). The
    service runs as ``main`` runs it, on a loop of its own that it closes;
    no transport may be left for the collector."""
    lifecycle = ServiceLifecycle(str(tmp_path / "run"))
    shutdown = Shutdown()
    clients: list[socket.socket] = []

    async def serve_then_stop() -> None:
        service = asyncio.ensure_future(
            run_service(lifecycle, _QuietService(turns), shutdown)
        )
        path = lifecycle.get_socket_path()
        while not path.exists():
            await asyncio.sleep(0.01)
        for _ in range(8):
            client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            client.connect(str(path))
            clients.append(client)
        shutdown.request(0)
        await service

    unraisable: list = []
    hook = sys.unraisablehook
    sys.unraisablehook = unraisable.append
    try:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            loop = asyncio.new_event_loop()
            try:
                loop.run_until_complete(serve_then_stop())
                loop.run_until_complete(loop.shutdown_asyncgens())
            finally:
                loop.close()
            del loop
            gc.collect()
    finally:
        sys.unraisablehook = hook
        for client in clients:
            client.close()

    assert [str(u.exc_value) for u in unraisable] == []
    assert [str(w.message) for w in caught if "unclosed transport" in str(w.message)] == []
    assert not lifecycle.get_socket_path().exists()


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


def test_a_watch_a_stop_ends_says_the_download_is_paused(
    slow_server, service, tmp_path, monkeypatch
):
    """#90: ``forgedl download URL --watch``, then ``forgedl service stop -t 0``
    in another terminal. The watch said 'Lost the connection to the service.
    Downloads continue running in background.', though the stop paused the
    download and nothing ran. It says the download is paused, and how to go
    on with it."""
    monkeypatch.setattr(cli, "console", Console(width=200, color_system=None))
    stops = []

    def stop_from_another_terminal() -> None:
        _until(lambda: _transfers(slow_server), "downloading")
        time.sleep(0.5)  # the bar has some bytes
        stops.append(_run("service", "stop", "-t", "0"))

    other = threading.Thread(target=stop_from_another_terminal, daemon=True)
    other.start()
    watched = _run(
        "download", "-w", slow_server.url("/slow.bin"), "-o", str(tmp_path / "slow.bin")
    )
    other.join(timeout=30)

    assert stops and stops[0].exit_code == 0, stops
    assert watched.exit_code == 0, watched.output
    assert "continue running" not in watched.output
    lost = watched.output.split("Lost the connection to the service.")[1]
    assert " ".join(lost.split()).startswith(
        "Paused, not running: ID 1. forgedl resume <ID> continues one once a "
        "service runs again."
    ), watched.output
    assert not api.is_running()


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
    assert took < 2.0, took
    assert first == [True]
    assert not api.is_running()
    _run("service", "start")
    assert api.ServiceAPI().info(download_id).status == "paused"


def test_a_restart_that_pauses_many_downloads_logs_no_error(
    slow_server, service, tmp_path
):
    """#69: nine slow downloads, then ``service restart -t 1``: the old
    service's output in ``service.log`` (the runtime folder's) often ended
    with 'Exception ignored in: <function _SelectorTransport.__del__>' and
    a TypeError, from connections the restart's polling opened."""
    log = api.get_lifecycle().runtime_dir / "service.log"
    ids = [
        service.add(slow_server.url("/slow.bin"), tmp_path / f"slow{n}.bin").download_id
        for n in range(9)
    ]
    _until(
        lambda: all(service.info(i).status == "downloading" for i in ids),
        "downloading",
    )
    before = log.stat().st_size

    restarted = _run("service", "restart", "-t", "1")

    assert restarted.exit_code == 0, restarted.output
    with log.open("rb") as file:
        file.seek(before)
        written = file.read().decode(errors="replace")
    for wrong in ("Exception ignored", "Traceback", "TypeError"):
        assert wrong not in written, written
    assert {service.info(i).status for i in ids} == {"paused"}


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


def test_a_download_sent_while_a_stop_waits_is_refused(slow_server, service, tmp_path):
    """#69: a download added or resumed while ``service stop -t 30`` waited for
    a short one was accepted and ran, and ``service status`` counted it, but
    the stop waited only for the downloads running when it began: once the
    short one ended the service exited under it, 'Task was destroyed but it
    is pending!' in its log, the record left downloading. A stopping service
    starts no download, and the stop ends when the short one does."""
    log = api.get_lifecycle().runtime_dir / "service.log"
    slow_server.files["/short.bin"] = DATA[: 3 * RATE]  # 3 s
    paused = _start_download(slow_server, service, tmp_path)
    service.pause(paused)
    short = service.add(slow_server.url("/short.bin"), tmp_path / "short.bin")
    _until(lambda: service.info(short.download_id).status == "downloading", "short")
    before = log.stat().st_size
    first: list = []
    waiting = threading.Thread(target=lambda: first.append(api.stop_service(30)))
    started = time.monotonic()
    waiting.start()
    _until(lambda: not api.ServiceAPI().health().running, "stopping")

    added = _run("download", slow_server.url("/slow.bin"), "-o", str(tmp_path / "new.bin"))
    resumed = _run("resume", str(paused))
    status = _run("service", "status")
    waiting.join(timeout=40)
    took = time.monotonic() - started

    assert "Failed" in added.output and "stopping" in added.output, added.output
    assert "Submitted:" not in added.output, added.output
    assert resumed.exit_code == 1, resumed.output
    assert "stopping" in resumed.output, resumed.output
    assert "Active downloads: 1" in status.output, status.output
    assert first == [True]
    assert took < 20, took  # the short one's 3 s, not the stop's 30
    with log.open("rb") as file:
        file.seek(before)
        written = file.read().decode(errors="replace")
    for wrong in ("destroyed", "GeneratorExit", "Exception ignored", "Traceback"):
        assert wrong not in written, written
    _run("service", "start")
    records = {d.id: d.status for d in api.ServiceAPI().list_downloads()}
    assert records == {paused: "paused", short.download_id: "completed"}


# -- a service slow to pause its downloads ----------------------------------
# Seconds the stand-in takes to pause its downloads at its deadline: more than
# the 2 s (a restart's 3 s) the commands gave the service past their timeout.
PAUSING = 3.5


class _SlowToPause(_QuietService):
    """Stands in for the DownloadService: at its deadline it pauses its
    downloads for :data:`PAUSING` seconds, its loop busy all along, as nine
    downloads took up to 7 s on a machine at a load of 11."""

    def __init__(self) -> None:
        super().__init__(0)

    async def shutdown(self, timeout=None, deadline=None) -> dict:
        time.sleep(PAUSING)
        return {"status": "shutdown_complete"}


@pytest.fixture
def slow_to_pause():
    """The stand-in, serving at the commands' socket on a loop of its own."""
    shutdown = Shutdown()
    loop = asyncio.new_event_loop()
    serving = run_service(api.get_lifecycle(), _SlowToPause(), shutdown)
    thread = threading.Thread(target=loop.run_until_complete, args=(serving,))
    thread.start()
    _until(api.is_running, "serving")
    yield
    if thread.is_alive():
        loop.call_soon_threadsafe(shutdown.request, 0)
    thread.join(timeout=PAUSING + 5)
    loop.close()


def test_a_stop_waits_for_a_service_slow_to_pause(slow_to_pause):
    """#69: ``service stop -t 2`` with nine downloads on a busy machine said
    'Service did not stop within timeout.' and exited 1, though the service
    paused them all and exited seconds later."""
    started = time.monotonic()
    stopped = _run("service", "stop", "-t", "0")
    took = time.monotonic() - started

    assert stopped.exit_code == 0, stopped.output
    assert stopped.output.strip() == "Service stopped successfully."
    assert took >= PAUSING
    assert not api.is_running()


def test_a_restart_waits_for_a_service_slow_to_pause(slow_to_pause):
    """#69: ``service restart -t 1`` on a busy machine said the same, exited 1
    and started no service."""
    restarted = _run("service", "restart", "-t", "0")

    assert restarted.exit_code == 0, restarted.output
    assert "Existing service stopped." in restarted.output
    assert "Service restarted successfully." in restarted.output
    assert api.ServiceAPI().health().running


# -- a service still there that accepts nothing -----------------------------
@pytest.fixture
def held(tmp_path, monkeypatch):
    """A lifecycle whose service holds its lock and has accepted the stop:
    another lifecycle of the same folder holds the lock, as a service's
    process does."""
    lifecycle = ServiceLifecycle(str(tmp_path))
    service = ServiceLifecycle(str(tmp_path))
    assert service.acquire_singleton_lock()
    monkeypatch.setattr(lifecycle, "send_shutdown", lambda timeout: True)
    yield lifecycle, service
    service.release_singleton_lock()


def test_the_lock_probe_says_whether_a_service_holds_it(held, tmp_path) -> None:
    lifecycle, service = held

    assert lifecycle.service_holds_lock()
    service.release_singleton_lock()
    assert not lifecycle.service_holds_lock()
    assert not ServiceLifecycle(str(tmp_path / "never")).service_holds_lock()
    # The probe keeps nothing: a service can still take the lock.
    assert service.acquire_singleton_lock()


def test_a_stop_never_takes_a_service_that_accepts_nothing_for_gone(held) -> None:
    """A service stopped (SIGSTOP) a second into ``service stop -t 1`` filled
    its socket's backlog with the stop's polls, so a connect timed out: the
    stop said 'Service stopped successfully.' and exited 0 while it still
    ran, and a restart started a service that exited 'Another instance is
    already running'. This backlog fills at the second poll."""
    lifecycle, _ = held
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    listener.bind(str(lifecycle.socket_path))
    listener.listen(0)
    try:
        with pytest.raises(api.StopTimeout):
            api.stop_service(0, lifecycle, grace=1.5)
    finally:
        listener.close()


def test_a_stop_ends_once_the_service_lets_its_lock_go(held, monkeypatch) -> None:
    """The service closes its socket a moment before it lets its lock go; a
    restart that started a new service in that moment had it exit."""
    lifecycle, service = held
    listening = iter([True])  # the stop's first look; then its socket is gone
    monkeypatch.setattr(lifecycle, "is_service_running", lambda: next(listening, False))
    letting_go = threading.Timer(0.5, service.release_singleton_lock)
    letting_go.start()
    started = time.monotonic()
    try:
        assert api.stop_service(0, lifecycle, grace=5) is True
    finally:
        letting_go.join()

    assert time.monotonic() - started >= 0.5
    assert not lifecycle.service_holds_lock()


# Seconds the end-to-end test keeps the service stopped (SIGSTOP): past the
# 10 s in which the stop's polls, ten a second, filled its socket's backlog of
# 100 connections.
HELD_STOPPED = 12.0


def test_a_stop_waits_for_a_service_held_stopped(slow_server, service, tmp_path):
    """``kill -STOP`` the service a second into ``service stop -t 1``: at 11 s
    the stop said 'Service stopped successfully.' and exited 0 while the
    service still ran. It waits until the service, let go on, has gone."""
    _start_download(slow_server, service, tmp_path)
    pid = service.health().pid
    stops: list = []
    stopping = threading.Thread(
        target=lambda: stops.append(_run("service", "stop", "-t", "1")), daemon=True
    )
    stopping.start()
    _until(lambda: not api.ServiceAPI().health().running, "stopping")
    os.kill(pid, signal.SIGSTOP)
    try:
        stopping.join(timeout=HELD_STOPPED)
        said = stops[0].output if stops else ""
    finally:
        os.kill(pid, signal.SIGCONT)
    stopping.join(timeout=api.STOP_GRACE)

    assert said == "", f"the stop ended while the service was stopped: {said}"
    assert stops and stops[0].exit_code == 0, stops
    assert stops[0].output.strip() == "Service stopped successfully."
    assert not api.is_running()
    _until(lambda: not is_running(pid), "gone", 5)  # it lets its lock go, then exits
