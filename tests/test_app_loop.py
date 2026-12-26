"""The interactive app on its one asyncio loop (#7).

The whole app runs on the test's loop: prompt_toolkit's ``Application``, the
producer's stream task and the commands' tasks. Its input comes from a pipe,
its output goes nowhere (``DummyOutput``), and the service is a stand-in on the
same loop (``tests/async_service.py``) that can be slow, hung or gone.
"""

from __future__ import annotations

import ast
import asyncio
import contextlib
import shutil
import tempfile
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest
from prompt_toolkit.application import create_app_session
from prompt_toolkit.input import create_pipe_input
from prompt_toolkit.output import DummyOutput

import forgedl.interactive
from forgedl.api import AsyncEventStream
from forgedl.interactive.app import CommandExecutor, InteractiveDashboard
from forgedl.interactive.app_state import AppState
from forgedl.interactive.producer import CONNECTION_LOST, ServiceProducer
from forgedl.service import async_client
from forgedl.service.events import (
    SUBSCRIBE,
    DownloadState,
    EventType,
    Progress,
    Snapshot,
)

from .async_service import AsyncFakeService

DOWNLOAD = DownloadState(
    id=1,
    url="http://127.0.0.1:9/a.bin",
    output_path="/downloads/a.bin",
    status="downloading",
    total_bytes=200,
)
RECORD = {
    "id": 1,
    "url": "http://127.0.0.1:9/a.bin",
    "output_path": "/downloads/a.bin",
    "status": "downloading",
    "downloaded_bytes": 0,
    "total_bytes": 200,
}
RECONNECT_FIRST = 0.05


@pytest.fixture
def sock_dir():
    """A short folder for sockets: a socket path is limited to about 108 bytes."""
    path = Path(tempfile.mkdtemp(prefix="fdl-"))
    yield path
    shutil.rmtree(path, ignore_errors=True)


@pytest.fixture
async def service(sock_dir):
    fake = AsyncFakeService(sock_dir / "s.sock")
    fake.snapshot = Snapshot((DOWNLOAD,))
    fake.answers["LIST_DOWNLOADS"] = {"downloads": [RECORD]}
    fake.answers["GET_DOWNLOAD"] = {"download": RECORD}
    await fake.start()
    yield fake
    await fake.stop()


class _Lifecycle:
    """The app is not asked to start a service here."""

    def is_service_running(self) -> bool:
        return True


@contextlib.asynccontextmanager
async def running_app(service: AsyncFakeService):
    """Run the dashboard on this loop, as ``forgedl`` with no arguments does,
    on the stand-in's socket; yield it with its state, producer, input pipe
    and task. The test exits it; an app still running at the end is exited."""
    with create_pipe_input() as pipe, create_app_session(
        input=pipe, output=DummyOutput()
    ):
        state = AppState()
        producer = ServiceProducer(
            state,
            _Lifecycle(),
            AsyncEventStream.at(service.path),
            reconnect_first=RECONNECT_FIRST,
            reconnect_cap=0.2,
        )
        dashboard = InteractiveDashboard(
            app_state=state, executor=CommandExecutor(producer)
        )
        dashboard._producer = producer
        rendered = []  # each snapshot the dashboard drew, in order
        draw = dashboard._render

        def spy(snapshot):
            rendered.append(snapshot)
            return draw(snapshot)

        dashboard._render = spy
        task = asyncio.ensure_future(dashboard.run_async())
        app = SimpleNamespace(
            dashboard=dashboard,
            state=state,
            producer=producer,
            pipe=pipe,
            task=task,
            rendered=rendered,
        )
        try:
            await _until(dashboard.is_running)
            yield app
        finally:
            if not task.done():
                dashboard._request_exit(None)
            await asyncio.wait_for(task, 5.0)


async def _until(predicate, timeout: float = 5.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.01)


def _feedback(app, text: str) -> bool:
    return any(text in line for line in app.dashboard._feedback)


def _drawn_bytes(snapshot) -> int | None:
    download = snapshot.download(1)
    return download.downloaded_bytes if download else None


def _others(*services: AsyncFakeService) -> set[asyncio.Task]:
    """The tasks on the loop that are neither this test's nor a stand-in's."""
    theirs = set().union(*(service.tasks for service in services))
    return {
        task
        for task in asyncio.all_tasks()
        if task is not asyncio.current_task() and task not in theirs
    }


# ---------------------------------------------------------------------------
# A slow or hung request
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("delay", [1.5, None], ids=["slow", "hung"])
async def test_a_slow_or_hung_request_blocks_neither_input_nor_redraw(
    service, delay
) -> None:
    """While ``list`` waits for a service that answers late or never, keys
    still reach the command line, a pushed update is still drawn, and another
    command runs and shows its answer. The late answer shows when it comes;
    exiting cancels one that never comes."""
    service.delays["LIST_DOWNLOADS"] = delay
    before = set(threading.enumerate())
    loop = asyncio.get_running_loop()
    async with running_app(service) as app:
        await _until(lambda: app.state.snapshot.download_count == 1)
        assert app.state.snapshot.connection.service_connected

        app.pipe.send_text("list\r")
        await _until(lambda: "LIST_DOWNLOADS" in service.methods())
        asked = loop.time()

        app.pipe.send_text("info 1")  # input
        await _until(lambda: app.dashboard.command.text == "info 1")

        await service.push(  # redraw
            EventType.PROGRESS, Progress(1, 100, 200, 50.0, 8.0, "downloading")
        )
        await _until(lambda: any(_drawn_bytes(s) == 100 for s in app.rendered))

        app.pipe.send_text("\r")  # another command, beside the waiting one
        await _until(lambda: _feedback(app, "Download #1"))
        assert not _feedback(app, "Downloads:")  # list is still waiting
        assert loop.time() - asked < 1.0
        assert app.dashboard.command.text == ""

        # The app ran no thread beside its loop while it waited.
        assert set(threading.enumerate()) - before == set()

        if delay is not None:
            await _until(lambda: _feedback(app, "Downloads:"))
            lines = app.dashboard._feedback
            info = next(i for i, line in enumerate(lines) if "Download #1" in line)
            listed = next(i for i, line in enumerate(lines) if "Downloads:" in line)
            assert info < listed  # the late answer shows when it comes
        else:
            assert len(app.producer.pending_tasks()) == 2  # the stream, the list
        app.pipe.send_text("exit\r")
        assert await asyncio.wait_for(app.task, 5.0) == 0

    assert not _feedback(app, "Executor error")
    assert app.producer.pending_tasks() == []
    assert _others(service) == set()
    assert set(threading.enumerate()) - before == set()


# ---------------------------------------------------------------------------
# The command line's history
# ---------------------------------------------------------------------------
async def test_up_recalls_the_last_command_with_the_cursor_at_its_end(
    service,
) -> None:
    """'info 1', Enter, Up, 'X' gives 'info 1X': Up leaves the cursor after the
    command it recalls, not at its start (#117)."""
    async with running_app(service) as app:
        command = app.dashboard.command
        app.pipe.send_text("info 1\r")
        await _until(lambda: _feedback(app, "Download #1"))
        assert command.text == ""

        app.pipe.send_text("\x1b[A")  # Up
        await _until(lambda: command.text == "info 1")
        app.pipe.send_text("X")
        await _until(lambda: command.text != "info 1")
        assert command.text == "info 1X"


# ---------------------------------------------------------------------------
# Exiting
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("how", ["gone", "hung"])
async def test_exit_while_reconnecting_leaves_no_task_and_no_thread(
    service, sock_dir, how
) -> None:
    """The service goes, and the app reconnects: while it waits between
    attempts (gone), or while a service that took the connection never
    answers its subscription (hung), the user exits. No task of the app is
    left pending and no thread is left running."""
    before = set(threading.enumerate())
    hung = AsyncFakeService(service.path)
    hung.silent = True
    try:
        async with running_app(service) as app:
            await _until(lambda: app.state.snapshot.download_count == 1)
            await service.stop()
            await _until(lambda: not app.state.snapshot.connection.service_connected)
            assert app.state.snapshot.connection.last_error == CONNECTION_LOST
            if how == "gone":
                # An attempt failed: the next waits longer.
                await _until(lambda: app.producer._delay > RECONNECT_FIRST)
                app.pipe.send_text("exit\r")
            else:
                await hung.start()
                await _until(lambda: SUBSCRIBE in hung.methods())
                app.pipe.send_text("\x03")  # Ctrl+C
            assert app.producer.pending_tasks()  # the stream task, reconnecting
            assert await asyncio.wait_for(app.task, 5.0) == 0

        assert app.producer.pending_tasks() == []
        assert not app.producer._ipc.is_connected()
        assert _others(service, hung) == set()
        assert set(threading.enumerate()) - before == set()
    finally:
        await hung.stop()


async def test_exit_with_commands_running_cancels_them(service) -> None:
    """Commands still waiting for the service when the app exits are
    cancelled and awaited; none of them is left pending."""
    service.delays["LIST_DOWNLOADS"] = None
    service.delays["GET_DOWNLOAD"] = None
    async with running_app(service) as app:
        await _until(lambda: app.state.snapshot.download_count == 1)
        app.pipe.send_text("list\rinfo 1\rlist\r")
        await _until(lambda: len(app.producer.pending_tasks()) == 4)
        app.pipe.send_text("exit\r")
        assert await asyncio.wait_for(app.task, 5.0) == 0
    assert app.producer.pending_tasks() == []
    assert _others(service) == set()


# ---------------------------------------------------------------------------
# No thread in the code
# ---------------------------------------------------------------------------
def _thread_uses(path: Path) -> list[str]:
    """What in ``path`` starts a thread or runs code in a pool."""
    found = []
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            names = [node.module or ""]
        else:
            names = []
        for name in names:
            if name.split(".")[0] in ("threading", "_thread", "concurrent"):
                found.append(f"{path.name}:{node.lineno}: import {name}")
        if isinstance(node, ast.Attribute) and node.attr in (
            "to_thread",
            "run_in_executor",
            "Thread",
            "ThreadPoolExecutor",
        ):
            found.append(f"{path.name}:{node.lineno}: {node.attr}")
    return found


def test_the_app_and_the_async_client_start_no_thread() -> None:
    """``src/forgedl/interactive/`` and the async client import no threading
    or concurrent.futures, and call no to_thread or run_in_executor."""
    package = Path(forgedl.interactive.__file__).parent
    paths = [*sorted(package.glob("*.py")), Path(async_client.__file__)]
    assert len(paths) >= 5
    assert [use for path in paths for use in _thread_uses(path)] == []
