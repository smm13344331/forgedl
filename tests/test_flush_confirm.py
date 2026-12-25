"""``flush`` and the ``--all`` forms ask before they act, and ``flush --all``
cancels the running downloads before it deletes their records (#50).

``flush`` printed "Use --yes to skip confirmation." and deleted at once,
without asking, as ``pause --all``, ``resume --all``, ``retry --all`` and
``verify --all`` acted at once. ``flush --all`` deleted the records of running
downloads under their tasks: the service still counted them active, no
command could reach them, each failed at its next write to its record, and
their chunk files were left with no record naming them.

The prompt is tested through the CLI with the service's answers given and a
terminal stood in for (``cli._can_ask``, itself checked with a real one); the
delete on the service in process, with a stand-in for the downloader; and
``flush --all`` during two real downloads, with the real service as its own
process against a local server, its prompt answered in a real terminal.
"""

from __future__ import annotations

import asyncio
import inspect
import os
import pty
import re
import select
import subprocess
import sys
import time
from pathlib import Path

import pytest
import typer
from rich.console import Console
from typer.testing import CliRunner

import forgedl.cli as cli
from forgedl import api, logs
from forgedl.database import DownloadDatabase
from forgedl.downloader import DownloadManager, chunk_folder
from forgedl.models import Chunk, ChunkStatus, Download, DownloadStatus
from forgedl.service import download_handler
from forgedl.service.download_handler import DownloadService
from forgedl.service.events import EventType
from forgedl.service.ipc import IPC_TYPE_REQUEST, IPCFrame, IPCServer
from forgedl.service.lifecycle import ServiceLifecycle

from .browser_server import FileServer

# -- the prompt --------------------------------------------------------------


def _record(download_id: int) -> dict:
    return {
        "id": download_id,
        "url": f"http://127.0.0.1:9/{download_id}.bin",
        "output_path": f"/d/{download_id}.bin",
        "status": "completed",
        "downloaded_bytes": 10,
        "total_bytes": 10,
        "error": None,
        "created_at": 1,
        "updated_at": 2,
        "chunks": [],
    }


BULK = {"results": [], "summary": {}}
ANSWERS = {
    "GET_HISTORY": {"downloads": [_record(1)]},
    "LIST_DOWNLOADS": {"downloads": [_record(1)]},
    "DELETE_HISTORY": {"deleted": 1},
    "BULK_PAUSE_DOWNLOADS": BULK,
    "BULK_RESUME_DOWNLOADS": BULK,
    "BULK_RETRY_DOWNLOADS": BULK,
    "BULK_VERIFY_DOWNLOADS": BULK,
}

# Each command that asks first: its arguments, the requests it sends before it
# asks, what it says then, its question, and the request it sends to act.
ASKING = [
    (
        ["flush"],
        ["GET_HISTORY"],
        "About to delete 1 download record.",
        "Delete it? [y/N]:",
        "DELETE_HISTORY",
    ),
    (
        ["flush", "--all"],
        ["LIST_DOWNLOADS"],
        "About to delete 1 download record.",
        "Delete it? [y/N]:",
        "DELETE_HISTORY",
    ),
    (
        ["pause", "--all"],
        [],
        "This will pause all actively downloading downloads.",
        "Pause them? [y/N]:",
        "BULK_PAUSE_DOWNLOADS",
    ),
    (
        ["resume", "--all"],
        [],
        "This will resume all eligible paused downloads.",
        "Resume them? [y/N]:",
        "BULK_RESUME_DOWNLOADS",
    ),
    (
        ["retry", "--all"],
        [],
        "This will retry all eligible downloads (failed or cancelled).",
        "Retry them? [y/N]:",
        "BULK_RETRY_DOWNLOADS",
    ),
    (
        ["verify", "--all"],
        [],
        "This will verify every completed, verified, failed or cancelled "
        "download; one whose transfer failed or was cancelled with no file of its "
        "own is skipped, and one that failed a verify after its transfer completed "
        "is checked again.",
        "Verify them? [y/N]:",
        "BULK_VERIFY_DOWNLOADS",
    ),
]
each_asking = pytest.mark.parametrize(
    ("args", "first", "said", "question", "acts"),
    ASKING,
    ids=[" ".join(case[0]) for case in ASKING],
)
NO_TERMINAL = "Error: Nothing was done: there is no terminal to ask in. Use --yes to "


@pytest.fixture
def sent(monkeypatch) -> list[str]:
    """The CLI, its requests answered from :data:`ANSWERS`; the methods it
    sent, in order."""
    methods: list[str] = []

    def send(method: str, params: dict):
        methods.append(method)
        return True, ANSWERS[method], None

    monkeypatch.setattr(cli, "console", Console(width=300, color_system=None))
    monkeypatch.setattr(cli, "client", api.ServiceAPI(send))
    monkeypatch.setattr(api, "is_running", lambda *args: True)
    return methods


@pytest.fixture
def terminal(monkeypatch) -> None:
    """Standard input is a terminal to ask in. CliRunner's is none, as a
    pipe's or a script's is not."""
    monkeypatch.setattr(cli, "_can_ask", lambda: True)


@each_asking
def test_a_yes_acts(sent, terminal, args, first, said, question, acts) -> None:
    result = CliRunner().invoke(cli.app, args, input="y\n")

    assert result.exit_code == 0, result.output
    assert said in result.output
    assert question in result.output
    assert "Nothing was done" not in result.output
    assert sent == [*first, acts]


@pytest.mark.parametrize("answer", ["n\n", "no\n", "\n"], ids=["n", "no", "empty"])
@each_asking
def test_a_no_or_an_empty_answer_changes_nothing(
    sent, terminal, args, first, said, question, acts, answer
) -> None:
    result = CliRunner().invoke(cli.app, args, input=answer)

    assert result.exit_code == 0, result.output
    assert said in result.output
    assert question in result.output
    assert result.output.rstrip().endswith("Nothing was done.")
    # Nothing acted; the --all forms fetched nothing to ask.
    assert sent == first


@each_asking
def test_with_no_terminal_to_ask_in_it_needs_yes(
    sent, args, first, said, question, acts
) -> None:
    result = CliRunner().invoke(cli.app, args, input="y\n")

    assert result.exit_code == 1, result.output
    assert question not in result.output
    assert NO_TERMINAL in result.output
    assert sent == first


@each_asking
def test_yes_acts_without_asking(sent, args, first, said, question, acts) -> None:
    result = CliRunner().invoke(cli.app, [*args, "--yes"])

    assert result.exit_code == 0, result.output
    assert question not in result.output
    assert "Use --yes" not in result.output
    assert sent == [*first, acts]


def test_flush_asks_of_them_for_more_than_one_record(
    sent, terminal, monkeypatch
) -> None:
    two = {**ANSWERS, "GET_HISTORY": {"downloads": [_record(1), _record(2)]}}

    def send(method: str, params: dict):
        sent.append(method)
        return True, two[method], None

    monkeypatch.setattr(cli, "client", api.ServiceAPI(send))

    result = CliRunner().invoke(cli.app, ["flush"], input="n\n")

    assert result.exit_code == 0, result.output
    assert "About to delete 2 download records." in result.output
    assert "  ID 1: completed\n  ID 2: completed\n" in result.output
    assert "Delete them? [y/N]:" in result.output
    assert sent == ["GET_HISTORY"]


def test_an_answer_cut_short_changes_nothing(sent, terminal, monkeypatch) -> None:
    # Ctrl-D or Ctrl-C at the question makes click's confirm raise Abort.
    # CliRunner gives end of input as an empty answer on click 8.1, so the
    # Abort is raised here.
    def cut_short(*args, **kwargs):
        raise typer.Abort()

    monkeypatch.setattr(typer, "confirm", cut_short)

    result = CliRunner().invoke(cli.app, ["flush", "--all"])

    assert result.exit_code == 1, result.output
    assert result.output.rstrip().endswith("Nothing was done.")
    assert sent == ["LIST_DOWNLOADS"]


def test_an_all_form_says_a_stopped_service_before_it_asks(
    sent, terminal, monkeypatch
) -> None:
    monkeypatch.setattr(api, "is_running", lambda *args: False)

    result = CliRunner().invoke(cli.app, ["pause", "--all"], input="y\n")

    assert result.exit_code == 1, result.output
    assert f"Error: {api.NOT_RUNNING}" in result.output
    assert "Pause them?" not in result.output
    assert sent == []


def test_no_command_says_use_yes_and_acts_unasked() -> None:
    source = inspect.getsource(cli)
    assert "Use --yes to skip confirmation" not in source
    assert "proceed with deletion even without confirmation" not in source


def test_a_terminal_is_one_to_ask_in(monkeypatch) -> None:
    main, side = pty.openpty()
    read, write = os.pipe()
    try:
        with open(side, closefd=False) as tty:
            monkeypatch.setattr(sys, "stdin", tty)
            assert cli._can_ask()
        with open(read, closefd=False) as pipe:
            monkeypatch.setattr(sys, "stdin", pipe)
            assert not cli._can_ask()
        monkeypatch.setattr(sys, "stdin", None)
        assert not cli._can_ask()
    finally:
        for fd in (main, side, read, write):
            os.close(fd)


# -- the delete, on the service in process ------------------------------------


class _Downloader:
    """Stands in for the DownloadManager. A download is recorded downloading,
    as the real one records it, and runs until its task is cancelled; then,
    as the real one records its chunks paused, it writes its record once more,
    a moment later. Each write that failed is kept. A download in
    ``stubborn`` does not stop at its cancel until ``let_go`` is set."""

    def __init__(self, database: DownloadDatabase) -> None:
        self.database = database
        self.failures: list[str] = []
        self.stubborn: set[int] = set()
        self.let_go = asyncio.Event()

    async def download(
        self, download: Download, config, site=None, owns_partial_file=False
    ) -> None:
        download.status = DownloadStatus.DOWNLOADING
        self.database.update_download(download)
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            if download.id in self.stubborn:
                await self.let_go.wait()
            await asyncio.sleep(0.05)
            try:
                self.database.update_download(download)
            except ValueError as exc:
                self.failures.append(str(exc))
            raise


@pytest.fixture
async def service(tmp_path, monkeypatch):
    database = DownloadDatabase(tmp_path / "forgedl.db")
    database.connect()
    service = DownloadService(ServiceLifecycle(str(tmp_path / "run")))
    service.database = database
    service.download_manager = _Downloader(database)
    service.published = []
    monkeypatch.setattr(
        service.stream,
        "publish",
        lambda event_type, body: service.published.append((event_type, body)),
    )
    yield service
    service.download_manager.let_go.set()
    tasks = list(service.download_tasks.values())
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    database.close()


def _add(service: DownloadService, tmp_path: Path, *names: str) -> None:
    for name in names:
        service.add_download(
            {"url": f"http://127.0.0.1:9/{name}", "output_path": str(tmp_path / name)}
        )


def _events(service: DownloadService) -> list[tuple[EventType, object]]:
    """Each event published: its type, and the download it is about (the ids,
    for ``removed``)."""
    told = []
    for event_type, body in service.published:
        if event_type is EventType.REMOVED:
            told.append((event_type, body.download_ids))
        else:
            told.append((event_type, body.download.id))
    return told


async def test_a_delete_cancels_running_downloads_and_waits_for_their_tasks(
    service, tmp_path
) -> None:
    _add(service, tmp_path, "a.bin", "b.bin")
    service.database.add_download(
        Download(
            id=3,
            url="http://127.0.0.1:9/c.bin",
            output_path=tmp_path / "c.bin",
            status=DownloadStatus.PAUSED,
        )
    )
    await asyncio.sleep(0)
    running = dict(service.download_tasks)
    assert sorted(running) == [1, 2]
    service.published.clear()

    reply = await service.delete_history({"download_ids": [1, 2, 3]})

    assert reply == {"deleted": 3}
    assert all(task.done() for task in running.values())
    assert service.download_tasks == {}
    assert service.health({})["active_downloads"] == 0
    assert service.database.list_downloads() == []
    # Each task's last write found its record: none failed.
    assert service.download_manager.failures == []
    told = _events(service)
    assert (EventType.CANCELLED, 1) in told
    assert (EventType.CANCELLED, 2) in told
    assert told[-1] == (EventType.REMOVED, (1, 2, 3))


async def test_a_download_that_does_not_stop_in_time_keeps_every_record(
    service, tmp_path, monkeypatch
) -> None:
    monkeypatch.setattr(download_handler, "DELETE_STOP_TIMEOUT", 0.2)
    service.download_manager.stubborn.add(1)
    _add(service, tmp_path, "a.bin", "b.bin")
    await asyncio.sleep(0)

    reply = await service.delete_history({"download_ids": [1, 2]})

    assert reply == {
        "error": {
            "code": 503,
            "message": (
                "Download 1 did not stop within 0.2 s of being cancelled, so no "
                "record was deleted; try again"
            ),
        }
    }
    assert sorted(d.id for d in service.database.list_downloads()) == [1, 2]
    assert not any(t is EventType.REMOVED for t, _ in service.published)

    # Once it can stop, the delete goes through.
    service.download_manager.let_go.set()
    reply = await service.delete_history({"download_ids": [1, 2]})

    assert reply == {"deleted": 2}
    assert service.download_tasks == {}
    assert service.database.list_downloads() == []
    assert service.download_manager.failures == []


async def test_a_download_started_again_while_a_delete_waits_is_stopped_too(
    service, tmp_path
) -> None:
    _add(service, tmp_path, "a.bin")
    await asyncio.sleep(0)

    deleting = asyncio.ensure_future(service.delete_history({"download_ids": [1]}))
    await asyncio.sleep(0)
    assert service.database.get_download(1).status == DownloadStatus.CANCELLED
    assert service.retry_download({"download_id": 1}) == {"status": "scheduled"}
    reply = await deleting

    assert reply == {"deleted": 1}
    assert service.download_tasks == {}
    assert service.database.list_downloads() == []
    assert service.download_manager.failures == []


def _with_chunk_files(
    database: DownloadDatabase,
    download_id: int,
    status: DownloadStatus,
    tmp_path: Path,
    *folders: Path,
) -> Download:
    """A download's record with one chunk file in each of ``folders`` (its
    own chunk folder when none is given), each holding some bytes."""
    download = Download(
        id=download_id,
        url=f"http://127.0.0.1:9/{download_id}.bin",
        output_path=tmp_path / f"{download_id}.bin",
        total_bytes=10 * max(1, len(folders)),
        status=status,
    )
    chunks = []
    for index, folder in enumerate(folders or (chunk_folder(download),)):
        folder.mkdir(parents=True, exist_ok=True)
        temp_path = folder / f"chunk_{index * 10}_{index * 10 + 10}.tmp"
        temp_path.write_bytes(b"x" * 5)
        chunks.append(
            Chunk(
                download_id=download_id,
                id=index + 1,
                start_byte=index * 10,
                end_byte=index * 10 + 10,
                downloaded_bytes=5,
                status=ChunkStatus.PAUSED,
                temp_path=temp_path,
            )
        )
    download.chunks = chunks
    database.add_download(download)
    return download


@pytest.mark.parametrize(
    "status",
    [
        DownloadStatus.FAILED,
        DownloadStatus.CANCELLED,
        DownloadStatus.PAUSED,
        DownloadStatus.COMPLETED,
        DownloadStatus.VERIFIED,
    ],
)
async def test_a_deleted_record_takes_its_chunk_files_with_it(
    service, tmp_path, status
) -> None:
    gone = chunk_folder(_with_chunk_files(service.database, 1, status, tmp_path))
    kept = chunk_folder(_with_chunk_files(service.database, 2, status, tmp_path))

    reply = await service.delete_history({"download_ids": [1]})

    assert reply == {"deleted": 1}
    assert not gone.exists()
    assert [path.name for path in kept.iterdir()] == ["chunk_0_10.tmp"]


async def test_chunk_files_a_record_names_elsewhere_go_too(service, tmp_path) -> None:
    # A download paused before chunk files followed XDG_DATA_HOME names files
    # in the home chunk folder; a file in a folder of any other name goes,
    # and the folder stays.
    named = Download(
        id=1, url="http://127.0.0.1:9/1.bin", output_path=tmp_path / "1.bin"
    )
    home = (
        tmp_path / "home" / ".local" / "share" / "forgedl" / "chunks"
        / DownloadManager._chunk_dir_name(named)
    )
    other = tmp_path / "other"
    (other / "mine.txt").parent.mkdir(parents=True)
    (other / "mine.txt").write_text("not a chunk")
    download = _with_chunk_files(
        service.database, 1, DownloadStatus.PAUSED, tmp_path, home, other
    )

    reply = await service.delete_history({"download_ids": [1]})

    assert reply == {"deleted": 1}
    assert not home.exists()
    assert not chunk_folder(download).exists()
    assert [path.name for path in other.iterdir()] == ["mine.txt"]


async def test_a_handler_that_is_a_coroutine_is_awaited() -> None:
    class Handler:
        async def slow(self, params: dict) -> dict:
            await asyncio.sleep(0)
            return {"done": params["n"]}

        async def broken(self, params: dict) -> dict:
            await asyncio.sleep(0)
            raise RuntimeError("broken")

    server = IPCServer(Path("/nonexistent/s.sock"), Handler)

    def frame(method: str) -> IPCFrame:
        return IPCFrame(
            0, IPC_TYPE_REQUEST, {"id": "r1", "method": method, "params": {"n": 2}}
        )

    assert await server._route_request(frame("SLOW"), Handler()) == {
        "id": "r1",
        "result": {"done": 2},
        "error": None,
    }
    assert await server._route_request(frame("BROKEN"), Handler()) == {
        "id": "r1",
        "result": None,
        "error": {"code": 500, "message": "broken"},
    }


# -- flush --all during two real downloads ------------------------------------

# 2 MiB at 128 KiB a second: sixteen seconds each, time enough to flush both.
DATA = bytes(i % 251 for i in range(2 * 1024 * 1024))
FILES = ("/a.bin", "/b.bin")
ANSI = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")


@pytest.fixture
def slow_server():
    files = FileServer(dict.fromkeys(FILES, DATA), rate=128 * 1024).start()
    yield files
    files.stop()


def _until(condition, what: str, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.05)
    raise AssertionError(f"not {what} after {timeout} s")


def _holds_bytes(folder: Path) -> bool:
    try:
        return any(path.stat().st_size > 0 for path in folder.iterdir())
    except OSError:
        return False


def _read(main: int, until: bytes | None, timeout: float = 20.0) -> bytes:
    """What the terminal shows, until ``until`` shows or, with None, until the
    command has closed it."""
    shown = b""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        ready, _, _ = select.select([main], [], [], 0.1)
        if not ready:
            continue
        try:
            data = os.read(main, 4096)
        except OSError:  # the command has gone, and its side with it
            data = b""
        if not data:
            if until is None:
                return shown
            break
        shown += data
        if until is not None and until in shown:
            return shown
    raise AssertionError(f"the terminal never showed {until!r}: {shown!r}")


def _answer_in_a_terminal(args: list[str], answer: str, cwd: Path) -> tuple[int, str]:
    """Run ``forgedl ARGS`` in a real terminal and answer its question with
    ``answer``; its exit code and what it showed."""
    main, side = pty.openpty()
    env = {**os.environ, "NO_COLOR": "1", "TERM": "dumb", "COLUMNS": "200"}
    proc = subprocess.Popen(
        [sys.executable, "-m", "forgedl", *args],
        cwd=cwd,
        env=env,
        stdin=side,
        stdout=side,
        stderr=side,
        close_fds=True,
        start_new_session=True,
    )
    os.close(side)
    try:
        shown = _read(main, b"[y/N]: ")
        os.write(main, answer.encode() + b"\n")
        shown += _read(main, None)
        code = proc.wait(timeout=20)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        os.close(main)
    text = ANSI.sub("", shown.decode(errors="replace")).replace("\r\n", "\n")
    return code, text


def test_flush_all_cancels_two_running_downloads_before_it_deletes_them(
    slow_server, tmp_path, monkeypatch
) -> None:
    monkeypatch.setattr(cli, "console", Console(width=200, color_system=None))
    api.start_service(timeout=15)
    service = api.ServiceAPI()
    added = [
        service.add(slow_server.url(path), tmp_path / path.lstrip("/"))
        for path in FILES
    ]
    folders = [
        chunk_folder(Download(id=a.download_id, url=a.url, output_path=a.output_path))
        for a in added
    ]
    for folder in folders:
        _until(lambda folder=folder: _holds_bytes(folder), "writing its chunk file")
    assert service.health().active_downloads == 2

    # Asked in a terminal, a no leaves both running.
    code, shown = _answer_in_a_terminal(["flush", "--all"], "n", tmp_path)

    assert code == 0, shown
    assert "About to delete 2 download records." in shown
    assert "Delete them? [y/N]: n\nNothing was done." in shown
    assert service.health().active_downloads == 2
    assert sorted(d.status for d in service.list_downloads()) == ["downloading"] * 2

    flushed = CliRunner().invoke(cli.app, ["flush", "--all", "--yes"])
    # The reply came once both had stopped: no wait for them here.
    health = service.health()
    listed = CliRunner().invoke(cli.app, ["list"])
    status = CliRunner().invoke(cli.app, ["service", "status"])

    assert flushed.exit_code == 0, flushed.output
    assert "Deleted 2 download records." in flushed.output
    assert health.active_downloads == 0
    assert listed.exit_code == 0, listed.output
    assert "No downloads found." in listed.output
    assert status.exit_code == 0, status.output
    assert "Active downloads: 0" in status.output
    for folder in folders:
        assert not folder.exists()

    # Nothing goes on after it: no request to the server, no task error.
    asked = [len(slow_server.requests_for(path)) for path in FILES]
    time.sleep(1.0)
    assert [len(slow_server.requests_for(path)) for path in FILES] == asked
    log = logs.service_log_path().read_text()
    assert "does not exist" not in log
    assert not re.search(r"Download \d+ failed", log)
    for folder in folders:
        assert not folder.exists()
