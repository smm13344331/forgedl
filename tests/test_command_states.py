"""Pause, resume, cancel and retry act only in a state their table allows (#15).

``DOWNLOAD_COMMANDS`` in ``forgedl.models`` says which states each command
accepts. The service refuses a command given a download in any other state
with a 400 naming the state, and leaves the download as it was: its record and
any running task. The CLI exits 1 with the message; the interactive app shows
it. The service here is the real one on a real database, with a stand-in for
the downloader, and its replies reach the CLI and the app as they would over
the socket.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from typer.testing import CliRunner

import forgedl.api as api
import forgedl.cli as cli
from forgedl.database import DownloadDatabase
from forgedl.interactive.app import CommandExecutor
from forgedl.interactive.command_interface import ParsedCommand
from forgedl.models import (
    DOWNLOAD_COMMANDS,
    Download,
    DownloadCommand,
    DownloadStatus,
)
from forgedl.service.download_handler import DownloadService
from forgedl.service.events import EventType
from forgedl.service.lifecycle import ServiceLifecycle

C = DownloadCommand
S = DownloadStatus

# The table, written out as the issue gives it.
ALLOWED = {
    C.PAUSE: {S.PENDING, S.DOWNLOADING},
    C.RESUME: {S.PAUSED},
    C.CANCEL: {S.PENDING, S.DOWNLOADING, S.PAUSED},
    C.RETRY: {S.FAILED, S.CANCELLED},
}
TARGET = {
    C.PAUSE: S.PAUSED,
    C.RESUME: S.DOWNLOADING,
    C.CANCEL: S.CANCELLED,
    C.RETRY: S.PENDING,
}

# What each command's handler does when it acts, as before #15: its reply, the
# event it publishes and the error text it leaves on the record.
HANDLER = {
    C.PAUSE: "pause_download",
    C.RESUME: "resume_download",
    C.CANCEL: "cancel_download",
    C.RETRY: "retry_download",
}
REPLY = {
    C.PAUSE: {"status": "paused"},
    C.RESUME: {"status": "resumed"},
    C.CANCEL: {"status": "cancelled"},
    C.RETRY: {"status": "scheduled"},
}
EVENT = {
    C.PAUSE: EventType.PAUSED,
    C.RESUME: EventType.RESUMED,
    C.CANCEL: EventType.CANCELLED,
    C.RETRY: EventType.RESUMED,
}
EARLIER_ERROR = "an earlier error"
ERROR_AFTER = {
    C.PAUSE: EARLIER_ERROR,
    C.RESUME: EARLIER_ERROR,
    C.CANCEL: "Cancelled by user",
    C.RETRY: None,
}

ALLOWED_CASES = [(c, s) for c in C for s in S if s in ALLOWED[c]]
REFUSED_CASES = [(c, s) for c in C for s in S if s not in ALLOWED[c]]
EVERY_CASE = ALLOWED_CASES + REFUSED_CASES


def _ids(cases):
    return [f"{command.value}-{status.value}" for command, status in cases]


def _refusal(command: DownloadCommand, status: DownloadStatus, download_id=1) -> str:
    return f"Cannot {command.value} download {download_id} in {status.value} state"


class _Downloader:
    """Stands in for the DownloadManager: a download runs until it is cancelled,
    and its copy of the record says paused then, as the real one's does. It
    records whether each was told the file at its destination is its own."""

    def __init__(self) -> None:
        self.started: list[int] = []
        self.owned: list[bool] = []

    async def download(
        self, download: Download, config, site=None, owns_partial_file=False
    ) -> None:
        self.started.append(download.id)
        self.owned.append(owns_partial_file)
        download.status = DownloadStatus.DOWNLOADING
        download.error = None
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            download.status = DownloadStatus.PAUSED
            raise


class _Service:
    """The service on a database of its own, with what it publishes recorded."""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.tmp_path = tmp_path
        self.database = DownloadDatabase(tmp_path / "forgedl.db")
        self.database.connect()
        self.service = DownloadService(ServiceLifecycle(str(tmp_path / "run")))
        self.service.database = self.database
        self.downloader = _Downloader()
        self.service.download_manager = self.downloader
        self.published: list[EventType] = []
        monkeypatch.setattr(
            self.service.stream,
            "publish",
            lambda event_type, body: self.published.append(event_type),
        )
        self.tasks: list[asyncio.Task] = []

    def add(self, status: DownloadStatus, download_id: int = 1) -> None:
        self.database.add_download(
            Download(
                id=download_id,
                url=f"http://127.0.0.1:9/file{download_id}",
                output_path=self.tmp_path / f"file{download_id}",
                status=status,
                error=EARLIER_ERROR,
            )
        )

    def running(self, download_id: int = 1) -> asyncio.Task:
        """Give the download a running task, as the service holds one."""
        task = asyncio.create_task(asyncio.Event().wait())
        self.tasks.append(task)
        self.service.download_tasks[download_id] = task
        return task

    async def start(self) -> asyncio.Task:
        """Add a download through the service and let its task start: its
        own task, as ``forgedl download`` gives it."""
        reply = self.service.add_download(
            {
                "url": "http://127.0.0.1:9/file1",
                "output_path": str(self.tmp_path / "file1"),
            }
        )
        assert reply["download_id"] == 1
        await asyncio.sleep(0)
        assert self.downloader.started == [1]
        return self.service.download_tasks[1]

    def record(self, download_id: int = 1) -> Download:
        return self.database.get_download(download_id)

    def send(self, method: str, params: dict):
        """The service's reply as the socket gives it to a client."""
        return True, getattr(self.service, method.lower())(params), None

    async def close(self) -> None:
        tasks = self.tasks + list(self.service.download_tasks.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self.database.close()


@pytest.fixture
async def service(tmp_path, monkeypatch):
    fixture = _Service(tmp_path, monkeypatch)
    yield fixture
    await fixture.close()


# -- the table -------------------------------------------------------------


def test_the_table_is_the_issues() -> None:
    assert {c: rule.sources for c, rule in DOWNLOAD_COMMANDS.items()} == ALLOWED
    assert {c: rule.target for c, rule in DOWNLOAD_COMMANDS.items()} == TARGET


@pytest.mark.parametrize(("command", "status"), EVERY_CASE, ids=_ids(EVERY_CASE))
def test_a_download_says_what_its_state_allows(command, status) -> None:
    download = Download(
        url="http://127.0.0.1:9/a", output_path=Path("a"), id=2, status=status
    )
    allowed = status in ALLOWED[command]

    assert download.allows(command) is allowed
    assert download.allows(command.value) is allowed
    refusal = None if allowed else _refusal(command, status, 2)
    assert download.refusal(command) == refusal


# -- one download ------------------------------------------------------------


@pytest.mark.parametrize(("command", "status"), REFUSED_CASES, ids=_ids(REFUSED_CASES))
async def test_a_refused_command_leaves_the_download_as_it_was(
    service, command, status
) -> None:
    service.add(status)
    task = service.running()
    before = service.record()

    reply = getattr(service.service, HANDLER[command])({"download_id": 1})
    await asyncio.sleep(0)

    assert reply == {"error": {"code": 400, "message": _refusal(command, status)}}
    assert service.record() == before
    assert service.record().error == EARLIER_ERROR
    assert service.service.download_tasks == {1: task}
    assert not task.done()
    assert service.downloader.started == []
    assert service.published == []


@pytest.mark.parametrize(("command", "status"), ALLOWED_CASES, ids=_ids(ALLOWED_CASES))
async def test_an_allowed_command_works_as_before(service, command, status) -> None:
    service.add(status)
    # A pending or downloading download has its task; a paused, failed or
    # cancelled one has none.
    task = service.running() if status in (S.PENDING, S.DOWNLOADING) else None

    reply = getattr(service.service, HANDLER[command])({"download_id": 1})
    await asyncio.sleep(0)

    assert reply == REPLY[command]
    assert service.record().status == TARGET[command]
    assert service.record().error == ERROR_AFTER[command]
    assert service.published == [EVENT[command]]
    if task is not None:
        await asyncio.gather(task, return_exceptions=True)
        assert task.cancelled()
    if command in (C.RESUME, C.RETRY):
        assert not service.service.download_tasks[1].done()
        assert service.downloader.started == [1]
    else:
        assert service.downloader.started == []


@pytest.mark.parametrize("command", list(C), ids=[c.value for c in C])
async def test_an_unknown_download_is_not_found(service, command) -> None:
    reply = getattr(service.service, HANDLER[command])({"download_id": 99})

    assert reply == {"error": {"code": 404, "message": "Download 99 not found"}}
    assert service.service.download_tasks == {}
    assert service.published == []


@pytest.mark.parametrize("command", list(C), ids=[c.value for c in C])
async def test_a_command_without_an_id_is_refused(service, command) -> None:
    reply = getattr(service.service, HANDLER[command])({})

    assert reply == {"error": {"code": 400, "message": "Missing download_id"}}


# -- a running download's own task (#38) -------------------------------------

# A running download's task ends after the command that stopped it, and leaves
# the record as the command gave it. Each way a task starts besides ``forgedl
# download``: the download's state, the service's method and its params.
STARTED_BY = {
    "resume": (S.PAUSED, "resume_download", {"download_id": 1}),
    "resume-all": (S.PAUSED, "bulk_resume_downloads", {}),
    "retry": (S.FAILED, "retry_download", {"download_id": 1}),
    "retry-all": (S.CANCELLED, "bulk_retry_downloads", {}),
}
STARTS = ["download", *STARTED_BY]


async def _running(service, started_by: str) -> asyncio.Task:
    """Download 1 running in its own task, started as ``started_by`` says."""
    if started_by == "download":
        return await service.start()
    status, method, params = STARTED_BY[started_by]
    service.add(status)
    getattr(service.service, method)(params)
    await asyncio.sleep(0)
    assert service.downloader.started == [1]
    return service.service.download_tasks[1]


@pytest.mark.parametrize("started_by", STARTS)
async def test_cancel_of_a_running_download_ends_cancelled(
    service, started_by
) -> None:
    task = await _running(service, started_by)

    reply = service.service.cancel_download({"download_id": 1})
    await asyncio.gather(task, return_exceptions=True)

    assert reply == {"status": "cancelled"}
    assert task.done()
    assert service.service.download_tasks == {}
    assert service.record().status == S.CANCELLED
    assert service.record().error == "Cancelled by user"
    assert service.published[-2:] == [EventType.CANCELLED, EventType.CANCELLED]
    assert EventType.PAUSED not in service.published


@pytest.mark.parametrize("started_by", STARTS)
async def test_pause_of_a_running_download_ends_paused(service, started_by) -> None:
    task = await _running(service, started_by)

    reply = service.service.pause_download({"download_id": 1})
    await asyncio.gather(task, return_exceptions=True)

    assert reply == {"status": "paused"}
    assert task.done()
    assert service.service.download_tasks == {}
    assert service.record().status == S.PAUSED
    assert service.published[-2:] == [EventType.PAUSED, EventType.PAUSED]
    assert EventType.CANCELLED not in service.published


async def test_retry_starts_a_cancelled_running_download_again(service) -> None:
    task = await service.start()
    service.service.cancel_download({"download_id": 1})
    await asyncio.gather(task, return_exceptions=True)

    reply = service.service.retry_download({"download_id": 1})
    await asyncio.sleep(0)

    assert reply == {"status": "scheduled"}
    assert service.record().status == S.PENDING
    assert service.record().error is None
    assert not service.service.download_tasks[1].done()
    assert service.downloader.started == [1, 1]


async def test_resume_starts_a_paused_running_download_again(service) -> None:
    task = await service.start()
    service.service.pause_download({"download_id": 1})
    await asyncio.gather(task, return_exceptions=True)

    reply = service.service.resume_download({"download_id": 1})
    await asyncio.sleep(0)

    assert reply == {"status": "resumed"}
    assert service.record().status == S.DOWNLOADING
    assert not service.service.download_tasks[1].done()
    assert service.downloader.started == [1, 1]


async def test_a_task_stopped_by_no_command_leaves_the_download_paused(
    service,
) -> None:
    # As the service's shutdown stops a download it waited for too long.
    task = await service.start()

    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    assert service.service.download_tasks == {}
    assert service.record().status == S.PAUSED
    assert service.published[-1] == EventType.PAUSED


async def test_a_retry_started_while_the_cancelled_task_ends_keeps_running(
    service,
) -> None:
    task = await service.start()
    service.service.cancel_download({"download_id": 1})

    reply = service.service.retry_download({"download_id": 1})
    await asyncio.gather(task, return_exceptions=True)

    assert reply == {"status": "scheduled"}
    retried = service.service.download_tasks[1]
    assert retried is not task
    assert not retried.done()
    assert service.record().status == S.PENDING
    assert service.record().error is None


async def test_the_cli_cancels_a_running_download_and_retries_it(
    service, monkeypatch
) -> None:
    # The issue's steps: cancel while it downloads, info, then retry.
    monkeypatch.setattr(cli, "client", api.ServiceAPI(service.send))
    monkeypatch.setattr(api, "is_running", lambda: True)
    task = await service.start()

    cancelled = CliRunner().invoke(cli.app, ["cancel", "1"])
    await asyncio.gather(task, return_exceptions=True)
    shown = CliRunner().invoke(cli.app, ["info", "1"])
    retried = CliRunner().invoke(cli.app, ["retry", "1"])

    assert cancelled.exit_code == 0, cancelled.output
    assert "Cancelled download 1" in cancelled.output
    assert shown.exit_code == 0, shown.output
    assert "Status: cancelled" in shown.output
    assert "Error: Cancelled by user" in shown.output
    assert retried.exit_code == 0, retried.output
    assert "Scheduled retry for download 1" in retried.output
    await asyncio.sleep(0)
    assert service.downloader.started == [1, 1]


# -- a task stopped before it first ran (#69) --------------------------------

# A command that starts a task, then one that stops it, both in one turn of the
# service's loop, as two requests sent in one write on one connection: the
# download's state first, the two methods, its state after and the --all that
# then takes it again, with the status its result gives.
STARTED_AND_STOPPED = {
    "retry-cancel": (
        S.FAILED, "retry_download", "cancel_download", S.CANCELLED,
        "bulk_retry_downloads", "submitted",
    ),
    "resume-pause": (
        S.PAUSED, "resume_download", "pause_download", S.PAUSED,
        "bulk_resume_downloads", "resumed",
    ),
}


@pytest.mark.parametrize("case", STARTED_AND_STOPPED)
async def test_a_task_stopped_before_it_first_ran_is_not_kept(service, case) -> None:
    # The task never entered _run_download, so its finally never dropped it:
    # 'Active downloads: 1' with nothing running, and retry --all and resume
    # --all skipped the download as 'already active'.
    status, start, stop, after, every, taken = STARTED_AND_STOPPED[case]
    service.add(status)

    getattr(service.service, start)({"download_id": 1})
    task = service.service.download_tasks[1]
    getattr(service.service, stop)({"download_id": 1})
    await asyncio.gather(task, return_exceptions=True)
    await asyncio.sleep(0)

    assert task.cancelled()
    assert service.downloader.started == []
    assert service.service.download_tasks == {}
    assert service.service.health({})["active_downloads"] == 0
    assert service.record().status == after
    reply = getattr(service.service, every)({})
    assert reply["results"] == [{"download_id": 1, "status": taken}]


async def test_retry_then_cancel_in_one_write_leaves_no_active_download(
    service,
) -> None:
    # The line's steps over the socket: RETRY then CANCEL in one write.
    from forgedl.service.framing import decode_payload, encode_frame, read_frame_async
    from forgedl.service.ipc import IPC_TYPE_REQUEST, IPCServer

    service.add(S.FAILED)
    socket_path = service.service.lifecycle.get_socket_path()
    ipc = IPCServer(socket_path, lambda: service.service, stream=service.service.stream)
    await ipc.start()
    reader, writer = await asyncio.open_unix_connection(str(socket_path))
    try:
        writer.write(
            b"".join(
                encode_frame(
                    IPC_TYPE_REQUEST,
                    {"id": method, "method": method, "params": {"download_id": 1}},
                )
                for method in ("RETRY_DOWNLOAD", "CANCEL_DOWNLOAD")
            )
        )
        await writer.drain()
        replies = [decode_payload((await read_frame_async(reader))[1]) for _ in "rc"]
        await asyncio.sleep(0.05)  # the cancelled task ends
    finally:
        writer.close()
        ipc.stop()

    assert [r["result"] for r in replies] == [
        {"status": "scheduled"},
        {"status": "cancelled"},
    ]
    assert service.service.download_tasks == {}
    assert service.service.health({})["active_downloads"] == 0
    assert service.record().status == S.CANCELLED


# -- retry and the file at the destination (#69) -----------------------------

RETRIES = {
    "retry": ("retry_download", {"download_id": 1}),
    "retry-all": ("bulk_retry_downloads", {}),
}


def _add_with_file(service, status: DownloadStatus, written: int, on_disk: bytes):
    """Download 1, from a server with no ETag or Last-Modified, whose record
    says it wrote ``written`` bytes, and ``on_disk`` at its destination."""
    path = service.tmp_path / "file1"
    path.write_bytes(on_disk)
    service.database.add_download(
        Download(
            id=1,
            url="http://127.0.0.1:9/file1",
            output_path=path,
            status=status,
            downloaded_bytes=written,
        )
    )
    return path


@pytest.mark.parametrize("how", RETRIES)
@pytest.mark.parametrize("status", [S.CANCELLED, S.FAILED])
async def test_a_retry_starts_over_the_partial_file_its_download_wrote(
    service, how, status
) -> None:
    # A download cancelled or cut part-way keeps the partial file it wrote,
    # which it cannot resume with no validator: retry refused it as one that
    # 'cannot be safely resumed', and only deleting the file let it run. The
    # retry leaves the file to the downloader, told it is the download's own,
    # which writes over it only once the server sends the file: a retry that
    # removed it at once lost a whole file whose verify had failed, when the
    # link no longer served.
    path = _add_with_file(service, status, 5, b"12345")
    method, params = RETRIES[how]

    getattr(service.service, method)(params)
    await asyncio.sleep(0)

    assert path.read_bytes() == b"12345"
    assert service.downloader.started == [1]
    assert service.downloader.owned == [True]
    assert service.record().status == S.PENDING


@pytest.mark.parametrize("how", RETRIES)
@pytest.mark.parametrize("written", [0, 3], ids=["wrote-nothing", "another-size"])
async def test_a_retry_never_overwrites_a_file_its_download_did_not_write(
    service, how, written
) -> None:
    # A file at the destination of a download that failed before its first
    # byte, or one of another size than the bytes it wrote, is someone else's.
    path = _add_with_file(service, S.FAILED, written, b"users")
    method, params = RETRIES[how]

    reply = getattr(service.service, method)(params)
    await asyncio.sleep(0)

    assert path.read_bytes() == b"users"
    assert service.downloader.started == []
    assert service.record().status == S.FAILED
    if how == "retry":
        assert reply["error"]["code"] == 409
        assert "cannot be safely resumed" in reply["error"]["message"]
    else:
        assert reply["results"] == [
            {
                "download_id": 1,
                "status": "skipped",
                "reason": "destination file exists and cannot be safely resumed",
            }
        ]


RESUMES = {
    "resume": ("resume_download", {"download_id": 1}),
    "resume-all": ("bulk_resume_downloads", {}),
}


@pytest.mark.parametrize("how", RESUMES)
@pytest.mark.parametrize(
    ("written", "own"),
    [(5, True), (0, False), (3, False)],
    ids=["its-own", "wrote-nothing", "another-size"],
)
async def test_a_resume_tells_the_downloader_whether_the_file_is_its_own(
    service, how, written, own
) -> None:
    # A download paused part-way in one stream, from a server with no byte
    # ranges and no ETag or Last-Modified, keeps the partial file it wrote at
    # its destination: the resume left the downloader to refuse it as a file
    # that 'cannot be safely resumed', and the download failed (#69). It is
    # told the file is the download's own, as a retry tells it, and starts it
    # over; a file the download did not write is still not its own.
    path = _add_with_file(service, S.PAUSED, written, b"12345")
    method, params = RESUMES[how]

    getattr(service.service, method)(params)
    await asyncio.sleep(0)

    assert path.read_bytes() == b"12345"
    assert service.downloader.started == [1]
    assert service.downloader.owned == [own]


# -- every download (--all) --------------------------------------------------

# The downloads each --all takes, as before #15: pause takes the downloading
# ones only, of the two states the table lets pause.
BULK = {
    "bulk_pause_downloads": (C.PAUSE, {S.DOWNLOADING}),
    "bulk_resume_downloads": (C.RESUME, {S.PAUSED}),
    "bulk_retry_downloads": (C.RETRY, {S.FAILED, S.CANCELLED}),
}


@pytest.mark.parametrize("method", list(BULK))
async def test_all_takes_the_downloads_it_took_and_leaves_the_rest(
    service, method
) -> None:
    command, taken = BULK[method]
    ids = {status: number for number, status in enumerate(S, start=1)}
    for status, download_id in ids.items():
        service.add(status, download_id)
    before = {download_id: service.record(download_id) for download_id in ids.values()}

    reply = getattr(service.service, method)({})
    await asyncio.sleep(0)

    assert {r["download_id"] for r in reply["results"]} == {ids[s] for s in taken}
    assert reply["summary"]["eligible"] == len(taken)
    for status, download_id in ids.items():
        if status in taken:
            assert service.record(download_id).status == TARGET[command]
        else:
            assert service.record(download_id) == before[download_id]


# -- the CLI and the interactive app -----------------------------------------

# The issue's case first, then the other cancel the issue names.
SHOWN = [
    (C.PAUSE, S.COMPLETED),
    (C.CANCEL, S.COMPLETED),
    (C.CANCEL, S.VERIFIED),
    (C.RESUME, S.DOWNLOADING),
    (C.RETRY, S.COMPLETED),
]


@pytest.mark.parametrize(("command", "status"), SHOWN, ids=_ids(SHOWN))
async def test_the_cli_exits_non_zero_with_the_refusal(
    service, monkeypatch, command, status
) -> None:
    monkeypatch.setattr(cli, "client", api.ServiceAPI(service.send))
    service.add(status)
    before = service.record()

    result = CliRunner().invoke(cli.app, [command.value, "1"])

    assert result.exit_code == 1, result.output
    assert f"Error: {_refusal(command, status)}" in result.output
    assert service.record() == before


async def test_the_cli_pauses_a_downloading_download(service, monkeypatch) -> None:
    monkeypatch.setattr(cli, "client", api.ServiceAPI(service.send))
    service.add(S.DOWNLOADING)

    result = CliRunner().invoke(cli.app, ["pause", "1"])

    assert result.exit_code == 0, result.output
    assert "Paused download 1" in result.output
    assert service.record().status == S.PAUSED


@pytest.mark.parametrize(("command", "status"), SHOWN, ids=_ids(SHOWN))
async def test_the_app_shows_the_refusal(service, command, status) -> None:
    async def send(method: str, params: dict):
        return service.send(method, params)

    class Producer:
        api = api.AsyncServiceAPI(send)

    service.add(status)
    before = service.record()
    parsed = ParsedCommand(
        raw=f"{command.value} 1", command=command.value, args=["1"]
    )

    feedback = await CommandExecutor(Producer()).execute(parsed, None)

    assert _refusal(command, status) in feedback.plain
    assert service.record() == before
