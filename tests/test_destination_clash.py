"""Two downloads to one destination never both complete into one file (#41).

Two downloads to the same path, submitted while neither had its file, were
both taken and both ended completed with their own sizes, while the file held
only the one that ended last: the "File already exists" check runs when a
download starts, before either has written its file. The service now looks at
the destinations of the downloads that may still write (pending, downloading,
verifying or paused) when it takes one. A file named that another holds is
refused, naming that download. A URL's file name that another holds (no
``-o``, an ``-o`` folder, every URL of ``download -i``) is saved under the
first free numbered name, ``setup (1).bin``, and the reply says so. A retry or
a resume whose destination another holds is refused too. A download started
after the first one finished still fails with "File already exists". The
service, the downloader and the database are the real ones, and the files come
from a local server.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from rich.console import Console
from typer.testing import CliRunner

import forgedl.api as api
import forgedl.cli as cli
from forgedl.database import DownloadDatabase
from forgedl.downloader import DownloadManager
from forgedl.interactive.app import CommandExecutor, InteractiveDashboard
from forgedl.interactive.app_state import AppState
from forgedl.interactive.command_interface import ParsedCommand
from forgedl.models import Download, DownloadConfig, DownloadStatus
from forgedl.service.download_handler import DownloadService
from forgedl.service.lifecycle import ServiceLifecycle

from .browser_server import FileServer

# Two files of different sizes, as the issue's big.bin and med.bin.
BIG = bytes(range(256)) * 160
MED = bytes(reversed(range(256))) * 40

FILES = {
    "/big.bin": BIG,
    "/med.bin": MED,
    "/v1/setup.bin": BIG,
    "/v2/setup.bin": MED,
}

HOLDING = [
    DownloadStatus.PENDING,
    DownloadStatus.DOWNLOADING,
    DownloadStatus.VERIFYING,
    DownloadStatus.PAUSED,
]
ENDED = [
    DownloadStatus.COMPLETED,
    DownloadStatus.VERIFIED,
    DownloadStatus.FAILED,
    DownloadStatus.CANCELLED,
]


@pytest.fixture
def server():
    files = FileServer(dict(FILES)).start()
    yield files
    files.stop()


@pytest.fixture
async def service(request, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """The service, its downloads in one stream, or in chunks of 16 KiB with
    ``indirect`` 4."""
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("XDG_DATA_HOME", str(tmp_path / "data"))
    running = DownloadService(ServiceLifecycle(str(tmp_path / "run")))
    running.database = DownloadDatabase(tmp_path / "forgedl.db")
    running.database.connect()
    running.config = DownloadConfig(
        retry_attempts=0,
        max_concurrent_chunks_per_file=getattr(request, "param", 1),
        chunk_size=16 * 1024,
        min_file_size=1024,
        min_chunk_size=1024,
    )
    # Made and configured as the service's start makes its own.
    running.download_manager = DownloadManager(
        progress_callback=running._create_progress_callbacks(),
        database=running.database,
    )
    running._configure_download_manager()
    yield running
    await asyncio.gather(*running.download_tasks.values(), return_exceptions=True)
    running.database.close()


async def _finished(service: DownloadService, download_id: int) -> Download:
    task = service.download_tasks.get(download_id)
    if task is not None:
        await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), 10)
    return service.database.get_download(download_id)


def _record(
    service: DownloadService,
    download_id: int,
    url: str,
    path: Path,
    status: DownloadStatus,
) -> None:
    """A download's record in ``status``, with no task running for it."""
    service.database.add_download(
        Download(id=download_id, url=url, output_path=path, status=status)
    )


def _held(path: Path | str, download_id: int, status: str = "pending") -> str:
    return f"{path} is already the destination of download {download_id} ({status})"


def _cli(service: DownloadService, monkeypatch: pytest.MonkeyPatch) -> None:
    """The CLI, its requests answered by ``service``."""

    def send(method: str, params: dict):
        return True, getattr(service, method.lower())(params), None

    monkeypatch.setattr(cli, "console", Console(width=400, color_system=None))
    monkeypatch.setattr(cli, "client", api.ServiceAPI(send))
    monkeypatch.setattr(api, "get_lifecycle", lambda: None)
    monkeypatch.setattr(api, "ensure_service", lambda *args, **kwargs: True)
    monkeypatch.setattr(api, "is_running", lambda *args: True)


# -- submitted together -------------------------------------------------------
@pytest.mark.parametrize("service", [1, 4], indirect=True, ids=["serial", "chunks"])
async def test_a_file_named_twice_at_once_is_refused_the_second_time(
    service, server, tmp_path
) -> None:
    # The issue's steps: forgedl download URL/big.bin -o same.bin and, at
    # once, forgedl download URL/med.bin -o same.bin. Both ended completed;
    # same.bin held big.bin only.
    target = tmp_path / "same.bin"

    first = service.add_download(
        {"url": server.url("/big.bin"), "output_path": str(target)}
    )
    second = service.add_download(
        {"url": server.url("/med.bin"), "output_path": str(target)}
    )
    record = await _finished(service, first["download_id"])

    assert second == {"error": {"code": 409, "message": _held(target, 1)}}
    assert record.status == DownloadStatus.COMPLETED, record.error
    assert [d.id for d in service.database.list_downloads()] == [1]
    assert target.read_bytes() == BIG


@pytest.mark.parametrize("service", [1, 4], indirect=True, ids=["serial", "chunks"])
async def test_two_urls_of_one_name_into_a_folder_save_two_files(
    service, server, tmp_path
) -> None:
    folder = tmp_path / "d"
    folder.mkdir()

    first = service.add_download(
        {"url": server.url("/v1/setup.bin"), "output_path": str(folder)}
    )
    second = service.add_download(
        {"url": server.url("/v2/setup.bin"), "output_path": str(folder)}
    )
    records = [await _finished(service, r["download_id"]) for r in (first, second)]

    assert first["output_path"] == str(folder / "setup.bin")
    assert "note" not in first
    assert second["output_path"] == str(folder / "setup (1).bin")
    assert second["note"] == (
        f"{_held(folder / 'setup.bin', 1)}: saved as setup (1).bin"
    )
    # Each completed record has a file of its own, of its own size.
    for record, payload in zip(records, (BIG, MED), strict=True):
        assert record.status == DownloadStatus.COMPLETED, record.error
        assert record.output_path.read_bytes() == payload
        assert record.downloaded_bytes == len(payload)
        assert record.output_path.stat().st_size == len(payload)


@pytest.mark.parametrize("status", HOLDING, ids=lambda status: status.value)
async def test_a_download_that_may_still_write_holds_its_destination(
    service, server, tmp_path, status
) -> None:
    folder = tmp_path / "d"
    folder.mkdir()
    held = folder / "setup.bin"
    _record(service, 1, server.url("/v1/setup.bin"), held, status)

    named = service.add_download(
        {"url": server.url("/v2/setup.bin"), "output_path": str(held)}
    )
    into_folder = service.add_download(
        {"url": server.url("/v2/setup.bin"), "output_path": str(folder)}
    )
    await _finished(service, into_folder["download_id"])

    clash = _held(held, 1, status.value)
    assert named == {"error": {"code": 409, "message": clash}}
    assert into_folder["note"] == f"{clash}: saved as setup (1).bin"
    assert (folder / "setup (1).bin").read_bytes() == MED
    assert not held.exists()


@pytest.mark.parametrize("status", ENDED, ids=lambda status: status.value)
async def test_an_ended_download_holds_no_destination(
    service, server, tmp_path, status
) -> None:
    # Its file is gone: a new download may save there.
    target = tmp_path / "same.bin"
    _record(service, 1, server.url("/big.bin"), target, status)

    reply = service.add_download(
        {"url": server.url("/med.bin"), "output_path": str(target)}
    )
    record = await _finished(service, reply["download_id"])

    assert reply["output_path"] == str(target)
    assert "note" not in reply
    assert record.status == DownloadStatus.COMPLETED, record.error
    assert target.read_bytes() == MED


async def test_one_file_however_its_path_is_written(
    service, server, tmp_path, monkeypatch
) -> None:
    monkeypatch.chdir(tmp_path)
    home = tmp_path / "home"
    home.mkdir()

    service.add_download({"url": server.url("/v1/setup.bin")})
    service.add_download({"url": server.url("/big.bin"), "output_path": "~/x.bin"})
    refused = [
        service.add_download({"url": server.url("/med.bin"), "output_path": given})
        for given in (str(tmp_path / "setup.bin"), "./setup.bin", str(home / "x.bin"))
    ]
    for download_id in (1, 2):
        await _finished(service, download_id)

    assert [r["error"]["message"] for r in refused] == [
        _held(tmp_path / "setup.bin", 1),
        _held("setup.bin", 1),
        _held(home / "x.bin", 2),
    ]


async def test_the_free_name_passes_files_and_downloads_in_the_way(
    service, server, tmp_path, monkeypatch
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "setup (1).bin").write_bytes(b"mine")

    replies = [
        service.add_download({"url": server.url(path)})
        for path in ("/v1/setup.bin", "/v2/setup.bin", "/v1/setup.bin")
    ]
    for download_id in (1, 2, 3):
        await _finished(service, download_id)

    assert [r["output_path"] for r in replies] == [
        "setup.bin",
        "setup (2).bin",
        "setup (3).bin",
    ]
    assert replies[2]["note"] == f"{_held('setup.bin', 1)}: saved as setup (3).bin"
    assert (tmp_path / "setup (1).bin").read_bytes() == b"mine"
    assert (tmp_path / "setup (2).bin").read_bytes() == MED


# -- after the first ended ----------------------------------------------------
@pytest.mark.parametrize("named", [True, False], ids=["file", "folder"])
async def test_a_download_after_the_first_finished_still_fails_as_file_exists(
    service, server, tmp_path, named
) -> None:
    folder = tmp_path / "d"
    folder.mkdir()
    target = folder / "setup.bin"
    given = str(target if named else folder)

    first = service.add_download({"url": server.url("/v1/setup.bin"), "output_path": given})
    await _finished(service, first["download_id"])
    second = service.add_download(
        {"url": server.url("/v2/setup.bin"), "output_path": given}
    )
    record = await _finished(service, second["download_id"])

    assert second["output_path"] == str(target)
    assert "note" not in second
    assert record.status == DownloadStatus.FAILED
    assert record.error == (
        f"File already exists and cannot be safely resumed: {target}"
    )
    assert target.read_bytes() == BIG


# -- a retry or a resume --------------------------------------------------------
@pytest.mark.parametrize(
    ("command", "status"),
    [
        ("retry", DownloadStatus.FAILED),
        ("retry", DownloadStatus.CANCELLED),
        ("resume", DownloadStatus.PAUSED),
    ],
    ids=["retry-failed", "retry-cancelled", "resume"],
)
async def test_a_retry_or_a_resume_to_a_held_file_is_refused(
    service, server, tmp_path, command, status
) -> None:
    # Download 2 was taken while download 1 had ended (a resume: two records
    # from before the service looked).
    target = tmp_path / "same.bin"
    _record(service, 1, server.url("/big.bin"), target, status)
    _record(service, 2, server.url("/med.bin"), target, DownloadStatus.PENDING)

    reply = getattr(service, f"{command}_download")({"download_id": 1})

    assert reply == {
        "error": {"code": 409, "message": f"Cannot {command}: {_held(target, 2)}"}
    }
    assert service.database.get_download(1).status == status
    assert 1 not in service.download_tasks


async def test_bulk_retry_retries_one_of_two_downloads_to_one_file(
    service, server, tmp_path
) -> None:
    target = tmp_path / "same.bin"
    _record(service, 1, server.url("/big.bin"), target, DownloadStatus.FAILED)
    _record(service, 2, server.url("/med.bin"), target, DownloadStatus.FAILED)

    reply = service.bulk_retry_downloads({})
    results = {r["download_id"]: r for r in reply["results"]}
    retried = next(i for i, r in results.items() if r["status"] == "submitted")
    other = 3 - retried
    record = await _finished(service, retried)

    assert reply["summary"]["submitted"] == 1
    assert results[other] == {
        "download_id": other,
        "status": "skipped",
        "reason": _held(target, retried),
    }
    assert record.status == DownloadStatus.COMPLETED, record.error
    assert target.read_bytes() == (BIG if retried == 1 else MED)


async def test_bulk_resume_resumes_neither_of_two_paused_to_one_file(
    service, server, tmp_path
) -> None:
    # Each holds the file the other would write, and names the other.
    target = tmp_path / "same.bin"
    _record(service, 1, server.url("/big.bin"), target, DownloadStatus.PAUSED)
    _record(service, 2, server.url("/med.bin"), target, DownloadStatus.PAUSED)

    reply = service.bulk_resume_downloads({})

    assert sorted(reply["results"], key=lambda r: r["download_id"]) == [
        {"download_id": 1, "status": "skipped", "reason": _held(target, 2, "paused")},
        {"download_id": 2, "status": "skipped", "reason": _held(target, 1, "paused")},
    ]
    assert service.download_tasks == {}


# -- the CLI and the app --------------------------------------------------------
@pytest.mark.parametrize(
    "second", ["/v2/setup.bin", "/v1/setup.bin"], ids=["two-folders", "one-url-twice"]
)
async def test_download_i_with_two_urls_of_one_name_saves_two_files(
    service, server, tmp_path, monkeypatch, second
) -> None:
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.chdir(work)
    _cli(service, monkeypatch)
    urls = [server.url("/v1/setup.bin"), server.url(second)]
    (tmp_path / "urls.txt").write_text("\n".join(urls) + "\n", encoding="utf-8")

    added = CliRunner().invoke(cli.app, ["download", "-i", str(tmp_path / "urls.txt")])
    records = [await _finished(service, download_id) for download_id in (1, 2)]

    assert added.exit_code == 0, added.output
    lines = added.output.splitlines()
    assert f"Submitted  ID 1: {urls[0]}  →  {work / 'setup.bin'}" in lines
    assert f"Submitted  ID 2: {urls[1]}  →  {work / 'setup (1).bin'}" in lines
    assert f"           {_held(work / 'setup.bin', 1)}: saved as setup (1).bin" in lines
    assert [r.status for r in records] == [DownloadStatus.COMPLETED] * 2
    assert (work / "setup.bin").read_bytes() == BIG
    assert (work / "setup (1).bin").read_bytes() == (MED if "v2" in second else BIG)


async def test_download_o_of_a_file_another_download_holds_is_refused(
    service, server, tmp_path, monkeypatch
) -> None:
    _cli(service, monkeypatch)
    target = tmp_path / "same.bin"
    big, med = server.url("/big.bin"), server.url("/med.bin")

    first = CliRunner().invoke(cli.app, ["download", big, "-o", str(target)])
    second = CliRunner().invoke(cli.app, ["download", med, "-o", str(target)])
    await _finished(service, 1)

    assert first.exit_code == 0, first.output
    assert second.exit_code == 1, second.output
    assert f"Failed     {med}: {_held(target, 1)}" in second.output.splitlines()
    assert target.read_bytes() == BIG


async def test_the_app_says_the_free_name_and_the_refusal(
    service, server, tmp_path, monkeypatch
) -> None:
    monkeypatch.chdir(tmp_path)

    async def send(method: str, params: dict):
        return True, getattr(service, method.lower())(params), None

    class Producer:
        api = api.AsyncServiceAPI(send)

    dashboard = InteractiveDashboard(app_state=AppState())
    executor = CommandExecutor(Producer())
    one, two = server.url("/v1/setup.bin"), server.url("/v2/setup.bin")
    for args in ([one, two], [two, "-o", "setup.bin"]):
        parsed = ParsedCommand(raw="download", command="download", args=args)
        dashboard._emit_feedback(await executor.execute(parsed, None))
    for download_id in (1, 2):
        await _finished(service, download_id)

    drawn = dashboard._render(dashboard.state.snapshot).plain.splitlines()
    assert drawn[drawn.index("Output:") + 1 :] == [
        "Added 2 download(s).",
        f"{_held(tmp_path / 'setup.bin', 1)}: saved as setup (1).bin",
        "Added 0 download(s).",
        f"Error: {_held(tmp_path / 'setup.bin', 1)}",
    ]
