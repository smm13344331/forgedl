"""A URL's encoded slash (``%2F``) never saves a download outside its folder (#84).

The file name a download takes from its URL was decoded after it was cut from
the path, so ``..%2Fescaped.bin`` named ``../escaped.bin``, a file beside the
folder, and ``%2Ftmp%2Fx`` named ``/tmp/x``, at the absolute path the URL
gave. The name is now one name in its folder. These run the issue's three
commands through the CLI, against the real service and downloader on a real
database, with the file from a local server, and look at every path made.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from urllib.parse import quote

import pytest
from rich.console import Console
from typer.testing import CliRunner

import forgedl.api as api
import forgedl.cli as cli
from forgedl.database import DownloadDatabase
from forgedl.downloader import DownloadManager
from forgedl.models import Download, DownloadConfig, DownloadStatus
from forgedl.service.download_handler import DownloadService
from forgedl.service.lifecycle import ServiceLifecycle

from .browser_server import FileServer

PAYLOAD = b"forgedl-84 " * 32


@pytest.fixture
async def service(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    # The service keeps its own files apart from the folder the commands run
    # in, so the test sees every path a download makes there.
    own = tmp_path / "service"
    (own / "home").mkdir(parents=True)
    monkeypatch.setenv("HOME", str(own / "home"))
    monkeypatch.setenv("XDG_DATA_HOME", str(own / "data"))
    running = DownloadService(ServiceLifecycle(str(own / "run")))
    running.database = DownloadDatabase(own / "forgedl.db")
    running.database.connect()
    running.config = DownloadConfig(retry_attempts=0)
    running.download_manager = DownloadManager(
        progress_callback=running._create_progress_callbacks(),
        database=running.database,
    )
    running._configure_download_manager()
    yield running
    await asyncio.gather(*running.download_tasks.values(), return_exceptions=True)
    running.database.close()


@pytest.fixture
def cli_on(service, monkeypatch):
    """The CLI, talking to ``service`` in this process."""

    def send(method: str, params: dict):
        return True, getattr(service, method.lower())(params), None

    monkeypatch.setattr(cli, "console", Console(width=400, color_system=None))
    monkeypatch.setattr(cli, "client", api.ServiceAPI(send))
    monkeypatch.setattr(api, "get_lifecycle", lambda: None)
    monkeypatch.setattr(api, "ensure_service", lambda *args, **kwargs: True)
    monkeypatch.setattr(api, "is_running", lambda *args: True)

    def run(*args: str) -> str:
        result = CliRunner().invoke(cli.app, list(args))
        assert result.exit_code == 0, result.output
        return result.output

    return run


async def _finished(service: DownloadService, download_id: int) -> Download:
    task = service.download_tasks.get(download_id)
    if task is not None:
        await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), 10)
    return service.database.get_download(download_id)


def _every_path(folder: Path) -> set[str]:
    return {str(path.relative_to(folder)) for path in folder.rglob("*")}


async def test_the_issues_three_commands_save_inside_their_folders(
    service, cli_on, tmp_path, monkeypatch
) -> None:
    # The issue's steps, in an empty folder: mkdir d; download ..%2Fescaped.bin;
    # download ..%2Fescaped2.bin -o d; download %2F<folder>%2Fforgedl-absolute.bin
    # -o d; list; info. The absolute folder is one under this test's own, so a
    # regression writes nowhere else on the machine.
    area = tmp_path / "area"
    work = area / "work"
    (work / "d").mkdir(parents=True)
    absolute = area / "outside" / "forgedl-absolute.bin"
    paths = {
        "/..%2Fescaped.bin": PAYLOAD,
        "/..%2Fescaped2.bin": PAYLOAD,
        "/" + quote(str(absolute), safe=""): PAYLOAD,
    }
    server = FileServer(paths).start()
    monkeypatch.chdir(work)
    try:
        urls = [server.url(path) for path in paths]
        first = cli_on("download", urls[0])
        second = cli_on("download", urls[1], "-o", "d")
        third = cli_on("download", urls[2], "-o", "d")
        records = [await _finished(service, n) for n in (1, 2, 3)]
        listed = cli_on("list")
        shown = [cli_on("info", str(n)) for n in (1, 2, 3)]
    finally:
        server.stop()

    expected = ["escaped.bin", "d/escaped2.bin", "d/forgedl-absolute.bin"]
    commands = zip(
        urls, (first, second, third), records, shown, expected, strict=True
    )
    for n, (url, added, record, info, path) in enumerate(commands, start=1):
        # The CLI sends the absolute path in the folder it runs in (#37).
        saved = work / path
        assert f"ID {n}: {url}  →  {saved}\n" in added
        assert record.status == DownloadStatus.COMPLETED, record.error
        assert record.output_path == saved
        assert saved.parent == (work if n == 1 else work / "d")
        assert f"Destination: {saved}\n" in info
        assert f" {saved} " in listed
        assert saved.read_bytes() == PAYLOAD
    assert ".." not in listed
    assert str(absolute) not in listed
    # Nothing was made beside the folder, above it, or at the absolute path.
    assert _every_path(area) == {
        "work",
        "work/escaped.bin",
        "work/d",
        "work/d/escaped2.bin",
        "work/d/forgedl-absolute.bin",
    }


async def test_a_request_with_no_destination_is_never_read_as_a_folder(
    service, tmp_path, monkeypatch
) -> None:
    # A URL whose name is a folder in the service's own folder, or ~ (the home
    # folder, when expanded), still saves as one file in the service's folder.
    work = tmp_path / "work"
    (work / "same").mkdir(parents=True)
    server = FileServer({"/same": PAYLOAD, "/~": PAYLOAD}).start()
    monkeypatch.chdir(work)
    try:
        named = service.add_download({"url": server.url("/same")})
        home = service.add_download({"url": server.url("/~")})
        first = await _finished(service, named["download_id"])
        second = await _finished(service, home["download_id"])
    finally:
        server.stop()

    assert (named["output_path"], home["output_path"]) == ("same", "_")
    assert first.status == DownloadStatus.FAILED  # the folder is in the way
    assert list((work / "same").iterdir()) == []
    assert second.status == DownloadStatus.COMPLETED, second.error
    assert (work / "_").read_bytes() == PAYLOAD
    assert list((tmp_path / "service" / "home").iterdir()) == []


async def test_the_cli_without_o_never_saves_in_the_home_folder(
    service, cli_on, tmp_path, monkeypatch
) -> None:
    # download http://host/~ sent the name ~, which the service took for the
    # home folder and saved in as ~/~.
    work = tmp_path / "work"
    work.mkdir()
    server = FileServer({"/~": PAYLOAD}).start()
    monkeypatch.chdir(work)
    try:
        added = cli_on("download", server.url("/~"))
        record = await _finished(service, 1)
    finally:
        server.stop()

    assert f"ID 1: {server.url('/~')}  →  {work / '_'}\n" in added
    assert record.status == DownloadStatus.COMPLETED, record.error
    assert (work / "_").read_bytes() == PAYLOAD
    assert list((tmp_path / "service" / "home").iterdir()) == []
