"""``download URL -o DIR``, DIR an existing folder, saves into it (#54).

The downloader took a folder that exists for a file in the way (a folder's
size is not 0), so the download failed at once with "File already exists and
cannot be safely resumed: DIR", which never said DIR was a folder. The service
now saves the file in the folder under the URL's file name, as ``-o
~/Downloads`` does in other tools, and its reply names that file. A file of
that name already in the folder is refused as any other file in the way. The
service and the downloader here are the real ones, on a real database, and the
file comes from a local server.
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
from forgedl.models import Download, DownloadConfig, DownloadStatus
from forgedl.service.download_handler import DownloadService
from forgedl.service.lifecycle import ServiceLifecycle

from .browser_server import FileServer

PAYLOAD = bytes(range(256)) * 40


@pytest.fixture
def server():
    files = FileServer({"/files/a.bin": PAYLOAD}).start()
    yield files
    files.stop()


@pytest.fixture
async def service(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("XDG_DATA_HOME", str(tmp_path / "data"))
    running = DownloadService(ServiceLifecycle(str(tmp_path / "run")))
    running.database = DownloadDatabase(tmp_path / "forgedl.db")
    running.database.connect()
    running.config = DownloadConfig(retry_attempts=0)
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


async def test_a_folder_given_saves_the_file_in_it(service, server, tmp_path) -> None:
    folder = tmp_path / "d"
    folder.mkdir()

    reply = service.add_download(
        {"url": server.url("/files/a.bin"), "output_path": str(folder)}
    )
    record = await _finished(service, reply["download_id"])

    assert reply["output_path"] == str(folder / "a.bin")
    assert record.status == DownloadStatus.COMPLETED, record.error
    assert record.output_path == folder / "a.bin"
    assert (folder / "a.bin").read_bytes() == PAYLOAD


async def test_a_file_of_that_name_in_the_folder_is_refused(
    service, server, tmp_path
) -> None:
    folder = tmp_path / "d"
    folder.mkdir()
    (folder / "a.bin").write_bytes(b"mine")

    reply = service.add_download(
        {"url": server.url("/files/a.bin"), "output_path": str(folder)}
    )
    record = await _finished(service, reply["download_id"])

    assert record.status == DownloadStatus.FAILED
    assert record.error == (
        f"File already exists and cannot be safely resumed: {folder / 'a.bin'}"
    )
    assert (folder / "a.bin").read_bytes() == b"mine"


async def test_a_file_path_is_kept_as_given(service, server, tmp_path) -> None:
    target = tmp_path / "d" / "named.bin"

    reply = service.add_download(
        {"url": server.url("/files/a.bin"), "output_path": str(target)}
    )
    record = await _finished(service, reply["download_id"])

    assert reply["output_path"] == str(target)
    assert record.status == DownloadStatus.COMPLETED, record.error
    assert target.read_bytes() == PAYLOAD


async def test_a_request_with_no_destination_names_the_urls_file(
    service, server, tmp_path, monkeypatch
) -> None:
    # The service took the empty path for its own folder, '.', so the download
    # failed as 'File already exists' (#53).
    monkeypatch.chdir(tmp_path)

    reply = service.add_download({"url": server.url("/files/a.bin")})
    record = await _finished(service, reply["download_id"])

    assert reply["output_path"] == "a.bin"
    assert record.status == DownloadStatus.COMPLETED, record.error
    assert (tmp_path / "a.bin").read_bytes() == PAYLOAD


async def test_an_existing_file_given_is_still_refused(
    service, server, tmp_path
) -> None:
    target = tmp_path / "named.bin"
    target.write_bytes(b"mine")

    reply = service.add_download(
        {"url": server.url("/files/a.bin"), "output_path": str(target)}
    )
    record = await _finished(service, reply["download_id"])

    assert record.status == DownloadStatus.FAILED
    assert record.error == (
        f"File already exists and cannot be safely resumed: {target}"
    )
    assert target.read_bytes() == b"mine"


async def test_the_cli_names_the_file_and_info_shows_it_saved(
    service, server, tmp_path, monkeypatch
) -> None:
    # The issue's steps: mkdir d; forgedl download URL -o d; forgedl info 1.
    folder = tmp_path / "d"
    folder.mkdir()
    url = server.url("/files/a.bin")

    def send(method: str, params: dict):
        return True, getattr(service, method.lower())(params), None

    monkeypatch.setattr(cli, "console", Console(width=400, color_system=None))
    monkeypatch.setattr(cli, "client", api.ServiceAPI(send))
    monkeypatch.setattr(api, "get_lifecycle", lambda: None)
    monkeypatch.setattr(api, "ensure_service", lambda *args, **kwargs: True)
    monkeypatch.setattr(api, "is_running", lambda *args: True)

    added = CliRunner().invoke(cli.app, ["download", url, "-o", str(folder)])
    await _finished(service, 1)
    shown = CliRunner().invoke(cli.app, ["info", "1"])

    assert added.exit_code == 0, added.output
    assert f"ID 1: {url}  →  {folder / 'a.bin'}" in added.output
    assert shown.exit_code == 0, shown.output
    assert f"Destination: {folder / 'a.bin'}" in shown.output
    assert "Status: completed" in shown.output
    assert (folder / "a.bin").read_bytes() == PAYLOAD


async def test_verify_all_skips_a_download_refused_as_a_folder(
    service, server, tmp_path, monkeypatch
) -> None:
    # #77: mkdir d; forgedl download URL -o d; forgedl verify --all --yes. With
    # the URL's file name a folder in d, the download is refused as a folder,
    # and verify --all listed it as 'Error — Cannot read file: [Errno 21] Is a
    # directory' and exited 1. It has no file of its own, so it is skipped.
    folder = tmp_path / "d"
    (folder / "a.bin").mkdir(parents=True)
    url = server.url("/files/a.bin")

    def send(method: str, params: dict):
        return True, getattr(service, method.lower())(params), None

    monkeypatch.setattr(cli, "console", Console(width=400, color_system=None))
    monkeypatch.setattr(cli, "client", api.ServiceAPI(send))
    monkeypatch.setattr(api, "get_lifecycle", lambda: None)
    monkeypatch.setattr(api, "ensure_service", lambda *args, **kwargs: True)
    monkeypatch.setattr(api, "is_running", lambda *args: True)

    added = CliRunner().invoke(cli.app, ["download", url, "-o", str(folder)])
    record = await _finished(service, 1)
    checked = CliRunner().invoke(cli.app, ["verify", "--all", "--yes"])

    assert added.exit_code == 0, added.output
    assert record.status == DownloadStatus.FAILED
    assert "Destination is a folder, not a file" in record.error
    assert checked.exit_code == 0, checked.output
    assert (
        "ID 1: Skipped — the download failed and its destination is not a file"
    ) in checked.output.splitlines()
    assert "Errno 21" not in checked.output


async def test_verify_names_a_download_refused_as_a_folder_as_not_a_file(
    service, server, tmp_path, monkeypatch
) -> None:
    # #77: mkdir -p d/a.bin; forgedl download URL/a.bin -o d; forgedl verify 1.
    # verify printed 'Cannot read destination file for verification: [Errno 21]
    # Is a directory: ...' and 'Actual size: 4,096 bytes', the folder's own
    # size, while verify --all says 'its destination is not a file'. verify
    # says so too, gives no size and exits 1; verify --all still skips it.
    folder = tmp_path / "d"
    (folder / "a.bin").mkdir(parents=True)
    url = server.url("/files/a.bin")

    def send(method: str, params: dict):
        return True, getattr(service, method.lower())(params), None

    monkeypatch.setattr(cli, "console", Console(width=400, color_system=None))
    monkeypatch.setattr(cli, "client", api.ServiceAPI(send))
    monkeypatch.setattr(api, "get_lifecycle", lambda: None)
    monkeypatch.setattr(api, "ensure_service", lambda *args, **kwargs: True)
    monkeypatch.setattr(api, "is_running", lambda *args: True)

    added = CliRunner().invoke(cli.app, ["download", url, "-o", str(folder)])
    record = await _finished(service, 1)
    verified = CliRunner().invoke(cli.app, ["verify", "1"])
    checked = CliRunner().invoke(cli.app, ["verify", "--all", "--yes"])

    assert added.exit_code == 0, added.output
    assert record.status == DownloadStatus.FAILED
    assert verified.exit_code == 1, verified.output
    assert verified.output.splitlines() == [
        "✗ Download 1 verification failed: Destination is not a file: "
        f"{folder / 'a.bin'}"
    ]
    assert service.database.get_download(1).verification_error == (
        f"Destination is not a file: {folder / 'a.bin'}"
    )
    assert checked.exit_code == 0, checked.output
    assert (
        "ID 1: Skipped — the download failed and its destination is not a file"
    ) in checked.output.splitlines()


@pytest.mark.parametrize("from_file", [False, True], ids=["url", "input-file"])
async def test_the_cli_without_o_never_saves_in_a_folder_of_the_urls_name(
    service, tmp_path, monkeypatch, from_file
) -> None:
    # #77: forgedl download http://host/same, with ./same a folder, saved the
    # file as same/same: the CLI sent the URL's name as the destination, which
    # the service read as a folder to save in. The CLI now sends its own folder
    # (#37), as with '-o .', and the service refuses the folder in the way.
    work = tmp_path / "work"
    (work / "same").mkdir(parents=True)
    server = FileServer({"/same": PAYLOAD}).start()
    url = server.url("/same")
    sent: list[dict] = []

    def send(method: str, params: dict):
        sent.append(params)
        return True, getattr(service, method.lower())(params), None

    monkeypatch.chdir(work)
    monkeypatch.setattr(cli, "console", Console(width=400, color_system=None))
    monkeypatch.setattr(cli, "client", api.ServiceAPI(send))
    monkeypatch.setattr(api, "get_lifecycle", lambda: None)
    monkeypatch.setattr(api, "ensure_service", lambda *args, **kwargs: True)
    monkeypatch.setattr(api, "is_running", lambda *args: True)
    if from_file:
        (tmp_path / "urls.txt").write_text(f"{url}\n", encoding="utf-8")
        args = ["download", "-i", str(tmp_path / "urls.txt")]
    else:
        args = ["download", url]

    try:
        added = CliRunner().invoke(cli.app, args)
        record = await _finished(service, 1)
    finally:
        server.stop()

    assert added.exit_code == 0, added.output
    assert list((work / "same").iterdir()) == []
    assert record.status == DownloadStatus.FAILED
    assert record.error == f"Destination is a folder, not a file: {work / 'same'}"
    assert record.output_path == work / "same"
    assert f"ID 1: {url}  →  {work / 'same'}\n" in added.output
    assert sent == [{"url": url, "output_path": str(work)}]


@pytest.mark.parametrize("chunks", [1, 4], ids=["serial", "parallel"])
async def test_the_downloader_names_a_folder_as_a_folder(
    server, tmp_path, monkeypatch, chunks
) -> None:
    # A record whose destination became a folder (one added before the
    # service saved into folders, say) is refused naming the folder.
    monkeypatch.setenv("XDG_DATA_HOME", str(tmp_path / "data"))
    folder = tmp_path / "d"
    folder.mkdir()
    download = Download(
        id=1, url=server.url("/files/a.bin"), output_path=folder, etag='"e"'
    )
    manager = DownloadManager()
    manager.set_max_concurrent_chunks(chunks)

    with pytest.raises(IsADirectoryError, match="Destination is a folder, not a file"):
        await manager.download(download, DownloadConfig(retry_attempts=0))

    assert list(folder.iterdir()) == []
