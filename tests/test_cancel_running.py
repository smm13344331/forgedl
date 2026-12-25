"""Cancel of a running download, end to end (#38).

The real service runs as its own process, with the real downloader, against a
local server that sends the file slowly. The CLI's commands reach it as a
user's do: ``cancel`` while the download runs, ``info`` once its task has
ended, then ``retry``, which finishes the file; and ``download --watch`` of a
download cancelled from another terminal (#77).
"""

from __future__ import annotations

import threading
import time

import pytest
from rich.console import Console
from typer.testing import CliRunner

import forgedl.cli as cli
from forgedl import api

from .browser_server import FileServer

# 1 MiB at 256 KiB a second: four seconds to download, time enough to cancel.
DATA = bytes(i % 251 for i in range(1024 * 1024))


@pytest.fixture
def slow_server():
    files = FileServer({"/slow.bin": DATA}, rate=256 * 1024).start()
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


def _transferring(server: FileServer) -> bool:
    """Whether the download has asked for the file's bytes, past the range
    probe."""
    return any(
        r.method == "GET" and r.headers.get("Range") != "bytes=0-0"
        for r in server.requests_for("/slow.bin")
    )


def test_cancel_of_a_running_download_ends_cancelled_and_retry_finishes_it(
    slow_server, service, tmp_path
):
    destination = tmp_path / "slow.bin"
    added = service.add(slow_server.url("/slow.bin"), destination)
    _until(lambda: _transferring(slow_server), "downloading")
    assert service.info(added.download_id).status == "downloading"

    cancelled = CliRunner().invoke(cli.app, ["cancel", str(added.download_id)])
    _until(lambda: service.health().active_downloads == 0, "ended")
    shown = CliRunner().invoke(cli.app, ["info", str(added.download_id)])

    assert cancelled.exit_code == 0, cancelled.output
    assert f"Cancelled download {added.download_id}" in cancelled.output
    assert shown.exit_code == 0, shown.output
    assert "Status: cancelled" in shown.output
    assert "Error: Cancelled by user" in shown.output

    retried = CliRunner().invoke(cli.app, ["retry", str(added.download_id)])

    assert retried.exit_code == 0, retried.output
    assert f"Scheduled retry for download {added.download_id}" in retried.output
    _until(
        lambda: service.info(added.download_id).status == "completed",
        "completed",
        timeout=40,
    )
    assert destination.read_bytes() == DATA


def test_watch_ends_a_download_cancelled_elsewhere_as_cancelled(
    slow_server, service, tmp_path, monkeypatch
):
    # #77: forgedl download -w URL, then forgedl cancel 1 in another terminal.
    # The watch ended the download as a red 'ID 1: FAILED: Cancelled by user'
    # though it was cancelled, not failed.
    monkeypatch.setattr(cli, "console", Console(width=200, color_system=None))
    cancels = []

    def cancel_from_another_terminal() -> None:
        _until(lambda: _transferring(slow_server), "downloading")
        (download,) = service.list_downloads()
        cancels.append(CliRunner().invoke(cli.app, ["cancel", str(download.id)]))

    other = threading.Thread(target=cancel_from_another_terminal, daemon=True)
    other.start()
    watched = CliRunner().invoke(
        cli.app,
        ["download", "-w", slow_server.url("/slow.bin"), "-o", str(tmp_path / "w.bin")],
    )
    other.join(timeout=30)

    assert cancels and cancels[0].exit_code == 0, cancels
    assert watched.exit_code == 0, watched.output
    assert "ID 1: CANCELLED" in watched.output
    assert "FAILED" not in watched.output
    assert service.info(1).status == "cancelled"
