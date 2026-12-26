"""A service killed (``kill -9``) while a download runs, then started again (#103).

A running download's record gets its bytes only when the download stops, so a
crash left it at 0 bytes, or at what an earlier pause wrote, while its files
held more: ``list`` and ``info`` showed 0, and a download in one stream that
could only start over took its own partial file for another's. At its start
the service gives each download a crash left running the bytes its files hold,
as a pause records them.

The tests run the real service as its own process, with the real downloader,
against a local server that sends the file slowly, kill it, start it again and
use the commands as a user does.
"""

from __future__ import annotations

import os
import signal
import time

import pytest
from typer.testing import CliRunner

import forgedl.cli as cli
from forgedl import api
from forgedl.utils import get_data_dir

from .browser_server import FileServer
from .conftest import is_running

# 12 MiB: three chunks of 4 MiB, sent together, each at 256 KiB a second.
CHUNKED = bytes(i % 251 for i in range(12 * 1024 * 1024))
RATE = 256 * 1024


@pytest.fixture
def slow_server():
    files = FileServer({"/big.bin": CHUNKED}, rate=RATE).start()
    yield files
    files.stop()


def _until(condition, what: str, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.05)
    raise AssertionError(f"not {what} after {timeout} s")


def _run(*args: str):
    return CliRunner().invoke(cli.app, list(args))


def _crash() -> None:
    """Kill the service as a crash does, and wait until it has gone."""
    pid = api.ServiceAPI().health().pid
    os.kill(pid, signal.SIGKILL)
    _until(lambda: not is_running(pid), "the service gone")


def _chunk_file_bytes() -> int:
    """The bytes in every chunk file."""
    return sum(f.stat().st_size for f in (get_data_dir() / "chunks").rglob("*.tmp"))


def test_list_and_info_show_the_bytes_a_crash_left_in_chunk_files(
    slow_server, tmp_path
):
    """A 40 MB file at 256 KB/s, the service killed after 5 s and started
    again: ``list`` and ``info`` showed the paused download at
    ``Downloaded: 0 bytes`` while its chunk files held 5.2 MB, which a resume
    went on from."""
    api.start_service(timeout=15)
    added = api.ServiceAPI().add(slow_server.url("/big.bin"), tmp_path / "big.bin")
    _until(lambda: _chunk_file_bytes() >= 3 * RATE, "a second of each chunk")
    _crash()
    held = _chunk_file_bytes()

    api.start_service(timeout=15)
    service = api.ServiceAPI()
    shown = _run("info", str(added.download_id))
    [listed] = service.list_downloads()

    assert listed.status == "paused"
    assert listed.downloaded_bytes == held
    assert service.info(added.download_id).downloaded_bytes == held
    assert shown.exit_code == 0, shown.output
    assert f"Downloaded: {held:,} bytes" in shown.output, shown.output

    slow_server.rate = None  # the rest at full speed
    resumed = _run("resume", str(added.download_id))
    assert resumed.exit_code == 0, resumed.output
    _until(
        lambda: service.info(added.download_id).status == "completed", "completed"
    )
    assert (tmp_path / "big.bin").read_bytes() == CHUNKED


# 3 MiB from a server with no byte ranges and no ETag or Last-Modified date:
# one stream, which a resume can only start over.
ONE_STREAM = bytes(i % 241 for i in range(3 * 1024 * 1024))


@pytest.fixture
def plain_server():
    files = FileServer({"/one.bin": ONE_STREAM}, rate=RATE, plain=True).start()
    yield files
    files.stop()


def test_a_resume_after_a_crash_starts_its_own_file_in_one_stream_over(
    plain_server, tmp_path
):
    """3 MB at 200 KB/s from a server with no ranges and no ETag or
    Last-Modified, the service killed after 3 s and started again: ``resume
    1`` failed it with 'File already exists and cannot be safely resumed'
    over its own partial file, as its record said 0 bytes; ``retry`` refused
    it until the file was deleted, and ``verify`` said it 'failed before
    writing a file of its own'. ``list`` showed its Total as its bytes, as if
    complete, and ``info`` 'Total: Unknown', though the server gave its size:
    the record got the size only when the stream stopped."""
    destination = tmp_path / "one.bin"
    api.start_service(timeout=15)
    added = api.ServiceAPI().add(plain_server.url("/one.bin"), destination)
    _until(
        lambda: destination.is_file() and destination.stat().st_size >= 2 * RATE,
        "two seconds of the file",
    )
    _crash()
    held = destination.stat().st_size

    api.start_service(timeout=15)
    service = api.ServiceAPI()
    paused = service.info(added.download_id)
    listed = _run("list")
    plain_server.rate = None  # the rest at full speed
    resumed = _run("resume", str(added.download_id))

    assert paused.status == "paused"
    assert paused.downloaded_bytes == held
    assert paused.total_bytes == len(ONE_STREAM)
    assert f"{len(ONE_STREAM):,}" in listed.output, listed.output
    assert resumed.exit_code == 0, resumed.output
    _until(
        lambda: service.info(added.download_id).status in ("completed", "failed"),
        "its end",
    )
    done = service.info(added.download_id)
    assert done.status == "completed", done.error
    assert destination.read_bytes() == ONE_STREAM
