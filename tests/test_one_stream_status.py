"""A download in one stream shows as downloading while it runs, end to end (#89).

The real service runs as its own process, with
``max_concurrent_chunks_per_file = 1`` in its ``config.toml``, against a local
server that sends the file at 200 KB a second. ``forgedl list`` and ``info``
read the download's status from its record: the one stream never wrote it, so
they showed the running download as pending, its bytes growing, until it
completed.
"""

from __future__ import annotations

import os
import time
from pathlib import Path

import pytest
from rich.console import Console
from typer.testing import CliRunner

import forgedl.cli as cli
from forgedl import api

from .browser_server import FileServer

# 1 MB at 200 KB a second: five seconds to download.
DATA = bytes(i % 251 for i in range(1000 * 1000))


@pytest.fixture
def one_stream():
    """The service's config: one stream a file, written before it starts."""
    config = Path(os.environ["XDG_CONFIG_HOME"]) / "forgedl" / "config.toml"
    config.parent.mkdir(parents=True, exist_ok=True)
    config.write_text("max_concurrent_chunks_per_file = 1\n")


@pytest.fixture
def slow_server():
    files = FileServer({"/slow.bin": DATA}, rate=200 * 1000).start()
    yield files
    files.stop()


@pytest.fixture
def service(one_stream):
    api.start_service(timeout=15)
    return api.ServiceAPI()


def _until(condition, what: str, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.05)
    raise AssertionError(f"not {what} after {timeout} s")


def test_list_and_info_show_a_one_stream_download_downloading(
    slow_server, service, tmp_path, monkeypatch
):
    monkeypatch.setattr(cli, "console", Console(width=200, color_system=None))
    added = service.add(slow_server.url("/slow.bin"), tmp_path / "slow.bin")
    _until(
        lambda: service.info(added.download_id).downloaded_bytes > 0,
        "transferring",
    )

    listed = CliRunner().invoke(cli.app, ["list"])
    shown = CliRunner().invoke(cli.app, ["info", str(added.download_id)])
    service.pause(added.download_id)  # it ends now, not in five seconds

    assert listed.exit_code == 0, listed.output
    row = next(line for line in listed.output.splitlines() if "slow.bin" in line)
    assert "downloading" in row, row
    assert "pending" not in row, row
    assert shown.exit_code == 0, shown.output
    assert "Status: downloading" in shown.output, shown.output
    # The one stream: no byte range was asked for, not even the probe.
    requests = slow_server.requests_for("/slow.bin")
    assert requests
    assert all(seen.headers.get("Range") is None for seen in requests)
