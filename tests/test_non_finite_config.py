"""A number in config.toml that is not finite is a wrong value, end to end.

TOML has ``nan`` and ``inf``. ``timeout = nan`` passed validation (``nan <= 0``
is false), and the first download then ended the service: aiohttp's timeout
raised ``ValueError: cannot convert float NaN to integer``, and every command
after said the service was not running. The real service runs here as its own
process, with that config.toml, against a local server: the defaults apply,
with a line in its log, as for 0 or a negative, and the download completes.
"""

from __future__ import annotations

import os
import time
from pathlib import Path

import pytest

from forgedl import api
from forgedl.logs import service_log_path

from .browser_server import FileServer

DATA = bytes(i % 251 for i in range(64 * 1024))


@pytest.fixture
def files():
    server = FileServer({"/file.bin": DATA}).start()
    yield server
    server.stop()


def _until(condition, what: str, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.05)
    raise AssertionError(f"not {what} after {timeout} s")


@pytest.mark.parametrize("value", ["nan", "inf"])
def test_a_timeout_that_is_not_finite_leaves_the_service_running(
    value: str, files, tmp_path
):
    config = Path(os.environ["XDG_CONFIG_HOME"]) / "forgedl" / "config.toml"
    config.parent.mkdir(parents=True, exist_ok=True)
    config.write_text(f"timeout = {value}\n")
    api.start_service(timeout=15)
    service = api.ServiceAPI()

    added = service.add(files.url("/file.bin"), tmp_path / "file.bin")
    _until(
        lambda: not api.is_running()
        or service.info(added.download_id).status == "completed",
        "completed",
    )

    assert api.is_running()
    assert (tmp_path / "file.bin").read_bytes() == DATA
    log = service_log_path().read_text(encoding="utf-8")
    assert f"Error loading config {config}: timeout must be a finite number" in log
    assert "; the defaults apply" in log
