"""The service's side of a browser hand-over (#22): ADD_DOWNLOAD, RESUME_DOWNLOAD
and RETRY_DOWNLOAD take a ``site`` (the site's cookies, the referring page and
the user agent), which the download's requests send and which the service
keeps in memory only: never in its history (the database) or its logs.

The first tests run the real service as its own process, with its log at
``debug``, against a local server that records what each request sent. The
last ones look at what the service holds, in the same process.
"""

from __future__ import annotations

import asyncio
import time
from pathlib import Path

import pytest

from forgedl import api
from forgedl.database import DownloadDatabase
from forgedl.models import Download, DownloadStatus
from forgedl.service.download_handler import DownloadService
from forgedl.service.lifecycle import ServiceLifecycle
from forgedl.site_request import SiteCookie, SiteRequest
from forgedl.utils import get_data_dir

from .browser_server import FileServer

SECRET = "s3cret-cookie-value"
REFERER = "http://127.0.0.1/the-referring-page.html"
AGENT = "Mozilla/5.0 (X11; Linux x86_64) ForgeDLTestBrowser/1.0"
DATA = bytes(i % 251 for i in range(300 * 1024))


def _site(domain: str = "127.0.0.1") -> SiteRequest:
    return SiteRequest(
        cookies=(SiteCookie("session", SECRET, domain),),
        referer=REFERER,
        user_agent=AGENT,
    )


def _wait_for(download_id: int, statuses: tuple[str, ...], timeout: float = 20.0):
    service = api.ServiceAPI()
    deadline = time.monotonic() + timeout
    info = None
    while time.monotonic() < deadline:
        info = service.info(download_id)
        if info.status in statuses:
            return info
        time.sleep(0.05)
    raise AssertionError(f"download {download_id} is {info and info.status}, not {statuses}")


def _wait_for_transfer(server: FileServer, path: str, timeout: float = 20.0) -> None:
    """Wait until the download asks for the file's bytes (a chunk's record
    shows none until the chunk ends, #42), then a little longer."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        transfers = [
            r for r in server.requests_for(path)
            if r.method == "GET" and r.headers.get("Range") != "bytes=0-0"
        ]
        if transfers:
            time.sleep(0.5)
            return
        time.sleep(0.05)
    raise AssertionError(f"nothing asked for {path}")


@pytest.fixture
def server():
    files = FileServer({"/a.bin": DATA}).start()
    yield files
    files.stop()


@pytest.fixture
def slow_server():
    files = FileServer({"/slow.bin": DATA * 4}, rate=256 * 1024).start()
    yield files
    files.stop()


@pytest.fixture
def service():
    api.start_service(timeout=15, log_level="debug")
    return api.ServiceAPI()


def test_a_hand_over_sends_the_sites_cookies_referer_and_user_agent(
    server, service, tmp_path
):
    added = service.add(server.url("/a.bin"), tmp_path / "out" / "a.bin", _site())
    _wait_for(added.download_id, ("completed",))

    assert (tmp_path / "out" / "a.bin").read_bytes() == DATA
    sent = server.requests_for("/a.bin")
    assert sent
    for request in sent:
        assert request.headers.get("Cookie") == f"session={SECRET}"
        assert request.headers.get("Referer") == REFERER
        assert request.headers.get("User-Agent") == AGENT


def test_the_login_is_kept_out_of_the_history_and_the_logs(server, service, tmp_path):
    added = service.add(server.url("/a.bin"), tmp_path / "a.bin", _site())
    _wait_for(added.download_id, ("completed",))
    # A second download without a site: the first one's goes to no one else.
    plain = service.add(server.url("/a.bin"), tmp_path / "plain.bin")
    _wait_for(plain.download_id, ("completed",))
    assert "Cookie" not in server.requests_for("/a.bin")[-1].headers

    api.stop_service(timeout=10)

    # The history: the database and its write-ahead files, byte for byte.
    stored = [p for p in get_data_dir().glob("downloads.db*") if p.is_file()]
    assert stored
    # Every log: the service's own, and its standard error in the runtime folder.
    logs = [p for p in Path(tmp_path / "state").rglob("*.log*") if p.is_file()]
    logs += [p for p in Path(tmp_path / "runtime").rglob("*.log*") if p.is_file()]
    assert logs, "the service wrote no log"
    assert any(b"DEBUG" in p.read_bytes() or b"debug" in p.read_bytes() for p in logs)
    for path in stored + logs:
        data = path.read_bytes()
        for secret in (SECRET, REFERER, AGENT):
            assert secret.encode() not in data, f"{secret!r} is in {path.name}"


def test_a_resume_sends_the_login_again(slow_server, service, tmp_path):
    added = service.add(
        slow_server.url("/slow.bin"), tmp_path / "slow.bin", _site()
    )
    _wait_for_transfer(slow_server, "/slow.bin")
    service.pause(added.download_id)
    _wait_for(added.download_id, ("paused",))
    before = len(slow_server.requests_for("/slow.bin"))

    service.resume(added.download_id)
    _wait_for(added.download_id, ("completed",), timeout=40)

    after = slow_server.requests_for("/slow.bin")[before:]
    assert after, "the resume sent no request"
    for request in after:
        assert request.headers.get("Cookie") == f"session={SECRET}"
        assert request.headers.get("User-Agent") == AGENT


def test_a_redirect_to_another_host_carries_no_cookie(server, service, tmp_path):
    target = server.url("/a.bin", host="localhost")
    added = service.add(
        server.url(f"/redirect?to={target}"), tmp_path / "moved.bin", _site()
    )
    _wait_for(added.download_id, ("completed",))

    moved = [r for r in server.requests_for("/a.bin")
             if r.headers.get("Host", "").startswith("localhost")]
    assert moved
    for request in moved:
        assert "Cookie" not in request.headers
        assert request.headers.get("User-Agent") == AGENT
    first = server.requests_for("/redirect")
    assert first and first[0].headers.get("Cookie") == f"session={SECRET}"


def test_a_site_that_is_not_one_is_refused(service, server, tmp_path):
    ok, result, error = api.send_ipc_request(
        api.ADD_DOWNLOAD,
        {"url": server.url("/a.bin"), "output_path": str(tmp_path / "x.bin"),
         "site": {"cookies": [{"name": "a", "value": "b\r\nX: 1", "domain": "h"}]}},
    )
    assert ok and error is None
    assert result["error"]["code"] == 400
    assert "line break" in result["error"]["message"]
    assert service.list_downloads() == []


# -- what the service holds, in this process ------------------------------------
class _Manager:
    """A download manager that records each download's site and finishes
    nothing until told."""

    def __init__(self) -> None:
        self.sites: list[SiteRequest | None] = []
        self.release = asyncio.Event()

    async def download(
        self, download, config, site=None, owns_partial_file=False
    ) -> None:
        self.sites.append(site)
        await self.release.wait()


@pytest.fixture
async def held(tmp_path):
    service = DownloadService(ServiceLifecycle(str(tmp_path / "held")))
    service.database = DownloadDatabase(tmp_path / "held.db")
    service.database.connect()
    service.download_manager = _Manager()
    yield service
    service.download_manager.release.set()
    await asyncio.gather(*service.download_tasks.values(), return_exceptions=True)
    service.database.close()


async def _settle(service) -> None:
    for _ in range(5):
        await asyncio.sleep(0)


async def test_the_service_holds_a_site_while_it_downloads(held, tmp_path):
    reply = held.add_download({
        "url": "http://127.0.0.1:9/a.bin",
        "output_path": str(tmp_path / "a.bin"),
        "site": _site().to_params(),
    })
    download_id = reply["download_id"]
    await _settle(held)
    assert held.download_manager.sites == [_site()]
    assert held._sites[download_id] == _site()

    held._on_complete(download_id)
    assert download_id not in held._sites


async def test_a_resume_keeps_the_site_unless_it_brings_one(held, tmp_path):
    held.database.add_download(Download(
        id=1, url="http://127.0.0.1:9/a.bin", output_path=tmp_path / "a.bin",
        status=DownloadStatus.PAUSED,
    ))
    held._sites[1] = _site()
    held.resume_download({"download_id": 1})
    await _settle(held)
    held.pause_download({"download_id": 1})
    await _settle(held)
    newer = SiteRequest(cookies=(SiteCookie("session", "newer", "127.0.0.1"),))
    held.resume_download({"download_id": 1, "site": newer.to_params()})
    await _settle(held)
    assert held.download_manager.sites == [_site(), newer]


async def test_cancel_and_delete_drop_the_site(held, tmp_path):
    for download_id in (1, 2):
        held.database.add_download(Download(
            id=download_id, url="http://127.0.0.1:9/a.bin",
            output_path=tmp_path / f"{download_id}.bin", status=DownloadStatus.PAUSED,
        ))
        held._sites[download_id] = _site()
    held.cancel_download({"download_id": 1})
    await held.delete_history({"download_ids": [2]})
    assert held._sites == {}


async def test_a_refused_site_changes_nothing(held, tmp_path):
    held.database.add_download(Download(
        id=1, url="http://127.0.0.1:9/a.bin", output_path=tmp_path / "a.bin",
        status=DownloadStatus.FAILED,
    ))
    reply = held.retry_download({"download_id": 1, "site": {"referer": "ftp://x"}})
    assert reply["error"]["code"] == 400
    assert held.database.get_download(1).status is DownloadStatus.FAILED
    assert held.download_tasks == {}
