"""The native messaging helper (#22): its framing, its commands against a
stand-in service, the folder dialog and ForgeDL's folder, one real run of the
helper as the browser starts it, which starts a stopped service first, and a
withdraw against the real service."""

from __future__ import annotations

import io
import json
import os
import struct
import subprocess
import sys
import time
from pathlib import Path

import pytest

from forgedl import api
from forgedl.browser import host
from forgedl.browser.host import Host, ProtocolError, encode_message, read_message
from forgedl.service.events import (
    DownloadChanged,
    DownloadState,
    EventType,
    Progress,
    Snapshot,
    StreamEvent,
)
from forgedl.site_request import SiteCookie, SiteRequest
from forgedl.utils import get_data_dir

from .browser_server import FileServer
from .conftest import marked_services

SITE = {
    "cookies": [{"name": "session", "value": "s3cret", "domain": "127.0.0.1",
                 "path": "/", "secure": False, "host_only": True}],
    "referer": "http://127.0.0.1/page.html",
    "user_agent": "TestBrowser/1.0",
}


@pytest.fixture(autouse=True)
def home(tmp_path, monkeypatch):
    """A home folder of the test's own, with no user-dirs.dirs or config."""
    folder = tmp_path / "home"
    folder.mkdir()
    monkeypatch.setenv("HOME", str(folder))
    return folder


# -- framing ------------------------------------------------------------------------
def test_a_message_reads_back_as_it_was_framed():
    message = {"id": 3, "cmd": "add", "url": "https://example.org/é.iso"}
    frame = encode_message(message)
    assert struct.unpack("=I", frame[:4])[0] == len(frame) - 4
    assert read_message(io.BytesIO(frame)) == message


def test_the_end_of_the_connection_is_none():
    assert read_message(io.BytesIO(b"")) is None


@pytest.mark.parametrize(
    "data, words",
    [
        (b"\x05\x00", "length was cut short"),
        (struct.pack("=I", 10) + b"{}", "cut short"),
        (struct.pack("=I", host.MAX_MESSAGE + 1), "too long"),
        (struct.pack("=I", 2) + b"[]", "not a JSON object"),
        (struct.pack("=I", 3) + b"{x}", "not JSON"),
    ],
)
def test_a_broken_message_is_refused(data, words):
    with pytest.raises(ProtocolError, match=words):
        read_message(io.BytesIO(data))


def _frames(*messages: dict) -> io.BytesIO:
    return io.BytesIO(b"".join(encode_message(m) for m in messages))


def _replies(out: io.BytesIO) -> list[dict]:
    stream = io.BytesIO(out.getvalue())
    replies = []
    while (message := read_message(stream)) is not None:
        replies.append(message)
    return replies


# -- a stand-in service ---------------------------------------------------------------
class FakeService:
    def __init__(self, *downloads: api.DownloadInfo) -> None:
        self.downloads = list(downloads)
        self.calls: list[tuple] = []

    def list_downloads(self):
        self.calls.append(("list",))
        return list(self.downloads)

    def add(self, url, path, site=None):
        self.calls.append(("add", url, path, site))
        download_id = max((d.id for d in self.downloads), default=0) + 1
        self.downloads.append(api.DownloadInfo(
            download_id, url, str(path), "pending", created_at=int(time.time())))
        return api.Added(download_id, url, path)

    def _set(self, download_id, status):
        self.downloads = [
            api.DownloadInfo(d.id, d.url, d.output_path, status, created_at=d.created_at)
            if d.id == download_id else d
            for d in self.downloads
        ]

    def info(self, download_id):
        self.calls.append(("info", download_id))
        return next(d for d in self.downloads if d.id == download_id)

    def resume(self, download_id, site=None):
        self.calls.append(("resume", download_id, site))
        self._set(download_id, "downloading")
        return api.Changed(download_id, "resumed")

    def retry(self, download_id, site=None):
        self.calls.append(("retry", download_id, site))
        self._set(download_id, "pending")
        return api.Changed(download_id, "scheduled")

    def pause(self, download_id):
        self.calls.append(("pause", download_id))
        self._set(download_id, "paused")
        return api.Changed(download_id, "paused")

    def cancel(self, download_id):
        self.calls.append(("cancel", download_id))
        self._set(download_id, "cancelled")
        return api.Changed(download_id, "cancelled")

    def delete(self, download_ids):
        self.calls.append(("delete", list(download_ids)))
        self.downloads = [d for d in self.downloads if d.id not in download_ids]
        return len(download_ids)


class FakeStream:
    """A subscribed connection that hands out the given events, then none."""

    def __init__(self, events: list[dict]) -> None:
        self.events = list(events)
        self.connected = True

    def read_event(self, timeout=1.0):
        if self.events:
            return self.events.pop(0)
        time.sleep(min(timeout, 0.01))
        return None

    def is_connected(self):
        return self.connected

    def subscribe(self, timeout=None):
        pass

    def disconnect(self):
        self.connected = False


def _state(download_id, path, status="pending", total=None, done=0, error=None):
    return DownloadState(
        id=download_id, url="http://127.0.0.1/a.iso", output_path=str(path),
        status=status, downloaded_bytes=done, total_bytes=total, progress=0.0,
        speed_bytes_per_sec=0.0, error=error, created_at=0.0, updated_at=0.0,
    )


def _host(service, events=None, started=None):
    out = io.BytesIO()
    starts = started if started is not None else []
    helper = Host(
        out,
        service=service,
        start_service=lambda: starts.append(True),
        open_stream=lambda: FakeStream(events or []),
    )
    return helper, out


def _ask(helper, **message):
    return helper.handle({"id": 1, **message})


# -- add --------------------------------------------------------------------------------
def test_add_saves_in_forgedls_folder_and_starts_the_service_first(home):
    service, started = FakeService(), []
    helper, _ = _host(service, started=started)
    reply = _ask(helper, cmd="add", url="http://127.0.0.1/files/a.iso", site=SITE)

    assert reply["ok"] and reply["result"] == "added"
    assert reply["output_path"] == str(home / "Downloads" / "a.iso")
    assert started == [True]
    kind, url, path, site = service.calls[-1]
    assert (kind, url, path) == ("add", "http://127.0.0.1/files/a.iso",
                                 home / "Downloads" / "a.iso")
    assert site == SiteRequest.from_params(SITE)


def test_add_takes_the_browsers_name_as_one_name_in_the_folder(tmp_path):
    service = FakeService()
    helper, _ = _host(service)
    reply = _ask(helper, cmd="add", url="http://h/x?id=1", filename="../../etc/pass wd",
                 folder=str(tmp_path))
    assert reply["output_path"] == str(tmp_path / "pass wd")
    reply = _ask(helper, cmd="add", url="http://h/", folder=str(tmp_path / "f"))
    assert reply["name"] == "download.bin"


@pytest.mark.parametrize("url_path", ["..%2Fescaped.bin", "%2Ftmp%2Fescaped.bin",
                                      "a%2F..%2F..%2Fescaped.bin", "%7E%2Fescaped.bin"])
def test_add_without_the_browsers_name_keeps_the_urls_name_in_the_folder(tmp_path,
                                                                          url_path):
    # With no file name from the browser, the URL's name is used: an encoded
    # slash in it never leads out of the folder (#84).
    service = FakeService()
    helper, _ = _host(service)
    reply = _ask(helper, cmd="add", url=f"http://h/{url_path}", folder=str(tmp_path))

    assert reply["output_path"] == str(tmp_path / "escaped.bin")
    assert service.calls[-1][2].parent == tmp_path


def test_add_numbers_a_name_that_is_taken(tmp_path):
    (tmp_path / "a.tar.gz").write_bytes(b"x")
    service = FakeService(api.DownloadInfo(1, "http://h/other", str(tmp_path / "a (1).tar.gz"),
                                           "completed"))
    helper, _ = _host(service)
    reply = _ask(helper, cmd="add", url="http://h/a.tar.gz", folder=str(tmp_path))
    assert reply["output_path"] == str(tmp_path / "a (2).tar.gz")


@pytest.mark.parametrize("status, call", [("paused", "resume"), ("failed", "retry"),
                                          ("cancelled", "retry")])
def test_a_second_hand_over_resumes_with_the_new_login(tmp_path, status, call):
    url = "http://h/a.iso"
    service = FakeService(api.DownloadInfo(4, url, str(tmp_path / "a.iso"), status))
    helper, _ = _host(service)
    reply = _ask(helper, cmd="add", url=url, folder=str(tmp_path), site=SITE)
    assert reply["result"] == "resumed" and reply["download_id"] == 4
    assert service.calls[-1] == (call, 4, SiteRequest.from_params(SITE))
    assert not [c for c in service.calls if c[0] == "add"]


def test_a_hand_over_of_a_running_download_adds_nothing(tmp_path):
    url = "http://h/a.iso"
    service = FakeService(api.DownloadInfo(2, url, str(tmp_path / "a.iso"), "downloading"))
    helper, _ = _host(service)
    reply = _ask(helper, cmd="add", url=url, folder=str(tmp_path))
    assert reply["result"] == "active" and reply["download_id"] == 2
    assert [c[0] for c in service.calls] == ["list"]


@pytest.mark.parametrize(
    "message, words",
    [
        ({"url": "ftp://h/a"}, "HTTP and HTTPS"),
        ({"url": "http://h/a", "folder": "relative/dir"}, "Not a full folder path"),
        ({"url": "http://h/a", "site": {"referer": "file:///x"}}, "HTTP or HTTPS"),
    ],
)
def test_add_refuses(message, words):
    helper, _ = _host(FakeService())
    reply = _ask(helper, cmd="add", **message)
    assert reply["ok"] is False and words in reply["error"]


def test_add_into_a_file_is_refused(tmp_path):
    (tmp_path / "file").write_text("x")
    helper, _ = _host(FakeService())
    reply = _ask(helper, cmd="add", url="http://h/a", folder=str(tmp_path / "file"))
    assert reply["ok"] is False and "Not a folder" in reply["error"]


def test_a_service_that_cannot_start_is_the_error():
    def fail():
        raise api.ServiceStartFailed("Service exited with code 1: no disk")

    helper = Host(io.BytesIO(), service=FakeService(), start_service=fail)
    reply = _ask(helper, cmd="add", url="http://h/a.iso")
    assert reply == {"id": 1, "ok": False, "error":
                     "ForgeDL's service could not start: Service exited with code 1: no disk"}


# -- add with confirm: a download the switch took from the browser --------------------
def _events(*items) -> list[dict]:
    return [StreamEvent(kind, seq, body).to_wire() for seq, (kind, body) in enumerate(items, 1)]


def test_confirm_answers_once_forgedl_fetches_the_file(tmp_path):
    path = tmp_path / "a.iso"
    events = _events(
        (EventType.SNAPSHOT, Snapshot((_state(1, path),))),
        (EventType.PROGRESS, Progress(1, 0, 5000, 0.0, 0.0, "downloading", (), 1.0)),
    )
    helper, _ = _host(FakeService(), events)
    reply = _ask(helper, cmd="add", url="http://h/a.iso", folder=str(tmp_path),
                 confirm=True, expect_size=5000)
    assert reply["ok"] and reply["result"] == "added"


def test_confirm_takes_back_a_file_of_another_size(tmp_path):
    path = tmp_path / "a.iso"
    events = _events(
        (EventType.SNAPSHOT, Snapshot((_state(1, path),))),
        (EventType.PROGRESS, Progress(1, 100, 777, 0.0, 0.0, "downloading", (), 1.0)),
    )

    class Begins(FakeService):
        def add(self, url, path, site=None):
            added = super().add(url, path, site)
            Path(path).write_bytes(b"partial")  # what ForgeDL began
            return added

    service = Begins()
    helper, _ = _host(service, events)
    # The browser saves in a folder of its own.
    reply = _ask(helper, cmd="add", url="http://h/a.iso", folder=str(tmp_path),
                 confirm=True, expect_size=5000,
                 browser_path=str(tmp_path / "browser" / "a.iso"))
    assert reply["ok"] is False
    assert "777 bytes" in reply["error"] and "5000" in reply["error"]
    assert ("cancel", 1) in service.calls and ("delete", [1]) in service.calls
    assert not path.exists(), "the file ForgeDL began stayed"


# -- the browser's folder: ForgeDL takes the browser's name, and never its file -------
@pytest.mark.parametrize("placeholder", [False, True], ids=["chrome", "firefox"])
def test_a_takeover_in_the_browsers_folder_keeps_the_browsers_name(tmp_path, placeholder):
    # The Chrome family writes a.iso.crdownload until it finishes; Firefox
    # keeps an empty a.iso while it writes a.iso.part.
    target = tmp_path / "a.iso"
    if placeholder:
        target.touch()
    service = FakeService()
    helper, _ = _host(service)
    reply = _ask(helper, cmd="add", url="http://h/a.iso", filename="a.iso",
                 folder=str(tmp_path), browser_path=str(target))
    assert reply["output_path"] == str(target)
    assert service.calls[-1][:3] == ("add", "http://h/a.iso", target)


def test_a_takeover_numbers_its_copy_when_the_browser_finished_first(tmp_path):
    target = tmp_path / "a.iso"
    target.write_bytes(b"the browser's file")
    helper, _ = _host(FakeService())
    reply = _ask(helper, cmd="add", url="http://h/a.iso", filename="a.iso",
                 folder=str(tmp_path), browser_path=str(target))
    assert reply["output_path"] == str(tmp_path / "a (1).iso")


def test_a_takeover_into_another_folder_keeps_the_browsers_name_there(tmp_path):
    forgedl = tmp_path / "forgedl"
    helper, _ = _host(FakeService())
    reply = _ask(helper, cmd="add", url="http://h/x?id=1", filename="a.iso",
                 folder=str(forgedl), browser_path=str(tmp_path / "browser" / "a.iso"))
    assert reply["output_path"] == str(forgedl / "a.iso")


@pytest.mark.parametrize("value", ["a.iso", "relative/a.iso", "/", 7, ""])
def test_a_browser_path_that_is_not_a_full_file_path_is_not_taken(tmp_path, value):
    helper, _ = _host(FakeService())
    reply = _ask(helper, cmd="add", url="http://h/a.iso", folder=str(tmp_path),
                 browser_path=value)
    assert reply["output_path"] == str(tmp_path / "a.iso")
    assert host.browser_file(value) is None


def test_a_takeover_that_fails_after_the_browser_finished_keeps_its_file(tmp_path):
    # The browser finishes at a.iso while ForgeDL's copy waits for a free
    # slot; ForgeDL then finds the file there and fails. The file is the
    # browser's: it stays.
    target = tmp_path / "a.iso"

    class BrowserFinishes(FakeService):
        def add(self, url, path, site=None):
            added = super().add(url, path, site)
            target.write_bytes(b"the browser's file")
            return added

    events = _events(
        (EventType.SNAPSHOT, Snapshot((_state(1, target),))),
        (EventType.ERROR, DownloadChanged(_state(
            1, target, "failed", error="File already exists and cannot be safely resumed"))),
    )
    service = BrowserFinishes()
    helper, _ = _host(service, events)
    reply = _ask(helper, cmd="add", url="http://h/a.iso", filename="a.iso",
                 folder=str(tmp_path), confirm=True, expect_size=18,
                 browser_path=str(target))
    assert reply["ok"] is False and "File already exists" in reply["error"]
    assert ("delete", [1]) in service.calls
    assert target.read_bytes() == b"the browser's file"


def test_a_takeover_without_the_browsers_path_removes_no_file(tmp_path):
    # Without browser_path the helper cannot tell the browser's file from its
    # own: it removes none.
    path = tmp_path / "a.iso"

    class BrowserFinishes(FakeService):
        def add(self, url, path, site=None):
            added = super().add(url, path, site)
            Path(path).write_bytes(b"the browser's file")
            return added

    events = _events(
        (EventType.SNAPSHOT, Snapshot((_state(1, path),))),
        (EventType.ERROR, DownloadChanged(_state(1, path, "failed", error="HTTP 403"))),
    )
    helper, _ = _host(BrowserFinishes(), events)
    reply = _ask(helper, cmd="add", url="http://h/a.iso", folder=str(tmp_path),
                 confirm=True)
    assert reply["ok"] is False
    assert path.read_bytes() == b"the browser's file"


def test_confirm_reports_a_download_forgedl_cannot_fetch(tmp_path):
    path = tmp_path / "a.iso"
    events = _events(
        (EventType.SNAPSHOT, Snapshot((_state(1, path),))),
        (EventType.ERROR, DownloadChanged(_state(1, path, "failed", error="HTTP 403"))),
    )
    service = FakeService()
    helper, _ = _host(service, events)
    reply = _ask(helper, cmd="add", url="http://h/a.iso", folder=str(tmp_path),
                 confirm=True)
    assert reply == {"id": 1, "ok": False, "error": "HTTP 403"}
    assert ("delete", [1]) in service.calls


def test_confirm_pauses_again_an_older_download_it_resumed(tmp_path):
    url, path = "http://h/a.iso", tmp_path / "a.iso"
    events = _events(
        (EventType.SNAPSHOT, Snapshot((_state(4, path, "downloading"),))),
        (EventType.PROGRESS, Progress(4, 100, 777, 0.0, 0.0, "downloading", (), 1.0)),
    )
    service = FakeService(api.DownloadInfo(4, url, str(path), "paused"))
    helper, _ = _host(service, events)
    reply = _ask(helper, cmd="add", url=url, folder=str(tmp_path), confirm=True,
                 expect_size=5000)
    assert reply["ok"] is False
    assert ("pause", 4) in service.calls
    assert not [c for c in service.calls if c[0] in ("cancel", "delete")]


# -- pause, resume, withdraw, downloads -----------------------------------------------
@pytest.mark.parametrize("status, call", [("paused", "resume"), ("failed", "retry")])
def test_resume_resumes_or_retries(status, call):
    service = FakeService(api.DownloadInfo(7, "http://h/a", "/d/a", status))
    helper, _ = _host(service)
    reply = _ask(helper, cmd="resume", download_id=7)
    assert reply["ok"] and service.calls[-1][:2] == (call, 7)


def test_resume_of_a_completed_download_is_refused():
    helper, _ = _host(FakeService(api.DownloadInfo(7, "http://h/a", "/d/a", "completed")))
    reply = _ask(helper, cmd="resume", download_id=7)
    assert reply["ok"] is False and "nothing to resume" in reply["error"]


def test_pause_needs_a_number():
    helper, _ = _host(FakeService())
    assert _ask(helper, cmd="pause", download_id="7")["ok"] is False
    assert _ask(helper, cmd="pause", download_id=True)["ok"] is False


def test_withdraw_removes_only_a_file_its_hand_over_began(tmp_path):
    new, old = tmp_path / "new (1).iso", tmp_path / "old.iso"
    new.write_bytes(b"x")
    old.write_bytes(b"x")
    service = FakeService(
        api.DownloadInfo(1, "http://h/new", str(new), "downloading",
                         created_at=int(time.time())),
        api.DownloadInfo(2, "http://h/old", str(old), "completed", created_at=1000),
    )
    helper, _ = _host(service)
    assert _ask(helper, cmd="withdraw", download_id=1, result="added", remove_file=True,
                browser_path=str(tmp_path / "new.iso"))["ok"]
    assert _ask(helper, cmd="withdraw", download_id=2, result="added", remove_file=True,
                browser_path=str(tmp_path / "old (1).iso"))["ok"]
    assert not new.exists() and old.exists()
    assert service.downloads == []


@pytest.mark.parametrize("status", ["pending", "downloading", "completed"])
def test_withdraw_never_removes_the_file_the_browser_finished(tmp_path, status):
    # In one folder for both, ForgeDL's copy was given the browser's own path;
    # the browser finished there first (the Chrome family moves NAME.crdownload
    # to NAME, Firefox NAME.part over its placeholder).
    target = tmp_path / "a.iso"
    target.write_bytes(b"the browser's file")
    service = FakeService(api.DownloadInfo(1, "http://h/a.iso", str(target), status,
                                           created_at=int(time.time())))
    helper, _ = _host(service)
    reply = _ask(helper, cmd="withdraw", download_id=1, result="added", remove_file=True,
                 browser_path=str(target))
    assert reply["ok"]
    assert target.read_bytes() == b"the browser's file"
    assert service.downloads == []
    assert (("cancel", 1) in service.calls) == (status != "completed")


def test_withdraw_without_the_browsers_path_removes_no_file(tmp_path):
    path = tmp_path / "a.iso"
    path.write_bytes(b"x")
    service = FakeService(api.DownloadInfo(1, "http://h/a.iso", str(path), "downloading",
                                           created_at=int(time.time())))
    helper, _ = _host(service)
    assert _ask(helper, cmd="withdraw", download_id=1, result="added", remove_file=True)["ok"]
    assert path.exists() and service.downloads == []


# The user's own download of the same address, found by the hand-over: the
# browser finishing first gives it back as it was, never deletes it.
@pytest.mark.parametrize("status", ["paused", "failed", "cancelled"])
def test_withdraw_pauses_again_an_older_download_its_hand_over_resumed(tmp_path, status):
    url, path = "http://h/a.iso", tmp_path / "a.iso"
    path.write_bytes(b"what ForgeDL fetched before")
    service = FakeService(api.DownloadInfo(10, url, str(path), status,
                                           created_at=int(time.time())))
    helper, _ = _host(service)
    reply = _ask(helper, cmd="add", url=url, folder=str(tmp_path))
    assert reply["result"] == "resumed" and reply["download_id"] == 10

    reply = _ask(helper, cmd="withdraw", download_id=10, result="resumed", remove_file=True,
                 browser_path=str(tmp_path / "a (1).iso"))
    assert reply["ok"]
    assert ("pause", 10) in service.calls
    assert not [c for c in service.calls if c[0] in ("cancel", "delete")]
    assert [(d.id, d.status) for d in service.downloads] == [(10, "paused")]
    assert path.read_bytes() == b"what ForgeDL fetched before"


def test_withdraw_leaves_alone_a_download_that_was_running_already(tmp_path):
    url, path = "http://h/a.iso", tmp_path / "a.iso"
    path.write_bytes(b"what ForgeDL fetched before")
    service = FakeService(api.DownloadInfo(10, url, str(path), "downloading",
                                           created_at=int(time.time())))
    helper, _ = _host(service)
    reply = _ask(helper, cmd="add", url=url, folder=str(tmp_path))
    assert reply["result"] == "active" and reply["download_id"] == 10

    reply = _ask(helper, cmd="withdraw", download_id=10, result="active", remove_file=True,
                 browser_path=str(tmp_path / "a (1).iso"))
    assert reply["ok"]
    assert [c[0] for c in service.calls] == ["list"], "only the hand-over's look"
    assert [(d.id, d.status) for d in service.downloads] == [(10, "downloading")]
    assert path.read_bytes() == b"what ForgeDL fetched before"


@pytest.mark.parametrize("result", [None, "", "deleted", 1])
def test_withdraw_without_the_hand_overs_result_changes_nothing(tmp_path, result):
    service = FakeService(api.DownloadInfo(10, "http://h/a.iso", str(tmp_path / "a.iso"),
                                           "paused", created_at=int(time.time())))
    started: list[bool] = []
    helper, _ = _host(service, started=started)
    message = {"cmd": "withdraw", "download_id": 10, "remove_file": False}
    if result is not None:
        message["result"] = result
    reply = _ask(helper, **message)
    assert reply["ok"] is False and "result" in reply["error"]
    assert service.calls == [] and started == []
    assert [(d.id, d.status) for d in service.downloads] == [(10, "paused")]


def test_downloads_are_the_popups_rows():
    service = FakeService(api.DownloadInfo(
        3, "http://h/a.iso", "/data/a.iso", "failed", downloaded_bytes=50,
        total_bytes=200, error="HTTP 403"))
    helper, _ = _host(service)
    reply = _ask(helper, cmd="downloads")
    (row,) = reply["downloads"]
    assert row == {
        "id": 3, "url": "http://h/a.iso", "name": "a.iso", "folder": "/data",
        "status": "failed", "downloaded_bytes": 50, "total_bytes": 200,
        "progress": 25.0, "speed": 0.0, "error": "HTTP 403",
    }
    assert reply["total"] == 1
    assert reply["active"] == 0 and reply["speed"] == 0.0


def _many(
    count: int,
    folder: str = "/data/" + "d" * 150,
    status: str = "completed",
    speed: float = 0.0,
) -> list[DownloadState]:
    """``count`` downloads whose rows are some 300 bytes each, as QA's 3,543
    rows of 296 bytes; completed unless ``status`` says otherwise."""
    done = 1000 if status == "completed" else 500
    return [
        DownloadState(
            id=i, url=f"http://127.0.0.1/files/{i:06d}.iso",
            output_path=f"{folder}/{i:06d}.iso", status=status,
            downloaded_bytes=done, total_bytes=1000, progress=done / 10,
            speed_bytes_per_sec=speed, error=None, created_at=0.0, updated_at=0.0,
        )
        for i in range(1, count + 1)
    ]


def test_a_list_too_long_for_one_message_leaves_the_oldest_out():
    downloads = _many(3543)
    assert len(json.dumps(host.row(downloads[0]), separators=(",", ":"))) >= 290
    with pytest.raises(ProtocolError, match="too long"):
        encode_message({"event": "downloads", "downloads": [host.row(d) for d in downloads]})

    message = {"event": "downloads", "running": True, **host.listing(downloads)}
    frame = encode_message(message)
    assert len(frame) - 4 <= host.MAX_MESSAGE - host.ENVELOPE
    assert message["total"] == 3543
    ids = [r["id"] for r in message["downloads"]]
    assert 3000 < len(ids) < 3543
    assert ids == list(range(3543, 3543 - len(ids), -1)), "the newest, newest first"


def test_downloads_being_fetched_go_first_then_those_waiting():
    downloads = _many(3543)
    downloads[0] = _state(1, "/data/a.iso", status="downloading", total=100, done=10)
    downloads[1] = _state(2, "/data/b.iso", status="pending")
    downloads[2] = _state(3, "/data/c.iso", status="downloading", total=100, done=10)
    listed = host.listing(downloads)["downloads"]
    assert [r["id"] for r in listed[:3]] == [3, 1, 2]
    assert listed[3]["id"] == 3543


def test_thousands_being_fetched_at_once_are_all_counted():
    # QA's case: 3,600 downloading at once (before max_concurrent_files holds
    # the rest back); the oldest 172 or so do not fit in the message.
    downloads = _many(3600, status="downloading", speed=2000.0)
    listed = host.listing(downloads)
    assert len(encode_message({"event": "downloads", "running": True, **listed})) - 4 \
        <= host.MAX_MESSAGE - host.ENVELOPE
    ids = [r["id"] for r in listed["downloads"]]
    assert 2500 < len(ids) < 3600, "some are left out"
    assert ids == list(range(3600, 3600 - len(ids), -1)), "the newest, newest first"
    assert listed["total"] == 3600
    assert listed["active"] == 3600, "the rows left out are counted too"
    assert listed["speed"] == 3600 * 2000.0


def test_the_few_being_fetched_fit_before_thousands_waiting():
    # With max_concurrent_files at work the oldest are fetched and the newest
    # wait; the newest waiting must not push those being fetched out.
    downloads = _many(3600, status="pending")
    downloads[:5] = _many(5, status="downloading", speed=100.0)
    listed = host.listing(downloads)
    assert [r["id"] for r in listed["downloads"][:5]] == [5, 4, 3, 2, 1]
    assert listed["downloads"][5]["id"] == 3600
    assert listed["active"] == 5 and listed["speed"] == 500.0
    assert listed["total"] == 3600


def test_a_row_too_long_alone_leaves_the_others_in():
    downloads = _many(3)
    downloads[1] = _state(2, "/data/" + "x" * host.MAX_MESSAGE)
    listed = host.listing(downloads)
    assert [r["id"] for r in listed["downloads"]] == [3, 1]
    assert listed["total"] == 3


def test_the_downloads_reply_of_thousands_fits_in_one_message():
    service = FakeService(*(
        api.DownloadInfo(d.id, d.url, d.output_path, d.status, downloaded_bytes=1000,
                         total_bytes=1000)
        for d in _many(3543)
    ))
    helper, out = _host(service)
    assert helper.run(_frames({"id": 1, "cmd": "downloads"})) == 0
    (reply,) = _replies(out)
    assert reply["ok"] and reply["total"] == 3543
    assert 3000 < len(reply["downloads"]) < 3543


def test_the_watch_of_thousands_of_downloads_sends_them_and_keeps_watching():
    downloads = _many(3543)
    events = _events(
        (EventType.SNAPSHOT, Snapshot(tuple(downloads))),
        (EventType.PROGRESS, Progress(7, 1000, 1000, 100.0, 0.0, "completed", (), 1.0)),
    )
    helper, out = _host(FakeService(), events)
    assert _ask(helper, cmd="watch") == {"id": 1, "ok": True}
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline and len(_replies(out)) < 1:
        time.sleep(0.05)
    watch = helper._watch
    assert watch is not None and watch.is_alive(), "the watch goes on after a long list"
    helper.close()
    (sent,) = [m for m in _replies(out) if m.get("event") == "downloads"][:1]
    assert sent["total"] == 3543 and sent["running"] is True
    assert sent["downloads"][0]["id"] == 3543


def test_a_message_the_watch_cannot_send_is_said(monkeypatch, caplog):
    events = _events((EventType.SNAPSHOT, Snapshot((_state(1, "/data/a.iso"),))))
    monkeypatch.setattr(host, "listing", lambda downloads: {
        "downloads": [{"name": "x" * host.MAX_MESSAGE}], "total": 1})
    helper, out = _host(FakeService(), events)
    _ask(helper, cmd="watch")
    helper._watch.join(timeout=10)
    assert not helper._watch.is_alive()
    (said,) = _replies(out)
    assert said["ok"] is False and "too long" in said["error"]
    assert "The watch stopped" in caplog.text
    helper.close()


def test_watch_sends_the_downloads_and_their_changes(tmp_path):
    path = tmp_path / "a.iso"
    events = _events(
        (EventType.SNAPSHOT, Snapshot((_state(1, path),))),
        (EventType.PROGRESS, Progress(1, 10, 100, 10.0, 5.0, "downloading", (), 1.0)),
    )
    helper, out = _host(FakeService(), events)
    assert _ask(helper, cmd="watch") == {"id": 1, "ok": True}
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and len(_replies(out)) < 2:
        time.sleep(0.05)
    helper.close()
    sent = [m for m in _replies(out) if m.get("event") == "downloads"]
    assert sent[0]["downloads"][0]["status"] == "pending"
    assert sent[-1]["downloads"][0]["status"] == "downloading"
    assert sent[-1]["downloads"][0]["progress"] == 10.0
    assert sent[0]["active"] == 0
    assert sent[-1]["active"] == 1 and sent[-1]["speed"] == 5.0


def test_run_answers_each_request_in_order():
    helper, out = _host(FakeService())
    code = helper.run(_frames({"id": 1, "cmd": "hello"}, {"id": 2, "cmd": "nope"}))
    assert code == 0
    first, second = _replies(out)
    assert first["id"] == 1 and first["ok"] and "version" in first
    assert second == {"id": 2, "ok": False, "error": "Unknown command 'nope'"}


# -- folders ------------------------------------------------------------------------------
def test_forgedls_folder_is_its_output_dir_setting(tmp_path, home):
    config = Path(os.environ["XDG_CONFIG_HOME"]) / "forgedl"
    config.mkdir(parents=True)
    (config / "config.toml").write_text('download_dir = "~/Saved"\n')
    assert host.output_dir() == home / "Saved"


def test_without_the_setting_it_is_the_desktops_downloads_folder(home):
    assert host.output_dir() == home / "Downloads"
    dirs = Path(os.environ["XDG_CONFIG_HOME"])
    dirs.mkdir(parents=True, exist_ok=True)
    (dirs / "user-dirs.dirs").write_text('XDG_DOWNLOAD_DIR="$HOME/Téléchargements"\n')
    assert host.output_dir() == home / "Téléchargements"


def _dialog(tmp_path, monkeypatch, name: str, script: str) -> None:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    program = bin_dir / name
    program.write_text(f"#!/bin/sh\n{script}\n")
    program.chmod(0o755)
    monkeypatch.setenv("PATH", str(bin_dir))


def test_choose_opens_the_desktops_folder_dialog(tmp_path, monkeypatch):
    _dialog(tmp_path, monkeypatch, "zenity", 'echo "$4" > "$0.args"; echo /picked/folder')
    helper, _ = _host(FakeService())
    reply = _ask(helper, cmd="choose_folder", start=str(tmp_path))
    assert reply == {"id": 1, "ok": True, "folder": "/picked/folder"}
    assert (tmp_path / "bin" / "zenity.args").read_text().strip() == f"--filename={tmp_path}/"


def test_choose_cancelled_is_said(tmp_path, monkeypatch):
    _dialog(tmp_path, monkeypatch, "kdialog", "exit 1")
    helper, _ = _host(FakeService())
    assert _ask(helper, cmd="choose_folder") == {"id": 1, "ok": True, "cancelled": True}


def test_choose_without_a_dialog_says_what_to_install(tmp_path, monkeypatch):
    (tmp_path / "empty").mkdir()
    monkeypatch.setenv("PATH", str(tmp_path / "empty"))
    helper, _ = _host(FakeService())
    reply = _ask(helper, cmd="choose_folder")
    assert reply["ok"] is False and "install zenity or kdialog" in reply["error"]


# -- the helper as the browser runs it -------------------------------------------------------
def _talk(proc: subprocess.Popen, message: dict, timeout: float = 30.0) -> dict:
    proc.stdin.write(encode_message(message))
    proc.stdin.flush()
    return _next(proc, timeout)


def _next(proc: subprocess.Popen, timeout: float = 30.0) -> dict:
    import select

    ready, _, _ = select.select([proc.stdout], [], [], timeout)
    assert ready, "the helper sent nothing"
    message = read_message(proc.stdout)
    assert message is not None, "the helper closed its output"
    return message


def test_the_helper_starts_a_stopped_service_and_hands_over(tmp_path):
    server = FileServer({"/a.bin": b"forgedl" * 20000}).start()
    proc = subprocess.Popen(
        [sys.executable, "-m", "forgedl.browser.host", "chrome-extension://x/"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    try:
        assert not api.is_running()
        reply = _talk(proc, {
            "id": 1, "cmd": "add", "url": server.url("/a.bin"),
            "folder": str(tmp_path / "saved"), "site": SITE, "confirm": True,
        })
        assert reply["ok"], reply
        assert reply["result"] == "added"
        assert api.is_running()

        assert _talk(proc, {"id": 2, "cmd": "watch"}) == {"id": 2, "ok": True}
        deadline = time.monotonic() + 30
        status = None
        while time.monotonic() < deadline and status != "completed":
            event = _next(proc)
            if event.get("event") == "downloads":
                status = event["downloads"][0]["status"]
        assert status == "completed"
        assert (tmp_path / "saved" / "a.bin").read_bytes() == b"forgedl" * 20000
        assert server.requests_for("/a.bin")[-1].headers["Cookie"] == "session=s3cret"
    finally:
        proc.stdin.close()
        assert proc.wait(timeout=10) == 0
        proc.stdout.close()
        stderr = proc.stderr.read().decode()
        proc.stderr.close()
        server.stop()
    assert "s3cret" not in stderr


def test_hand_overs_at_once_to_a_stopped_service_are_all_added(
    tmp_path, stop_test_services
):
    # Each hand-over runs a helper of its own, and each starts the service: one
    # takes its lock, and the other two wait for it to answer (#125).
    names = ["a.bin", "b.bin", "c.bin"]
    server = FileServer({f"/{name}": b"forgedl" * 1000 for name in names}).start()
    log = api.get_lifecycle().runtime_dir / "service.log"
    # The service that takes the lock waits in its set-up for the database's
    # lock, held here, until the other two have exited.
    setup = api.get_lifecycle()
    assert setup.acquire_database_shared_lock()
    helpers = [
        subprocess.Popen(
            [sys.executable, "-m", "forgedl.browser.host", "chrome-extension://x/"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        for _ in names
    ]
    try:
        assert not api.is_running()
        for name, proc in zip(names, helpers, strict=True):
            proc.stdin.write(encode_message({
                "id": 1, "cmd": "add", "url": server.url(f"/{name}"),
                "folder": str(tmp_path / "saved"), "site": SITE,
            }))
            proc.stdin.flush()

        def two_have_exited() -> bool:
            return (
                log.exists()
                and log.read_text().count("Another instance") == 2
                and len(marked_services(stop_test_services)) == 1
            )

        deadline = time.monotonic() + 30
        while not two_have_exited() and time.monotonic() < deadline:
            time.sleep(0.05)
        assert two_have_exited()
        time.sleep(0.5)  # their helpers' starts see it before the third answers
        setup.release_database_lock()
        replies = [_next(proc) for proc in helpers]
    finally:
        setup.release_database_lock()
        for proc in helpers:
            proc.stdin.close()
        codes = [proc.wait(timeout=10) for proc in helpers]
        for proc in helpers:
            proc.stdout.close()
            proc.stderr.close()
        server.stop()

    assert [(r["ok"], r.get("result")) for r in replies] == [(True, "added")] * 3, (
        replies
    )
    assert codes == [0, 0, 0]
    downloads = api.ServiceAPI().list_downloads()
    assert sorted(Path(d.output_path).name for d in downloads) == names
    assert log.read_text().count("Another instance") == 2
    assert len(marked_services(stop_test_services)) == 1


def _becomes(download_id: int, statuses: tuple[str, ...], timeout: float = 30.0):
    service = api.ServiceAPI()
    deadline = time.monotonic() + timeout
    info = None
    while time.monotonic() < deadline:
        info = service.info(download_id)
        if info.status in statuses:
            return info
        time.sleep(0.05)
    raise AssertionError(f"download {download_id} is {info and info.status}, not {statuses}")


def _fetched_before(download_id: int) -> int:
    """The bytes a download's chunk folder holds."""
    folders = (get_data_dir() / "chunks").glob(f"download_{download_id}_*")
    return sum(p.stat().st_size for f in folders for p in f.rglob("*") if p.is_file())


def test_withdraw_through_the_service_gives_back_the_users_own_download(tmp_path):
    # The user's download of an address is paused, with bytes fetched; a
    # browser download of that address is handed over (resumed), and the
    # browser finishes first. Then the same while ForgeDL's runs (active).
    data = bytes(i % 251 for i in range(1200 * 1024))
    server = FileServer({"/slow.bin": data}, rate=64 * 1024).start()  # per connection
    folder = tmp_path / "saved"
    helper = Host(io.BytesIO())
    try:
        url = server.url("/slow.bin")
        first = _ask(helper, cmd="add", url=url, folder=str(folder))
        assert first["ok"] and first["result"] == "added", first
        ten = first["download_id"]
        wait_for = time.monotonic() + 30
        while time.monotonic() < wait_for and not _fetched_before(ten):
            time.sleep(0.05)
        assert _ask(helper, cmd="pause", download_id=ten)["ok"]
        _becomes(ten, ("paused",))
        fetched = _fetched_before(ten)
        assert fetched > 0

        again = _ask(helper, cmd="add", url=url, folder=str(folder), confirm=True)
        assert again["ok"] and again["result"] == "resumed", again
        assert again["download_id"] == ten
        reply = _ask(helper, cmd="withdraw", download_id=ten, result="resumed",
                     remove_file=False, browser_path=str(folder / "slow (1).bin"))
        assert reply["ok"], reply
        assert _becomes(ten, ("paused",)).status == "paused"
        assert [d.id for d in api.ServiceAPI().list_downloads()] == [ten]
        assert _fetched_before(ten) >= fetched, "the bytes fetched before went"

        assert _ask(helper, cmd="resume", download_id=ten)["ok"]
        running = _ask(helper, cmd="add", url=url, folder=str(folder), confirm=True)
        assert running["ok"] and running["result"] == "active", running
        reply = _ask(helper, cmd="withdraw", download_id=ten, result="active",
                     remove_file=True, browser_path=str(folder / "slow (1).bin"))
        assert reply["ok"], reply
        _becomes(ten, ("completed",), timeout=60)
        assert (folder / "slow.bin").read_bytes() == data
    finally:
        helper.close()
        server.stop()


def test_site_request_reaches_the_service_as_given():
    site = SiteRequest.from_params(SITE)
    assert site.cookies == (SiteCookie("session", "s3cret", "127.0.0.1"),)
    assert json.loads(json.dumps(site.to_params())) == {**SITE}
