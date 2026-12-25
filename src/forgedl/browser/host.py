"""The native messaging helper: the browser extension's way to ForgeDL (#22).

The browser starts this program when the extension calls it (``forgedl browser
install`` registers it with each browser) and talks to it over its standard
input and output. Each message is a 32-bit length in the machine's byte order,
then that many bytes of UTF-8 JSON, as Firefox and the Chrome family define
native messaging. It opens no network port: only the extensions its manifests
name can start it. It reaches the service's Unix socket through the client API
(:mod:`forgedl.api`), and starts the service first when it is not running, as
``forgedl service start`` does.

A request is ``{"id": N, "cmd": NAME, ...}``; its reply is ``{"id": N, "ok":
true, ...}``, or ``{"id": N, "ok": false, "error": TEXT}``. The commands:

- ``hello``: this forgedl's version and its download folder (``output_dir``).
- ``add``: hand a download over: ``url``, and optionally ``filename``,
  ``folder`` (ForgeDL's own by default), ``site`` (the cookies, referer and
  user agent for this download only, :mod:`forgedl.site_request`) and
  ``confirm`` with ``expect_size``: wait until ForgeDL is fetching the file
  (or it failed, or its size is not the browser's). A download the browser
  began names its file as ``browser_path``: saved in that file's folder,
  ForgeDL takes that very path, so the file keeps the browser's name, and
  never removes a file there. A download of the same address in the same
  folder that is paused, failed or cancelled is resumed with the new
  ``site`` instead of added again. The reply's ``result`` is ``added``,
  ``resumed`` or ``active`` (it was running already).
- ``pause``, ``resume``: one download (``download_id``); a resume of a failed
  or cancelled download retries it.
- ``downloads``: the downloads, as the popup shows them, their ``total``, how
  many are being fetched (``active``) and their bytes a second added up
  (``speed``). When the rows pass a message's 1 MiB, those that fit are sent:
  the ones being fetched, then those waiting for a free slot, then the newest
  (:func:`listing`); ``total``, ``active`` and ``speed`` still count every
  download.
- ``watch``: the same, then again each time they change (at most 5 times a
  second), as ``{"event": "downloads", "downloads": [...], "total": N,
  "active": N, "speed": B}``, until the browser closes the connection.
  ``{"event": "service", "running": false}`` says the service went; the
  helper starts it again.
- ``choose_folder``: the desktop's folder dialog (zenity or kdialog), from
  ``start``: ``{"folder": PATH}``, or ``{"cancelled": true}``.
- ``withdraw``: the browser finished a download it handed over before ForgeDL
  could. ``result`` is the hand-over's: a download it ``added`` is cancelled
  and its record deleted, and with ``remove_file`` the file that hand-over
  began, unless it is at the browser's own ``browser_path``, where the file is
  the browser's; an older one it ``resumed`` is paused again, record and file
  kept; one that was ``active`` already is left as it is.

Nothing a request carries is logged: the helper's own warnings go to its
standard error, which the browser keeps in its log, and name no cookie, URL or
file.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import stat
import struct
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import BinaryIO

from .. import api
from ..config import ConfigManager
from ..service.events import Outcome, StreamState
from ..site_request import SiteRequest
from ..utils import filename_from_url

logger = logging.getLogger(__name__)

# The largest message a browser takes from a helper is 1 MiB; ForgeDL's
# requests are far smaller, so a longer one is refused.
MAX_MESSAGE = 1024 * 1024
# What a list of downloads leaves of a message for its other fields.
ENVELOPE = 1024

# How long ``add`` with ``confirm`` waits for ForgeDL to start fetching.
CONFIRM_TIMEOUT = 20.0
# How long the service has to start.
START_TIMEOUT = 10.0
# The fewest seconds between two ``downloads`` events of a watch.
WATCH_INTERVAL = 0.2
# How long a watch waits before it tries a service that went again.
WATCH_RETRY = 1.0

# The statuses a hand-over of the same address resumes, and those it finds
# running.
RESUMABLE = ("paused", "failed", "cancelled")
ACTIVE = ("pending", "downloading")
# The order the popup's rows fit in a message (listing): those being fetched,
# then those waiting for a free slot, then the rest.
RANK = {"downloading": 0, "pending": 1}
# What ``add`` did with a hand-over (its reply's ``result``).
RESULTS = ("added", "resumed", "active")
# The suffixes kept whole when a file name gets a number: "a (1).tar.gz".
DOUBLE_SUFFIXES = (".tar.gz", ".tar.xz", ".tar.bz2", ".tar.zst", ".tar.lz")


class ProtocolError(Exception):
    """A message that does not follow native messaging's framing."""


class HandOverFailed(Exception):
    """A request that could not be done; the message is the reply's error."""


# -- framing ----------------------------------------------------------------
def read_message(stream: BinaryIO) -> dict | None:
    """The next message, or None when the browser closed the connection.

    :raises ProtocolError: when it is cut short, too long or not a JSON object.
    """
    header = stream.read(4)
    if not header:
        return None
    if len(header) < 4:
        raise ProtocolError("a message's length was cut short")
    (length,) = struct.unpack("=I", header)
    if length > MAX_MESSAGE:
        raise ProtocolError(f"a message of {length} bytes is too long")
    data = stream.read(length)
    if len(data) < length:
        raise ProtocolError("a message was cut short")
    try:
        message = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError(f"a message is not JSON: {exc}") from None
    if not isinstance(message, dict):
        raise ProtocolError("a message is not a JSON object")
    return message


def encode_message(message: dict) -> bytes:
    """``message`` framed for the browser."""
    data = json.dumps(message, separators=(",", ":")).encode("utf-8")
    if len(data) > MAX_MESSAGE:
        raise ProtocolError(f"a reply of {len(data)} bytes is too long")
    return struct.pack("=I", len(data)) + data


# -- folders and names --------------------------------------------------------
def desktop_download_dir() -> Path:
    """The desktop's Downloads folder (``XDG_DOWNLOAD_DIR`` of user-dirs.dirs),
    or ``~/Downloads``."""
    home = Path.home()
    config_home = os.environ.get("XDG_CONFIG_HOME")
    base = Path(config_home) if config_home else home / ".config"
    try:
        lines = (base / "user-dirs.dirs").read_text(encoding="utf-8").splitlines()
    except OSError:
        lines = []
    for line in lines:
        key, _, value = line.partition("=")
        if key.strip() != "XDG_DOWNLOAD_DIR":
            continue
        value = value.strip().strip('"')
        value = value.replace("$HOME", str(home)).replace("${HOME}", str(home))
        if value.startswith("/") and Path(value) != home:
            return Path(value)
    return home / "Downloads"


def output_dir() -> Path:
    """ForgeDL's download folder: its ``output-dir`` setting (``download_dir``
    in config.toml), else the desktop's Downloads folder."""
    return ConfigManager().load_download_dir() or desktop_download_dir()


def safe_name(name: object) -> str:
    """A file name the browser suggested, as one name in a folder: no folder
    part, no control characters; empty when nothing is left."""
    if not isinstance(name, str):
        return ""
    name = name.replace("\\", "/").rsplit("/", 1)[-1]
    name = "".join(c for c in name if c.isprintable()).strip()
    if name in ("", ".", ".."):
        return ""
    while len(name.encode("utf-8")) > 255:
        name = name[:-1]
    return name


def numbered(path: Path, number: int) -> Path:
    """``path`` with ``(number)`` before its suffix: ``a (1).iso``."""
    name = path.name
    lowered = name.lower()
    suffix = next((s for s in DOUBLE_SUFFIXES if lowered.endswith(s)), path.suffix)
    stem = name[: len(name) - len(suffix)] if suffix else name
    return path.with_name(f"{stem} ({number}){suffix}")


def unique_path(path: Path, taken: set[Path]) -> Path:
    """``path``, or the first numbered one that is neither a file nor taken
    by another download."""
    candidate = path
    number = 0
    while candidate in taken or candidate.exists():
        number += 1
        candidate = numbered(path, number)
    return candidate


def browser_file(value: object) -> Path | None:
    """The file a browser download is saved as, from its full path; None when
    ``value`` is not one."""
    if not isinstance(value, str) or not value.strip():
        return None
    path = Path(value.strip())
    if not path.is_absolute() or not path.name or safe_name(path.name) != path.name:
        return None
    return path


def free_for_takeover(path: Path) -> bool:
    """Whether a browser that is still downloading to ``path`` leaves it to
    ForgeDL: nothing is there yet (the Chrome family writes NAME.crdownload
    until it finishes), or only Firefox's empty placeholder (it writes
    NAME.part beside it). A file with bytes in it is the browser's own,
    finished already."""
    try:
        status = path.lstat()
    except FileNotFoundError:
        return True
    except OSError:
        return False
    return stat.S_ISREG(status.st_mode) and status.st_size == 0


def folder_dialogs(start: Path) -> list[list[str]]:
    """The folder dialogs to try, in order: GNOME's, KDE's, and look-alikes."""
    title = "Save with ForgeDL"
    zenity_like = ["--file-selection", "--directory", f"--title={title}",
                   f"--filename={start}/"]
    return [
        ["zenity", *zenity_like],
        ["kdialog", "--getexistingdirectory", str(start), "--title", title],
        ["qarma", *zenity_like],
        ["yad", "--file", "--directory", f"--title={title}", f"--filename={start}/"],
    ]


def choose_folder(start: Path) -> Path | None:
    """Ask the desktop's folder dialog for a folder; None when it was cancelled.

    :raises HandOverFailed: when no folder dialog is installed.
    """
    for argv in folder_dialogs(start):
        program = shutil.which(argv[0])
        if program is None:
            continue
        done = subprocess.run(
            [program, *argv[1:]],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            check=False,
        )
        chosen = done.stdout.strip()
        if done.returncode != 0 or not chosen:
            return None
        return Path(chosen)
    raise HandOverFailed(
        "No folder dialog was found: install zenity or kdialog, or type the folder"
    )


# -- what the popup shows -------------------------------------------------------
def row(download) -> dict:
    """One download as the popup draws it (an api.DownloadInfo, or a stream
    DownloadState)."""
    path = Path(download.output_path or "")
    total = download.total_bytes
    done = download.downloaded_bytes or 0
    progress = getattr(download, "progress", None)
    if progress is None:
        progress = done * 100 / total if total else 0.0
    return {
        "id": download.id,
        "url": download.url,
        "name": path.name or filename_from_url(download.url),
        "folder": str(path.parent) if path.name else "",
        "status": download.status,
        "downloaded_bytes": done,
        "total_bytes": total,
        "progress": round(float(progress), 1),
        "speed": float(getattr(download, "speed_bytes_per_sec", 0.0) or 0.0),
        "error": download.error,
    }


def listing(downloads) -> dict:
    """The popup's rows of ``downloads`` that fit in one message
    (``downloads``), how many downloads there are (``total``), how many of
    them are being fetched (``active``) and their bytes a second added up
    (``speed``): the popup's summary.

    A browser takes no message over 1 MiB from its helper, which some 3,500
    rows pass. The rows go in this order until the message is full: those
    being fetched, those waiting for a free slot, then the rest; each of
    these newest first. The oldest are left out, but the summary counts every
    download, so thousands being fetched at once are all counted.
    """
    rows = sorted(
        (row(d) for d in downloads),
        key=lambda r: (RANK.get(r["status"], len(RANK)), -r["id"]),
    )
    fetching = [r for r in rows if r["status"] == "downloading"]
    room = MAX_MESSAGE - ENVELOPE - 2  # the list's brackets
    kept = []
    for one in rows:
        size = len(json.dumps(one, separators=(",", ":"))) + 1  # and a comma
        if size <= room:
            kept.append(one)
            room -= size
    return {
        "downloads": kept,
        "total": len(rows),
        "active": len(fetching),
        "speed": sum(r["speed"] for r in fetching),
    }


class Host:
    """One connection from the browser: its requests, its replies and its watch.

    :param out: Where messages to the browser go (standard output).
    :param service: The client API (tests pass a stand-in).
    :param start_service: Starts the service unless it runs; raises
        :class:`~forgedl.api.ServiceStartFailed` when it cannot.
    :param open_stream: Opens a connection subscribed to the service's event
        stream (:meth:`forgedl.api.EventStream.open`).
    """

    def __init__(
        self,
        out: BinaryIO,
        service: api.ServiceAPI | None = None,
        start_service: Callable[[], object] | None = None,
        open_stream: Callable[[], api.EventStream] | None = None,
    ) -> None:
        self._out = out
        self._service = service or api.ServiceAPI()
        self._start_service = start_service or _start_service
        self._open_stream = open_stream or _open_stream
        self._write_lock = threading.Lock()
        self._closed = threading.Event()
        self._watch: threading.Thread | None = None

    # -- the connection --------------------------------------------------------
    def send(self, message: dict) -> None:
        """Send one message to the browser (from any thread)."""
        frame = encode_message(message)
        with self._write_lock:
            self._out.write(frame)
            self._out.flush()

    def run(self, stream: BinaryIO) -> int:
        """Answer requests until the browser closes the connection; the exit
        code."""
        try:
            while True:
                try:
                    message = read_message(stream)
                except ProtocolError as exc:
                    logger.warning("Closing: %s", exc)
                    return 1
                if message is None:
                    return 0
                reply = self.handle(message)
                try:
                    self.send(reply)
                except (OSError, ValueError):
                    return 0  # the browser went
                except ProtocolError as exc:
                    logger.warning("Closing: %s", exc)
                    return 1
        finally:
            self.close()

    def close(self) -> None:
        """Stop the watch, if one runs."""
        self._closed.set()
        if self._watch is not None:
            self._watch.join(timeout=5)

    def handle(self, message: dict) -> dict:
        """The reply to one request."""
        request_id = message.get("id")
        command = message.get("cmd")
        handler = self._COMMANDS.get(command) if isinstance(command, str) else None
        if handler is None:
            return {"id": request_id, "ok": False, "error": f"Unknown command {command!r}"}
        try:
            reply = handler(self, message)
        except (HandOverFailed, api.ServiceError) as exc:
            return {"id": request_id, "ok": False, "error": str(exc)}
        except Exception as exc:
            # One request that fails does not end the connection.
            logger.exception("The %s request failed", command)
            return {"id": request_id, "ok": False, "error": f"ForgeDL failed: {exc}"}
        return {"id": request_id, "ok": True, **reply}

    # -- the service -----------------------------------------------------------
    def _ensure_service(self) -> None:
        try:
            self._start_service()
        except api.ServiceStartFailed as exc:
            raise HandOverFailed(f"ForgeDL's service could not start: {exc}") from None

    # -- commands --------------------------------------------------------------
    def _hello(self, message: dict) -> dict:
        return {
            "version": api.client_version(),
            "output_dir": str(output_dir()),
            "home": str(Path.home()),
        }

    def _add(self, message: dict) -> dict:
        url = message.get("url")
        if not isinstance(url, str) or not url.startswith(("http://", "https://")):
            raise HandOverFailed("ForgeDL takes HTTP and HTTPS addresses only")
        try:
            site = SiteRequest.from_params(message.get("site"))
        except ValueError as exc:
            raise HandOverFailed(str(exc)) from None
        folder = self._folder(message.get("folder"))
        name = safe_name(message.get("filename")) or filename_from_url(url)
        browser = browser_file(message.get("browser_path"))

        self._ensure_service()
        downloads = self._service.list_downloads()
        same = [
            d
            for d in downloads
            if d.url == url and d.output_path and Path(d.output_path).parent == folder
        ]
        active = next((d for d in same if d.status in ACTIVE), None)
        if active is not None:
            return self._added("active", active.id, Path(active.output_path))

        result = "added"
        made: Path | None = None
        again = next((d for d in reversed(same) if d.status in RESUMABLE), None)
        download_id = None
        if again is not None:
            try:
                if again.status == "paused":
                    self._service.resume(again.id, site)
                else:
                    self._service.retry(again.id, site)
                download_id, path, result = again.id, Path(again.output_path), "resumed"
            except api.ServiceRefused as exc:
                # A file in the way, say: it is added again under a new name.
                logger.info("Download %s cannot be resumed: %s", again.id, exc)
        if download_id is None:
            taken = {Path(d.output_path) for d in downloads if d.output_path}
            if (
                browser is not None
                and browser.parent == folder
                and browser not in taken
                and free_for_takeover(browser)
            ):
                # The browser's own name. Should the browser finish first, the
                # file there is its own, so it is never removed (made: None).
                path = browser
            else:
                path = unique_path(folder / name, taken)
                # A file ForgeDL began is removed with it, when the browser's
                # file is known to be elsewhere: without browser_path, a path
                # free now may be the one the browser is about to finish at.
                made = path if browser is not None and path != browser else None
            download_id = self._service.add(url, path, site).download_id

        if message.get("confirm"):
            expect = message.get("expect_size")
            expect = expect if isinstance(expect, int) and expect > 0 else None
            problem = self._started(download_id, expect)
            if problem is not None:
                self._withdraw(download_id, made, keep=result == "resumed")
                raise HandOverFailed(problem)
        return self._added(result, download_id, path)

    @staticmethod
    def _added(result: str, download_id: int, path: Path) -> dict:
        return {
            "result": result,
            "download_id": download_id,
            "output_path": str(path),
            "name": path.name,
        }

    @staticmethod
    def _folder(value: object) -> Path:
        if value is None or value == "":
            return output_dir()
        if not isinstance(value, str):
            raise HandOverFailed("The folder must be text")
        folder = Path(value.strip()).expanduser()
        if not folder.is_absolute():
            raise HandOverFailed(f"Not a full folder path: {value}")
        if folder.exists() and not folder.is_dir():
            raise HandOverFailed(f"Not a folder: {folder}")
        return folder

    def _started(self, download_id: int, expect_size: int | None) -> str | None:
        """Wait until ForgeDL fetches the download; None when it does (or the
        wait ended with no answer), else why it cannot."""
        stream = self._open_stream()
        state = StreamState()
        deadline = time.monotonic() + CONFIRM_TIMEOUT
        try:
            while time.monotonic() < deadline:
                event = stream.read_event(timeout=0.5)
                if event is None:
                    if not stream.is_connected():
                        return "ForgeDL's service went away"
                    continue
                if state.receive(event) is Outcome.GAP:
                    stream.subscribe()
                    continue
                download = state.downloads.get(download_id)
                if download is None:
                    continue
                verdict = _verdict(download, expect_size)
                if verdict is not None:
                    return verdict or None
            logger.info("Download %s has not started yet; ForgeDL keeps it", download_id)
            return None
        finally:
            stream.disconnect()

    def _withdraw(self, download_id: int, made: Path | None, *, keep: bool) -> None:
        """Take back a hand-over the browser downloads itself: cancel it, delete
        its record and the file this hand-over began. An older download it
        resumed (``keep``) is paused again instead, as it was."""
        try:
            info = self._service.info(download_id)
            if keep:
                if info.status in ACTIVE:
                    self._service.pause(download_id)
                return
            if info.status in ACTIVE or info.status == "paused":
                self._service.cancel(download_id)
            self._service.delete([download_id])
        except api.ServiceError as exc:
            logger.warning("Could not take download %s back: %s", download_id, exc)
        if made is not None and not keep:
            try:
                made.unlink(missing_ok=True)
            except OSError as exc:
                logger.warning("Could not remove a file begun for download %s: %s",
                               download_id, exc)

    def _withdraw_command(self, message: dict) -> dict:
        """The browser finished a download it handed over first. Only a
        download that hand-over added (``result``) is taken back: cancelled
        and its record deleted; with ``remove_file``, its file too, when the
        record is a new one and its path is not the browser's
        (``browser_path``): a file there is the one the browser finished,
        whatever ForgeDL wrote before. An older download it resumed is paused
        again, and one that was running already is left alone: both were the
        user's before the hand-over."""
        download_id = _download_id(message)
        result = message.get("result")
        if result not in RESULTS:
            raise HandOverFailed(
                "withdraw needs the hand-over's result: added, resumed or active"
            )
        if result == "active":
            return {"download_id": download_id}
        browser = browser_file(message.get("browser_path"))
        self._ensure_service()
        info = self._service.info(download_id)
        made = None
        recent = info.created_at is not None and time.time() - info.created_at < 600
        added = result == "added"
        if added and message.get("remove_file") and recent and browser:
            path = Path(info.output_path) if info.output_path else browser
            made = path if path != browser else None
        self._withdraw(download_id, made, keep=not added)
        return {"download_id": download_id}

    def _pause(self, message: dict) -> dict:
        download_id = _download_id(message)
        self._ensure_service()
        changed = self._service.pause(download_id)
        return {"download_id": download_id, "status": changed.status}

    def _resume(self, message: dict) -> dict:
        download_id = _download_id(message)
        self._ensure_service()
        info = self._service.info(download_id)
        if info.status == "paused":
            changed = self._service.resume(download_id)
        elif info.status in ("failed", "cancelled"):
            changed = self._service.retry(download_id)
        else:
            raise HandOverFailed(f"Download {download_id} is {info.status}: nothing to resume")
        return {"download_id": download_id, "status": changed.status}

    def _downloads(self, message: dict) -> dict:
        self._ensure_service()
        return listing(self._service.list_downloads())

    def _watch_command(self, message: dict) -> dict:
        if self._watch is None:
            self._watch = threading.Thread(
                target=self._watch_loop, name="forgedl-watch", daemon=True
            )
            self._watch.start()
        return {}

    def _choose_folder(self, message: dict) -> dict:
        start = message.get("start")
        folder = Path(start).expanduser() if isinstance(start, str) and start else output_dir()
        while not folder.is_dir() and folder != folder.parent:
            folder = folder.parent
        chosen = choose_folder(folder)
        if chosen is None:
            return {"cancelled": True}
        return {"folder": str(chosen)}

    _COMMANDS = {
        "hello": _hello,
        "add": _add,
        "pause": _pause,
        "resume": _resume,
        "downloads": _downloads,
        "watch": _watch_command,
        "choose_folder": _choose_folder,
        "withdraw": _withdraw_command,
    }

    # -- the watch -------------------------------------------------------------
    def _watch_loop(self) -> None:
        """Send the downloads, then each change, until the browser goes."""
        while not self._closed.is_set():
            try:
                self._ensure_service()
                stream = self._open_stream()
            except (HandOverFailed, api.ServiceError) as exc:
                self._notify({"event": "service", "running": False, "error": str(exc)})
                self._closed.wait(WATCH_RETRY)
                continue
            try:
                self._follow(stream)
            except (OSError, ValueError):
                return  # the browser went
            except ProtocolError as exc:
                # A list fits (listing); should a message not, the browser's
                # log and the popup say why the watch ended.
                logger.warning("The watch stopped: %s", exc)
                self._notify({"ok": False, "error": f"ForgeDL's list stopped: {exc}"})
                return
            finally:
                stream.disconnect()
            if not self._closed.is_set():
                self._notify({"event": "service", "running": False})
                self._closed.wait(WATCH_RETRY)

    def _follow(self, stream: api.EventStream) -> None:
        state = StreamState()
        sent_at = 0.0
        dirty = False
        while not self._closed.is_set():
            event = stream.read_event(timeout=WATCH_INTERVAL)
            if event is None:
                if not stream.is_connected():
                    return
            elif state.receive(event) is Outcome.GAP:
                stream.subscribe()
                continue
            else:
                dirty = True
            now = time.monotonic()
            if dirty and state.synced and now - sent_at >= WATCH_INTERVAL:
                self.send({
                    "event": "downloads",
                    "running": True,
                    **listing(state.ordered()),
                })
                sent_at, dirty = now, False

    def _notify(self, message: dict) -> None:
        try:
            self.send(message)
        except (OSError, ValueError):
            self._closed.set()


def _verdict(download, expect_size: int | None) -> str | None:
    """Whether a download ForgeDL was handed has started: ``""`` when it
    fetches the file, the reason when it cannot, None while it is too soon to
    tell."""
    if download.status in ("completed", "verified"):
        if expect_size and download.total_bytes and download.total_bytes != expect_size:
            return _size_problem(download.total_bytes, expect_size)
        return ""
    if download.status in ("failed", "cancelled"):
        return download.error or f"ForgeDL's download {download.status}"
    if download.total_bytes is not None or (download.downloaded_bytes or 0) > 0:
        if expect_size and download.total_bytes and download.total_bytes != expect_size:
            return _size_problem(download.total_bytes, expect_size)
        return ""
    return None


def _size_problem(got: int, expected: int) -> str:
    return (
        f"The server sent ForgeDL a file of {got} bytes, "
        f"and the browser one of {expected}"
    )


def _download_id(message: dict) -> int:
    value = message.get("download_id")
    if not isinstance(value, int) or isinstance(value, bool):
        raise HandOverFailed("download_id must be a number")
    return value


def _start_service() -> None:
    api.start_service(timeout=START_TIMEOUT)


def _open_stream() -> api.EventStream:
    return api.EventStream.open(api.get_lifecycle().get_socket_path())


def main(argv: list[str] | None = None) -> int:
    """Run the helper on standard input and output (the browser passes the
    caller's manifest or origin as arguments, which it does not need)."""
    logging.basicConfig(
        level=logging.WARNING,
        stream=sys.stderr,
        format="forgedl browser helper: %(levelname)s: %(message)s",
    )
    return Host(sys.stdout.buffer).run(sys.stdin.buffer)


if __name__ == "__main__":
    sys.exit(main())
