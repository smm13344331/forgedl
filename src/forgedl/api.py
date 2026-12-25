"""The client API: every operation the CLI and the interactive app send to the service.

``forgedl`` has two front ends, the Typer CLI (:mod:`forgedl.cli`) and the
interactive app (:mod:`forgedl.interactive`). Both reach the background service
only through this module:

- :class:`ServiceAPI`: the requests (add, list, info, pause, resume, cancel,
  retry, verify, their ``--all`` forms, flush and health), each with typed
  parameters and a typed result. The CLI sends each request on a connection of
  its own (:func:`send_ipc_request`).
- :class:`EventStream`: a connection subscribed to the service's event stream
  (:mod:`forgedl.service.events`): a snapshot of every download, then each
  change. ``download --watch`` reads it.
- The async forms, :class:`AsyncServiceAPI` and :class:`AsyncEventStream`: the
  same requests and stream on an asyncio loop
  (:class:`~forgedl.service.async_client.AsyncIPCClient`). The interactive app
  uses them on prompt_toolkit's loop, sending its requests on its subscribed
  connection (:meth:`AsyncEventStream.send`). Each request is defined once
  (:class:`_Call`) and sent by both forms, so they ask and answer alike.
- The service itself: :func:`ensure_service`, :func:`start_service`,
  :func:`stop_service`, :func:`is_running` and :func:`service_status`.

An operation that does not succeed raises a :class:`ServiceError`; ``str()`` of
it is the message to show. What to print, and how, is the front end's: this
module imports no Rich, Typer or prompt_toolkit.
"""

from __future__ import annotations

import math
import os
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, fields
from pathlib import Path
from typing import Any

from .models import DownloadStatus
from .service import lifecycle as _lifecycle
from .service.async_client import AsyncIPCClient
from .service.client import IPCClient
from .service.ipc import DEFAULT_TIMEOUT
from .site_request import SiteRequest

# The requests' method names, as the service's handler knows them.
ADD_DOWNLOAD = "ADD_DOWNLOAD"
LIST_DOWNLOADS = "LIST_DOWNLOADS"
GET_DOWNLOAD = "GET_DOWNLOAD"
GET_HISTORY = "GET_HISTORY"
DELETE_HISTORY = "DELETE_HISTORY"
PAUSE_DOWNLOAD = "PAUSE_DOWNLOAD"
RESUME_DOWNLOAD = "RESUME_DOWNLOAD"
CANCEL_DOWNLOAD = "CANCEL_DOWNLOAD"
RETRY_DOWNLOAD = "RETRY_DOWNLOAD"
VERIFY_DOWNLOAD = "VERIFY_DOWNLOAD"
BULK_PAUSE_DOWNLOADS = "BULK_PAUSE_DOWNLOADS"
BULK_RESUME_DOWNLOADS = "BULK_RESUME_DOWNLOADS"
BULK_RETRY_DOWNLOADS = "BULK_RETRY_DOWNLOADS"
BULK_VERIFY_DOWNLOADS = "BULK_VERIFY_DOWNLOADS"
HEALTH = "HEALTH"

# The records a flush deletes unless it is told to delete every one.
FLUSHABLE_STATUSES = (
    DownloadStatus.COMPLETED.value,
    DownloadStatus.VERIFIED.value,
    DownloadStatus.CANCELLED.value,
    DownloadStatus.FAILED.value,
)

# How long ``download`` gives a service it has just started before its first
# request.
START_SETTLE = 0.5
# How long a start waits for the new service's socket (``service start``'s
# default ``--timeout``), and at least ``service restart``'s start.
START_TIMEOUT = 10.0
# How long a stop lets the running downloads finish before the service pauses
# the rest and exits, unless it is told otherwise (``service stop --timeout``).
SHUTDOWN_TIMEOUT = _lifecycle.SHUTDOWN_TIMEOUT
# How much longer than that the service is given to go: ``service stop``, and
# ``service restart`` before it starts a new one. At its timeout the service
# pauses the downloads still running, then exits; on a busy machine the pause
# takes seconds (nine downloads took up to 7 s at a load of 11), so this is
# ample. A stop ends as soon as the service has gone.
STOP_GRACE = 30.0
# How often a stop looks whether the service has gone.
_STOP_POLL = 0.1

NOT_RUNNING = "Service is not running. Start the background service first."
NOT_CONNECTED = "Not connected to service"

# How a request reaches the service: (method, params) -> (ok, result, error).
# ``result`` is the reply's ``result``; it is None when the service answered
# with an error of its own, which the transport does not pass on. ``error``
# says why no reply came.
Reply = tuple[bool, dict | None, str | None]
Send = Callable[[str, dict], Reply]
# The same on an asyncio loop: (method, params) -> awaitable (ok, result, error).
AsyncSend = Callable[[str, dict], Awaitable[Reply]]


# -- errors ---------------------------------------------------------------
class ServiceError(Exception):
    """An operation that did not succeed. ``str()`` is the message to show."""


class ServiceNotRunning(ServiceError):
    """Nothing listens on the service's socket."""


class ServiceStartFailed(ServiceError):
    """The service could not be started; the message is its own error."""


class RequestFailed(ServiceError):
    """A request got no reply: no service, no connection, or a timeout."""


class ServiceRefused(ServiceError):
    """The service answered with an error: its ``code`` and ``message``."""

    def __init__(self, message: Any, code: int | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.code = code

    @classmethod
    def from_error(cls, error: Any) -> ServiceRefused:
        """Build one from a reply's ``error`` (``{"code": ..., "message": ...}``)."""
        if isinstance(error, Mapping):
            return cls(error.get("message"), error.get("code"))
        return cls(error)


class DownloadNotFound(ServiceError):
    """The service has no record of the download."""


class UnexpectedReply(ServiceError):
    """A reply without what the request asks for."""


class ShutdownFailed(ServiceError):
    """The service did not accept the shutdown request."""


class StopTimeout(ServiceError):
    """The service was still running when the stop's wait ended."""


class FolderGone(ServiceError):
    """The folder this runs in was deleted, so a relative path names nothing."""


FOLDER_GONE = (
    "The current folder no longer exists: run from a folder that exists, or give "
    "-o an absolute path."
)


# -- results ----------------------------------------------------------------
@dataclass(frozen=True)
class DownloadInfo:
    """A download's record as the service sends it (``list``, ``info``)."""

    id: int
    url: str = ""
    output_path: str = ""
    status: str = ""
    downloaded_bytes: int = 0
    total_bytes: int | None = None
    error: str | None = None
    created_at: int | None = None
    updated_at: int | None = None
    actual_size: int | None = None
    sha256: str | None = None
    expected_sha256: str | None = None
    verified_at: int | None = None
    verification_error: str | None = None

    @classmethod
    def from_dict(cls, data: Mapping) -> DownloadInfo:
        known = {f.name for f in fields(cls)}
        return cls(**{key: value for key, value in data.items() if key in known})


@dataclass(frozen=True)
class Added:
    """A download the service took (``add``).

    ``output_path`` is the file it saves to, as the service's reply names it
    (an existing folder given gets the URL's file name in it); the path sent
    when the reply names none. ``note`` is what the service says of it: why
    it saves under a free name (``setup (1).bin``) when another download
    holds the URL's file name; None when there is nothing to say.
    """

    download_id: int
    url: str
    output_path: Path | None
    note: str | None = None


@dataclass(frozen=True)
class Changed:
    """The answer to a pause, resume, cancel or retry of one download.

    ``status`` is the state the service gives (``paused``, ``resumed``,
    ``cancelled``, ``scheduled``); None when its reply gave none.
    """

    download_id: int
    status: str | None


@dataclass(frozen=True)
class Verification:
    """The answer to a verify of one download.

    ``verified`` is None when the reply said neither yes nor no; with
    ``in_progress`` the result comes later (``info``). ``size_mismatch``: the
    file's size is not the download's known size. ``sha256_changed``: with no
    expected SHA-256, the file's is not ``stored_sha256``, the one its last
    passing verify recorded.
    """

    download_id: int
    in_progress: bool = False
    already_verified: bool = False
    verified: bool | None = None
    size_mismatch: bool = False
    sha256_changed: bool = False
    stored_sha256: str | None = None
    sha256: str | None = None
    expected_sha256: str | None = None
    actual_size: int | None = None
    verified_at: int | None = None
    verification_error: str | None = None
    existing_download_error: str | None = None

    @classmethod
    def from_reply(cls, download_id: int, reply: Mapping | None) -> Verification:
        reply = reply or {}
        return cls(
            download_id=download_id,
            in_progress=bool(reply.get("verification_in_progress")),
            already_verified=reply.get("already_verified") is not None,
            verified=bool(reply["verified"]) if "verified" in reply else None,
            size_mismatch=bool(reply.get("size_mismatch")),
            sha256_changed=bool(reply.get("sha256_changed")),
            stored_sha256=reply.get("stored_sha256"),
            sha256=reply.get("sha256"),
            expected_sha256=reply.get("expected_sha256"),
            actual_size=reply.get("actual_size"),
            verified_at=reply.get("verified_at"),
            verification_error=reply.get("verification_error"),
            existing_download_error=reply.get("existing_download_error"),
        )


@dataclass(frozen=True)
class BulkItem:
    """One download in the answer to an ``--all`` operation.

    ``status`` is what was done to it (``paused``, ``resumed``, ``submitted``,
    ``skipped``, ``failed``); a verify gives ``verified`` and the flags instead
    (as :class:`Verification`'s; ``expected_size`` with ``size_mismatch``),
    and ``error`` says why one failed, or ``skipped`` with its ``reason`` for a
    failed or cancelled download with no file.
    """

    download_id: int | None
    status: str | None = None
    reason: str = "unknown"
    verified: bool = False
    sha256: str | None = None
    expected_sha256: str | None = None
    stored_sha256: str | None = None
    size: int | None = None
    expected_size: int | None = None
    missing_file: bool = False
    inaccessible: bool = False
    checksum_mismatch: bool = False
    size_mismatch: bool = False
    sha256_changed: bool = False
    error: str | None = None

    @classmethod
    def from_dict(cls, data: Mapping) -> BulkItem:
        return cls(
            download_id=data.get("download_id"),
            status=data.get("status"),
            reason=data.get("reason", "unknown"),
            verified=bool(data.get("verified")),
            sha256=data.get("sha256"),
            expected_sha256=data.get("expected_sha256"),
            stored_sha256=data.get("stored_sha256"),
            size=data.get("size"),
            expected_size=data.get("expected_size"),
            missing_file=bool(data.get("missing_file")),
            inaccessible=bool(data.get("inaccessible")),
            checksum_mismatch=bool(data.get("checksum_mismatch")),
            size_mismatch=bool(data.get("size_mismatch")),
            sha256_changed=bool(data.get("sha256_changed")),
            error=data.get("error"),
        )


@dataclass(frozen=True)
class BulkSummary:
    """The counts in the answer to an ``--all`` operation (0 when not given)."""

    eligible: int = 0
    submitted: int = 0
    resumed: int = 0
    paused: int = 0
    skipped: int = 0
    failed: int = 0
    verified: int = 0
    invalid_checksums: int = 0
    size_mismatches: int = 0
    missing_files: int = 0
    inaccessible: int = 0
    ineligible: int = 0
    errors: int = 0

    @classmethod
    def from_dict(cls, data: Mapping) -> BulkSummary:
        known = {f.name for f in fields(cls)}
        return cls(**{key: value for key, value in data.items() if key in known})


@dataclass(frozen=True)
class BulkResult:
    """The answer to an ``--all`` operation: each download, then the counts."""

    items: tuple[BulkItem, ...] = ()
    summary: BulkSummary = field(default_factory=BulkSummary)

    @classmethod
    def from_reply(cls, reply: Mapping | None) -> BulkResult:
        reply = reply or {}
        return cls(
            items=tuple(BulkItem.from_dict(item) for item in reply.get("results", [])),
            summary=BulkSummary.from_dict(reply.get("summary", {})),
        )


@dataclass(frozen=True)
class Health:
    """The service's answer to ``HEALTH``.

    ``running`` is False only while a stop waits for the running downloads:
    ``stopping`` then, with ``stop_in`` the seconds left before it pauses the
    rest (None from a service that does not say).
    """

    running: bool = False
    pid: int | None = None
    lock_held: bool = False
    active_downloads: int = 0
    stop_in: float | None = None

    @property
    def stopping(self) -> bool:
        return not self.running

    @classmethod
    def from_dict(cls, data: Mapping) -> Health:
        stop_in = data.get("stop_in")
        return cls(
            running=data.get("running", False),
            pid=data.get("pid"),
            lock_held=bool(data.get("lock_fd", False)),
            active_downloads=data.get("active_downloads", 0),
            stop_in=float(stop_in) if isinstance(stop_in, (int, float)) else None,
        )


@dataclass(frozen=True)
class ServiceStatus:
    """What ``service status`` reports.

    ``running`` says whether the socket accepts a connection. When it does,
    ``health`` is the service's answer to ``HEALTH`` (one that is stopping
    says so: :attr:`Health.stopping`), or None with ``error`` saying why none
    came; ``socket_exists`` is given when none came.
    """

    running: bool
    client_version: str
    health: Health | None = None
    error: str | None = None
    socket_exists: bool | None = None


# -- the service ----------------------------------------------------------
def get_lifecycle() -> _lifecycle.ServiceLifecycle:
    """The service's lifecycle in the runtime folder (``XDG_RUNTIME_DIR``,
    else ``~/.cache/forgedl``)."""
    return _lifecycle.ServiceLifecycle()


def is_running(lifecycle: _lifecycle.ServiceLifecycle | None = None) -> bool:
    """Whether the service's socket accepts a connection."""
    if lifecycle is None:
        lifecycle = get_lifecycle()
    return lifecycle.is_service_running()


def ensure_service(
    lifecycle: _lifecycle.ServiceLifecycle | None = None, *, settle: float = 0.0
) -> bool:
    """Start the service unless it is running.

    Returns True when this call started it, then waits ``settle`` seconds.

    :raises ServiceStartFailed: when it could not be started.
    """
    if lifecycle is None:
        lifecycle = get_lifecycle()
    if lifecycle.is_service_running():
        return False
    started, error = lifecycle.start_detached_service()
    if not started:
        raise ServiceStartFailed(str(error))
    if settle > 0:
        time.sleep(settle)
    return True


def start_service(
    timeout: float = START_TIMEOUT,
    lifecycle: _lifecycle.ServiceLifecycle | None = None,
    *,
    log_level: str | None = None,
) -> bool:
    """Start the service, waiting up to ``timeout`` seconds for its socket.

    ``log_level`` is the service's log level (:data:`forgedl.logs.LOG_LEVELS`);
    None leaves its default. Returns False when it was already running.

    :raises ValueError: when ``timeout`` is not a number of seconds more than
        0: a start given 0 fails before the service can answer, one given inf
        could wait for ever.
    :raises ServiceStartFailed: when it could not be started.
    """
    if not (math.isfinite(timeout) and timeout > 0):
        raise ValueError(
            f"timeout must be a number of seconds, more than 0, not {timeout}"
        )
    if lifecycle is None:
        lifecycle = get_lifecycle()
    if lifecycle.is_service_running():
        return False
    started, error = lifecycle.start_detached_service(
        socket_timeout=timeout, log_level=log_level
    )
    if not started:
        raise ServiceStartFailed(str(error))
    return True


def stop_service(
    timeout: float = SHUTDOWN_TIMEOUT,
    lifecycle: _lifecycle.ServiceLifecycle | None = None,
    *,
    grace: float = STOP_GRACE,
) -> bool:
    """Ask the service to shut down, then wait for it to go.

    ``timeout`` goes with the request: the service waits up to that many
    seconds for its running downloads to finish, then pauses the rest and
    exits. Once it has accepted, this waits up to ``timeout + grace`` seconds
    for it to go, so it never gives up while the service still waits or
    pauses the rest. The service has gone once it has let its lock go
    (:meth:`ServiceLifecycle.is_service_alive`): a service that accepts
    nothing, stopped or busy, is still there. Returns False when it was not
    running.

    :raises ValueError: when ``timeout`` is not a number of seconds, 0 or more,
        which the service would refuse.
    :raises ShutdownFailed: when the service did not accept the shutdown.
    :raises StopTimeout: when it was still running at the end.
    """
    if not (math.isfinite(timeout) and timeout >= 0):
        raise ValueError(
            f"timeout must be a number of seconds, 0 or more, not {timeout}"
        )
    if lifecycle is None:
        lifecycle = get_lifecycle()
    if not lifecycle.is_service_running():
        return False
    if not lifecycle.send_shutdown(timeout=timeout):
        raise ShutdownFailed("Failed to send shutdown request.")
    start = time.monotonic()
    while time.monotonic() - start < timeout + grace:
        if not lifecycle.is_service_alive():
            return True
        time.sleep(_STOP_POLL)
    raise StopTimeout("Service did not stop within timeout.")


def client_version() -> str:
    """This forgedl's version, or ``unknown`` when it is not installed.

    It is read from the installed package's metadata, so ``pyproject.toml`` is
    its one source (``forgedl --version``, ``service status``).
    """
    from importlib.metadata import PackageNotFoundError, version

    try:
        return version("forgedl")
    except PackageNotFoundError:
        return "unknown"


def service_status(lifecycle: _lifecycle.ServiceLifecycle | None = None) -> ServiceStatus:
    """Whether the service runs and, when it does, its health."""
    version = client_version()
    if lifecycle is None:
        lifecycle = get_lifecycle()
    if not lifecycle.is_service_running():
        return ServiceStatus(running=False, client_version=version)
    health: Health | None = None
    error: str | None = None
    try:
        health = ServiceAPI().health()
    except RequestFailed as exc:
        error = str(exc)
    except UnexpectedReply:
        pass  # a reply, but no health in it
    socket_exists = None
    if health is None:
        socket_exists = lifecycle.socket_path.exists()
    return ServiceStatus(
        running=True,
        client_version=version,
        health=health,
        error=error,
        socket_exists=socket_exists,
    )


# -- requests -------------------------------------------------------------
def send_ipc_request(method: str, params: dict) -> Reply:
    """Send one request on a connection of its own (the CLI's transport).

    Returns ``(True, result, None)``, or ``(False, None, message)`` when no
    reply came: the service is not running, the connection failed, or the
    request timed out.
    """
    lifecycle = get_lifecycle()
    if not lifecycle.is_service_running():
        return False, None, NOT_RUNNING
    return lifecycle.send_ipc_request(method, params)


async def send_ipc_request_async(method: str, params: dict) -> Reply:
    """Send one request on a connection of its own, on the running loop.

    The async form of :func:`send_ipc_request`, and :class:`AsyncServiceAPI`'s
    transport when it is given none.
    """
    client = AsyncIPCClient(get_lifecycle().get_socket_path())
    if not await client.connect():
        return False, None, NOT_RUNNING
    try:
        result, error = await client.send_request(method, params)
    finally:
        await client.disconnect()
    if error is not None:
        return False, None, error
    return True, result, None


# -- the requests, defined once -------------------------------------------
@dataclass(frozen=True)
class _Call:
    """One request: its method and parameters, and how its result is read.

    :class:`ServiceAPI` and :class:`AsyncServiceAPI` send the same calls, so
    the sync and the async form ask the same and read the answer alike.
    """

    method: str
    params: dict
    read: Callable[[dict | None], Any]


def _check(result: dict | None) -> None:
    """:raises ServiceRefused: when the reply holds the service's error."""
    if result and result.get("error"):
        raise ServiceRefused.from_error(result["error"])


def _site_params(params: dict, site: SiteRequest | None) -> dict:
    """``params`` with a browser's hand-over (#22), when there is one."""
    if site:
        params["site"] = site.to_params()
    return params


def absolute_path(path: Path | str) -> Path:
    """The absolute path ``path`` names from the folder this runs in.

    A leading ``~`` or ``~user`` names a home folder, as it would in a shell,
    so it is expanded first rather than read as a folder named ``~``.
    ``os.path.expanduser`` leaves a ``~name`` that names no user as written,
    as the shell does, where ``Path.expanduser`` raises. ``absolute`` keeps
    any ``..``, so the path names what opening it from here would.

    :raises FolderGone: when ``path`` is relative and the folder this runs in
        was deleted (``os.getcwd`` fails).
    """
    try:
        return Path(os.path.expanduser(path)).absolute()
    except FileNotFoundError as exc:
        raise FolderGone(FOLDER_GONE) from exc


def _add(url: str, output_path: Path | None, site: SiteRequest | None = None) -> _Call:
    params: dict = {"url": url}
    if output_path is not None:
        # The service runs in a folder of its own, so a relative path would
        # be read against that one: it goes as the sender's absolute path.
        output_path = absolute_path(output_path)
        params["output_path"] = str(output_path)
    _site_params(params, site)

    def read(result: dict | None) -> Added:
        if not result:
            raise UnexpectedReply("Unknown error")
        if "download_id" not in result:
            raise ServiceRefused.from_error(result.get("error", {}))
        saved_to = result.get("output_path")
        return Added(
            result["download_id"],
            url,
            Path(saved_to) if saved_to else output_path,
            result.get("note"),
        )

    return _Call(ADD_DOWNLOAD, params, read)


def _records(method: str, params: dict, failure: str) -> _Call:
    def read(result: dict | None) -> list[DownloadInfo]:
        if not result or "downloads" not in result:
            raise UnexpectedReply(failure)
        return [DownloadInfo.from_dict(item) for item in result["downloads"]]

    return _Call(method, params, read)


def _list() -> _Call:
    return _records(LIST_DOWNLOADS, {}, "Failed to retrieve download list")


def _history(statuses: Iterable[str]) -> _Call:
    return _records(
        GET_HISTORY, {"statuses": list(statuses)}, "Failed to retrieve download history"
    )


def _info(download_id: int) -> _Call:
    def read(result: dict | None) -> DownloadInfo:
        if not result or "download" not in result:
            raise DownloadNotFound(f"Download ID {download_id} not found.")
        return DownloadInfo.from_dict(result["download"])

    return _Call(GET_DOWNLOAD, {"download_id": download_id}, read)


def _delete(download_ids: Sequence[int]) -> _Call:
    def read(result: dict | None) -> int:
        _check(result)
        return result.get("deleted", 0) if result else 0

    return _Call(DELETE_HISTORY, {"download_ids": list(download_ids)}, read)


def _change(method: str, download_id: int, site: SiteRequest | None = None) -> _Call:
    def read(result: dict | None) -> Changed:
        _check(result)
        return Changed(download_id, result.get("status") if result else None)

    return _Call(method, _site_params({"download_id": download_id}, site), read)


def _verify(download_id: int, expected_sha256: str | None) -> _Call:
    params: dict = {"download_id": download_id}
    if expected_sha256:
        params["expected_sha256"] = expected_sha256

    def read(result: dict | None) -> Verification:
        _check(result)
        return Verification.from_reply(download_id, result)

    return _Call(VERIFY_DOWNLOAD, params, read)


def _bulk(method: str) -> _Call:
    def read(result: dict | None) -> BulkResult:
        _check(result)
        return BulkResult.from_reply(result)

    return _Call(method, {}, read)


def _health() -> _Call:
    def read(result: dict | None) -> Health:
        if not result:
            raise UnexpectedReply("The service sent no health")
        return Health.from_dict(result)

    return _Call(HEALTH, {}, read)


class ServiceAPI:
    """The service's requests, each with typed parameters and result.

    :param send: How a request reaches the service (:data:`Send`). None sends
        each on a connection of its own (:func:`send_ipc_request`), as the CLI
        does.
    """

    def __init__(self, send: Send | None = None) -> None:
        self._send = send

    def _request(self, method: str, params: dict) -> dict | None:
        """Send a request and return its result.

        :raises RequestFailed: when no reply came.
        """
        send = self._send if self._send is not None else send_ipc_request
        ok, result, error = send(method, params)
        if not ok:
            raise RequestFailed(error)
        return result

    def _call(self, call: _Call) -> Any:
        return call.read(self._request(call.method, call.params))

    # -- downloads --------------------------------------------------------
    def add(
        self,
        url: str,
        output_path: Path | None = None,
        site: SiteRequest | None = None,
    ) -> Added:
        """Add a download of ``url``; the service starts it at once.

        A leading ``~/`` or ``~user/`` in ``output_path`` names that home
        folder (any other ``~name`` is kept as written, as the shell keeps
        it), and a relative path is resolved against the folder this runs in,
        not the service's: the request names the absolute path. An ``output_path``
        that is an existing folder saves the file in it, under the URL's file
        name: the CLI and the app send this folder without ``-o``. With no
        ``output_path`` the request names none and the service saves under the
        URL's file name in its own folder. ``site`` is what a browser hands
        over with it (its cookies, referer and user agent), which the service
        sends with the download's requests and keeps in memory only.

        No two pending, downloading or paused downloads save to one file: a
        file named that another holds is refused, and a URL's file name
        another holds gets a free numbered name, which the result's ``note``
        gives.

        :raises FolderGone: when ``output_path`` is relative and the folder
            this runs in was deleted; nothing is sent.
        :raises RequestFailed: when no reply came.
        :raises UnexpectedReply: when the reply was empty.
        :raises ServiceRefused: when the service did not add it.
        """
        return self._call(_add(url, output_path, site))

    def list_downloads(self) -> list[DownloadInfo]:
        """Every download's record.

        :raises RequestFailed: when no reply came.
        :raises UnexpectedReply: when the reply held no list.
        """
        return self._call(_list())

    def history(self, statuses: Iterable[str]) -> list[DownloadInfo]:
        """The records of downloads in one of ``statuses``.

        :raises RequestFailed: when no reply came.
        :raises UnexpectedReply: when the reply held no list.
        """
        return self._call(_history(statuses))

    def info(self, download_id: int) -> DownloadInfo:
        """One download's record.

        :raises RequestFailed: when no reply came.
        :raises DownloadNotFound: when the reply held no record.
        """
        return self._call(_info(download_id))

    def flushable(self, delete_all: bool = False) -> list[DownloadInfo]:
        """The records a flush deletes: every one with ``delete_all``, else
        those in :data:`FLUSHABLE_STATUSES`.

        A list that could not be read is an error, never an empty list, so a
        flush does not report it as nothing to delete.

        :raises RequestFailed: when no reply came.
        :raises UnexpectedReply: when the reply held no list.
        """
        if delete_all:
            return self.list_downloads()
        return self.history(FLUSHABLE_STATUSES)

    def delete(self, download_ids: Sequence[int]) -> int:
        """Delete these download records (not their files); return how many went.

        A running or queued one is cancelled first, and the records go once
        its download has stopped; each record that goes takes its chunk files
        with it.

        :raises RequestFailed: when no reply came.
        :raises ServiceRefused: when the service deleted none: a download it
            cancelled did not stop in time.
        """
        return self._call(_delete(download_ids))

    # -- one download's state ---------------------------------------------
    def pause(self, download_id: int) -> Changed:
        """Pause a download.

        :raises RequestFailed: when no reply came.
        :raises ServiceRefused: when the service refused.
        """
        return self._call(_change(PAUSE_DOWNLOAD, download_id))

    def resume(self, download_id: int, site: SiteRequest | None = None) -> Changed:
        """Resume a paused download (see :meth:`pause` for the errors).

        ``site`` (as :meth:`add`) replaces what the download was handed over
        with; without it the service uses the one it still holds, if any.
        """
        return self._call(_change(RESUME_DOWNLOAD, download_id, site))

    def cancel(self, download_id: int) -> Changed:
        """Cancel a download (see :meth:`pause` for the errors)."""
        return self._call(_change(CANCEL_DOWNLOAD, download_id))

    def retry(self, download_id: int, site: SiteRequest | None = None) -> Changed:
        """Retry a failed or cancelled download (see :meth:`pause` for the
        errors; a destination file in the way is code 409; ``site``: as
        :meth:`resume`)."""
        return self._call(_change(RETRY_DOWNLOAD, download_id, site))

    def verify(
        self, download_id: int, expected_sha256: str | None = None
    ) -> Verification:
        """Verify a download's file: it exists, its size, its SHA-256.

        :raises RequestFailed: when no reply came.
        :raises ServiceRefused: when the service refused (404: no such
            download; 409: a destination file in the way).
        """
        return self._call(_verify(download_id, expected_sha256))

    # -- every eligible download (--all) ----------------------------------
    def pause_all(self) -> BulkResult:
        """Pause every active download (see :meth:`pause` for the errors)."""
        return self._call(_bulk(BULK_PAUSE_DOWNLOADS))

    def resume_all(self) -> BulkResult:
        """Resume every eligible paused download."""
        return self._call(_bulk(BULK_RESUME_DOWNLOADS))

    def retry_all(self) -> BulkResult:
        """Retry every failed or cancelled download."""
        return self._call(_bulk(BULK_RETRY_DOWNLOADS))

    def verify_all(self) -> BulkResult:
        """Verify every finished download's file, skipping one whose transfer
        failed or was cancelled with no file of its own."""
        return self._call(_bulk(BULK_VERIFY_DOWNLOADS))

    # -- the service ------------------------------------------------------
    def health(self) -> Health:
        """The service's health.

        :raises RequestFailed: when no reply came.
        :raises UnexpectedReply: when the reply was empty.
        """
        return self._call(_health())


class AsyncServiceAPI:
    """The service's requests on an asyncio loop: :class:`ServiceAPI`'s, each
    a coroutine with the same parameters, result and errors.

    :param send: How a request reaches the service (:data:`AsyncSend`). None
        sends each on a connection of its own (:func:`send_ipc_request_async`);
        the app passes its subscribed connection's
        :meth:`AsyncEventStream.send`.
    """

    def __init__(self, send: AsyncSend | None = None) -> None:
        self._send = send

    async def _request(self, method: str, params: dict) -> dict | None:
        """Send a request and return its result.

        :raises RequestFailed: when no reply came.
        """
        send = self._send if self._send is not None else send_ipc_request_async
        ok, result, error = await send(method, params)
        if not ok:
            raise RequestFailed(error)
        return result

    async def _call(self, call: _Call) -> Any:
        return call.read(await self._request(call.method, call.params))

    # -- downloads --------------------------------------------------------
    async def add(
        self,
        url: str,
        output_path: Path | None = None,
        site: SiteRequest | None = None,
    ) -> Added:
        """As :meth:`ServiceAPI.add`."""
        return await self._call(_add(url, output_path, site))

    async def list_downloads(self) -> list[DownloadInfo]:
        """As :meth:`ServiceAPI.list_downloads`."""
        return await self._call(_list())

    async def history(self, statuses: Iterable[str]) -> list[DownloadInfo]:
        """As :meth:`ServiceAPI.history`."""
        return await self._call(_history(statuses))

    async def info(self, download_id: int) -> DownloadInfo:
        """As :meth:`ServiceAPI.info`."""
        return await self._call(_info(download_id))

    async def flushable(self, delete_all: bool = False) -> list[DownloadInfo]:
        """As :meth:`ServiceAPI.flushable`."""
        if delete_all:
            return await self.list_downloads()
        return await self.history(FLUSHABLE_STATUSES)

    async def delete(self, download_ids: Sequence[int]) -> int:
        """As :meth:`ServiceAPI.delete`."""
        return await self._call(_delete(download_ids))

    # -- one download's state ---------------------------------------------
    async def pause(self, download_id: int) -> Changed:
        """As :meth:`ServiceAPI.pause`."""
        return await self._call(_change(PAUSE_DOWNLOAD, download_id))

    async def resume(
        self, download_id: int, site: SiteRequest | None = None
    ) -> Changed:
        """As :meth:`ServiceAPI.resume`."""
        return await self._call(_change(RESUME_DOWNLOAD, download_id, site))

    async def cancel(self, download_id: int) -> Changed:
        """As :meth:`ServiceAPI.cancel`."""
        return await self._call(_change(CANCEL_DOWNLOAD, download_id))

    async def retry(
        self, download_id: int, site: SiteRequest | None = None
    ) -> Changed:
        """As :meth:`ServiceAPI.retry`."""
        return await self._call(_change(RETRY_DOWNLOAD, download_id, site))

    async def verify(
        self, download_id: int, expected_sha256: str | None = None
    ) -> Verification:
        """As :meth:`ServiceAPI.verify`."""
        return await self._call(_verify(download_id, expected_sha256))

    # -- every eligible download (--all) ----------------------------------
    async def pause_all(self) -> BulkResult:
        """As :meth:`ServiceAPI.pause_all`."""
        return await self._call(_bulk(BULK_PAUSE_DOWNLOADS))

    async def resume_all(self) -> BulkResult:
        """As :meth:`ServiceAPI.resume_all`."""
        return await self._call(_bulk(BULK_RESUME_DOWNLOADS))

    async def retry_all(self) -> BulkResult:
        """As :meth:`ServiceAPI.retry_all`."""
        return await self._call(_bulk(BULK_RETRY_DOWNLOADS))

    async def verify_all(self) -> BulkResult:
        """As :meth:`ServiceAPI.verify_all`."""
        return await self._call(_bulk(BULK_VERIFY_DOWNLOADS))

    # -- the service ------------------------------------------------------
    async def health(self) -> Health:
        """As :meth:`ServiceAPI.health`."""
        return await self._call(_health())


# -- the event stream -----------------------------------------------------
class EventStream:
    """A connection to the service, subscribed to its event stream.

    After :meth:`subscribe` the service sends a snapshot of every download,
    then each change, numbered (:mod:`forgedl.service.events`);
    :meth:`read_event` returns them in order. Subscribing again asks for a
    fresh snapshot, as after a gap in the numbers. Requests go on the same
    connection through :meth:`send`, a transport for :class:`ServiceAPI`.

    :param client: The connection: an :class:`~forgedl.service.client.IPCClient`
        (:meth:`at` makes one), or a stand-in with its methods.
    """

    def __init__(self, client) -> None:
        self._client = client

    @classmethod
    def at(cls, socket_path: Path) -> EventStream:
        """A stream on the service's socket at ``socket_path``, not yet connected."""
        return cls(IPCClient(socket_path))

    @classmethod
    def open(
        cls,
        socket_path: Path,
        *,
        connect_timeout: float = 5.0,
        timeout: float = DEFAULT_TIMEOUT,
    ) -> EventStream:
        """Connect to the service at ``socket_path`` and subscribe.

        :raises ServiceNotRunning: when nothing listens there.
        :raises RequestFailed: when the service did not subscribe it.
        """
        stream = cls.at(socket_path)
        if not stream.connect(timeout=connect_timeout):
            raise ServiceNotRunning(NOT_RUNNING)
        try:
            stream.subscribe(timeout=timeout)
        except ServiceError:
            stream.disconnect()
            raise
        return stream

    def connect(self, timeout: float = 5.0) -> bool:
        """Connect; False when nothing listens on the socket."""
        return self._client.connect(timeout=timeout)

    def subscribe(self, timeout: float = DEFAULT_TIMEOUT) -> None:
        """Subscribe, or ask for a fresh snapshot when subscribed.

        :raises RequestFailed: when the service did not subscribe it.
        """
        error = self._client.subscribe(timeout=timeout)
        if error is not None:
            raise RequestFailed(error)

    def read_event(self, timeout: float = 1.0) -> dict | None:
        """The next event, or None when none comes within ``timeout`` seconds."""
        return self._client.read_event(timeout=timeout)

    def clear_events(self) -> None:
        """Drop the events waiting to be read (from a connection that went)."""
        self._client.clear_events()

    def is_connected(self) -> bool:
        """Whether the connection is up."""
        return self._client.is_connected()

    def disconnect(self) -> None:
        """Close the connection. Safe to call twice."""
        self._client.disconnect()

    def send(self, method: str, params: dict) -> Reply:
        """Send one request on this connection (a :data:`Send`)."""
        if not self._client.is_connected():
            return False, None, NOT_CONNECTED
        result, error = self._client.send_request(method, params)
        if error is not None:
            return False, None, error
        return True, result, None


class AsyncEventStream:
    """A connection subscribed to the service's event stream, on an asyncio loop.

    The async form of :class:`EventStream`: the same snapshot, then each
    change, in order (:meth:`read_event`), and requests on the same connection
    (:meth:`send`, a transport for :class:`AsyncServiceAPI`). It starts no
    thread: a reader task on the loop reads the socket.

    :param client: The connection: an
        :class:`~forgedl.service.async_client.AsyncIPCClient` (:meth:`at`
        makes one), or a stand-in with its methods.
    """

    def __init__(self, client) -> None:
        self._client = client

    @classmethod
    def at(cls, socket_path: Path) -> AsyncEventStream:
        """A stream on the service's socket at ``socket_path``, not yet connected."""
        return cls(AsyncIPCClient(socket_path))

    @classmethod
    async def open(
        cls,
        socket_path: Path,
        *,
        connect_timeout: float = 5.0,
        timeout: float = DEFAULT_TIMEOUT,
    ) -> AsyncEventStream:
        """Connect to the service at ``socket_path`` and subscribe.

        :raises ServiceNotRunning: when nothing listens there.
        :raises RequestFailed: when the service did not subscribe it.
        """
        stream = cls.at(socket_path)
        if not await stream.connect(timeout=connect_timeout):
            raise ServiceNotRunning(NOT_RUNNING)
        try:
            await stream.subscribe(timeout=timeout)
        except ServiceError:
            await stream.disconnect()
            raise
        return stream

    async def connect(self, timeout: float = 5.0) -> bool:
        """Connect; False when nothing listens on the socket."""
        return await self._client.connect(timeout=timeout)

    async def subscribe(self, timeout: float = DEFAULT_TIMEOUT) -> None:
        """Subscribe, or ask for a fresh snapshot when subscribed.

        :raises RequestFailed: when the service did not subscribe it.
        """
        error = await self._client.subscribe(timeout=timeout)
        if error is not None:
            raise RequestFailed(error)

    async def read_event(self, timeout: float | None = None) -> dict | None:
        """The next event.

        Waits up to ``timeout`` seconds (None: until one comes). Returns None
        when none came in time, and once the connection has gone and each
        event it brought has been read.
        """
        return await self._client.read_event(timeout=timeout)

    def is_connected(self) -> bool:
        """Whether the connection is up."""
        return self._client.is_connected()

    async def disconnect(self) -> None:
        """Close the connection. Safe to call twice."""
        await self._client.disconnect()

    async def send(self, method: str, params: dict) -> Reply:
        """Send one request on this connection (an :data:`AsyncSend`)."""
        if not self._client.is_connected():
            return False, None, NOT_CONNECTED
        result, error = await self._client.send_request(method, params)
        if error is not None:
            return False, None, error
        return True, result, None


__all__ = [
    "FLUSHABLE_STATUSES",
    "NOT_RUNNING",
    "Added",
    "AsyncEventStream",
    "AsyncServiceAPI",
    "BulkItem",
    "BulkResult",
    "BulkSummary",
    "Changed",
    "DownloadInfo",
    "DownloadNotFound",
    "EventStream",
    "FolderGone",
    "Health",
    "RequestFailed",
    "ServiceAPI",
    "ServiceError",
    "ServiceNotRunning",
    "ServiceRefused",
    "ServiceStartFailed",
    "ServiceStatus",
    "ShutdownFailed",
    "StopTimeout",
    "UnexpectedReply",
    "Verification",
    "absolute_path",
    "client_version",
    "ensure_service",
    "get_lifecycle",
    "is_running",
    "send_ipc_request",
    "send_ipc_request_async",
    "service_status",
    "start_service",
    "stop_service",
]
