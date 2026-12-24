"""The client API: every operation the CLI and the interactive app send to the service.

``forgedl`` has two front ends, the Typer CLI (:mod:`forgedl.cli`) and the
interactive app (:mod:`forgedl.interactive`). Both reach the background service
only through this module:

- :class:`ServiceAPI`: the requests (add, list, info, pause, resume, cancel,
  retry, verify, their ``--all`` forms, flush and health), each with typed
  parameters and a typed result. The CLI sends each request on a connection of
  its own (:func:`send_ipc_request`); the app sends them on its subscribed
  connection (:meth:`EventStream.send`).
- :class:`EventStream`: a connection subscribed to the service's event stream
  (:mod:`forgedl.service.events`): a snapshot of every download, then each
  change.
- The service itself: :func:`ensure_service`, :func:`start_service`,
  :func:`stop_service`, :func:`is_running` and :func:`service_status`.

An operation that does not succeed raises a :class:`ServiceError`; ``str()`` of
it is the message to show. What to print, and how, is the front end's: this
module imports no Rich, Typer or prompt_toolkit.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, fields
from pathlib import Path
from typing import Any

from .models import DownloadStatus
from .service import lifecycle as _lifecycle
from .service.client import IPCClient
from .service.ipc import DEFAULT_TIMEOUT
from .utils import filename_from_url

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
# How much longer than its shutdown timeout ``service stop`` waits for the
# service to go, and ``service restart`` before it starts a new one.
STOP_GRACE = 2.0
RESTART_STOP_GRACE = 3.0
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
    """A download the service took (``add``)."""

    download_id: int
    url: str
    output_path: Path | None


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
    ``in_progress`` the result comes later (``info``).
    """

    download_id: int
    in_progress: bool = False
    already_verified: bool = False
    verified: bool | None = None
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
    ``skipped``, ``failed``); a verify gives ``verified`` and the flags instead.
    """

    download_id: int | None
    status: str | None = None
    reason: str = "unknown"
    verified: bool = False
    sha256: str | None = None
    expected_sha256: str | None = None
    size: int | None = None
    missing_file: bool = False
    inaccessible: bool = False
    checksum_mismatch: bool = False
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
            size=data.get("size"),
            missing_file=bool(data.get("missing_file")),
            inaccessible=bool(data.get("inaccessible")),
            checksum_mismatch=bool(data.get("checksum_mismatch")),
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
    """The service's answer to ``HEALTH``."""

    running: bool = False
    pid: int | None = None
    lock_held: bool = False
    active_downloads: int = 0

    @classmethod
    def from_dict(cls, data: Mapping) -> Health:
        return cls(
            running=data.get("running", False),
            pid=data.get("pid"),
            lock_held=bool(data.get("lock_fd", False)),
            active_downloads=data.get("active_downloads", 0),
        )


@dataclass(frozen=True)
class ServiceStatus:
    """What ``service status`` reports.

    ``running`` says whether the socket accepts a connection. When it does,
    ``health`` is the service's answer to ``HEALTH``, or None with ``error``
    saying why none came; ``socket_exists`` is given when it is not healthy.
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
    timeout: float = 10.0, lifecycle: _lifecycle.ServiceLifecycle | None = None
) -> bool:
    """Start the service, waiting up to ``timeout`` seconds for its socket.

    Returns False when it was already running.

    :raises ServiceStartFailed: when it could not be started.
    """
    if lifecycle is None:
        lifecycle = get_lifecycle()
    if lifecycle.is_service_running():
        return False
    started, error = lifecycle.start_detached_service(socket_timeout=timeout)
    if not started:
        raise ServiceStartFailed(str(error))
    return True


def stop_service(
    timeout: float = 5.0,
    lifecycle: _lifecycle.ServiceLifecycle | None = None,
    *,
    grace: float = STOP_GRACE,
) -> bool:
    """Ask the service to shut down, then wait for it to go.

    The shutdown waits up to ``timeout`` seconds for the service's answer;
    the service then has ``timeout + grace`` seconds to go. Returns False when
    it was not running.

    :raises ShutdownFailed: when the service did not accept the shutdown.
    :raises StopTimeout: when it was still running at the end.
    """
    if lifecycle is None:
        lifecycle = get_lifecycle()
    if not lifecycle.is_service_running():
        return False
    if not lifecycle.send_shutdown(timeout=timeout):
        raise ShutdownFailed("Failed to send shutdown request.")
    start = time.monotonic()
    while time.monotonic() - start < timeout + grace:
        if not lifecycle.is_service_running():
            return True
        time.sleep(_STOP_POLL)
    raise StopTimeout("Service did not stop within timeout.")


def client_version() -> str:
    """This forgedl's version, or ``unknown``."""
    try:
        from importlib.metadata import version

        return version("forgedl")
    except Exception:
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
    if health is None or not health.running:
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


def default_output_path(url: str) -> Path:
    """Where a download of ``url`` saves when no path is given: the URL's
    file name in the current folder."""
    return Path(filename_from_url(url))


class ServiceAPI:
    """The service's requests, each with typed parameters and result.

    :param send: How a request reaches the service (:data:`Send`). None sends
        each on a connection of its own (:func:`send_ipc_request`); the app
        passes its subscribed connection's :meth:`EventStream.send`.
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

    @staticmethod
    def _check(result: dict | None) -> None:
        """:raises ServiceRefused: when the reply holds the service's error."""
        if result and result.get("error"):
            raise ServiceRefused.from_error(result["error"])

    # -- downloads --------------------------------------------------------
    def add(self, url: str, output_path: Path | None = None) -> Added:
        """Add a download of ``url``; the service starts it at once.

        With no ``output_path`` the request names none and the service picks
        (the CLI passes :func:`default_output_path`).

        :raises RequestFailed: when no reply came.
        :raises UnexpectedReply: when the reply was empty.
        :raises ServiceRefused: when the service did not add it.
        """
        params: dict = {"url": url}
        if output_path is not None:
            params["output_path"] = str(output_path)
        result = self._request(ADD_DOWNLOAD, params)
        if not result:
            raise UnexpectedReply("Unknown error")
        if "download_id" not in result:
            raise ServiceRefused.from_error(result.get("error", {}))
        return Added(result["download_id"], url, output_path)

    def list_downloads(self) -> list[DownloadInfo]:
        """Every download's record.

        :raises RequestFailed: when no reply came.
        :raises UnexpectedReply: when the reply held no list.
        """
        result = self._request(LIST_DOWNLOADS, {})
        if not result or "downloads" not in result:
            raise UnexpectedReply("Failed to retrieve download list")
        return [DownloadInfo.from_dict(item) for item in result["downloads"]]

    def history(self, statuses: Iterable[str]) -> list[DownloadInfo]:
        """The records of downloads in one of ``statuses``.

        :raises RequestFailed: when no reply came.
        :raises UnexpectedReply: when the reply held no list.
        """
        result = self._request(GET_HISTORY, {"statuses": list(statuses)})
        if not result or "downloads" not in result:
            raise UnexpectedReply("Failed to retrieve download history")
        return [DownloadInfo.from_dict(item) for item in result["downloads"]]

    def info(self, download_id: int) -> DownloadInfo:
        """One download's record.

        :raises RequestFailed: when no reply came.
        :raises DownloadNotFound: when the reply held no record.
        """
        result = self._request(GET_DOWNLOAD, {"download_id": download_id})
        if not result or "download" not in result:
            raise DownloadNotFound(f"Download ID {download_id} not found.")
        return DownloadInfo.from_dict(result["download"])

    def flushable(self, delete_all: bool = False) -> list[DownloadInfo]:
        """The records a flush deletes: every one with ``delete_all``, else
        those in :data:`FLUSHABLE_STATUSES`. None when the request fails."""
        try:
            if delete_all:
                return self.list_downloads()
            return self.history(FLUSHABLE_STATUSES)
        except ServiceError:
            return []

    def delete(self, download_ids: Sequence[int]) -> int:
        """Delete these download records (not their files); return how many went.

        :raises RequestFailed: when no reply came.
        """
        result = self._request(DELETE_HISTORY, {"download_ids": list(download_ids)})
        return result.get("deleted", 0) if result else 0

    # -- one download's state ---------------------------------------------
    def pause(self, download_id: int) -> Changed:
        """Pause a download.

        :raises RequestFailed: when no reply came.
        :raises ServiceRefused: when the service refused.
        """
        return self._change(PAUSE_DOWNLOAD, download_id)

    def resume(self, download_id: int) -> Changed:
        """Resume a paused download (see :meth:`pause` for the errors)."""
        return self._change(RESUME_DOWNLOAD, download_id)

    def cancel(self, download_id: int) -> Changed:
        """Cancel a download (see :meth:`pause` for the errors)."""
        return self._change(CANCEL_DOWNLOAD, download_id)

    def retry(self, download_id: int) -> Changed:
        """Retry a failed or cancelled download (see :meth:`pause` for the
        errors; a destination file in the way is code 409)."""
        return self._change(RETRY_DOWNLOAD, download_id)

    def _change(self, method: str, download_id: int) -> Changed:
        result = self._request(method, {"download_id": download_id})
        self._check(result)
        return Changed(download_id, result.get("status") if result else None)

    def verify(
        self, download_id: int, expected_sha256: str | None = None
    ) -> Verification:
        """Verify a download's file: it exists, its size, its SHA-256.

        :raises RequestFailed: when no reply came.
        :raises ServiceRefused: when the service refused (404: no such
            download; 409: a destination file in the way).
        """
        params: dict = {"download_id": download_id}
        if expected_sha256:
            params["expected_sha256"] = expected_sha256
        result = self._request(VERIFY_DOWNLOAD, params)
        self._check(result)
        return Verification.from_reply(download_id, result)

    # -- every eligible download (--all) ----------------------------------
    def pause_all(self) -> BulkResult:
        """Pause every active download (see :meth:`pause` for the errors)."""
        return self._bulk(BULK_PAUSE_DOWNLOADS)

    def resume_all(self) -> BulkResult:
        """Resume every eligible paused download."""
        return self._bulk(BULK_RESUME_DOWNLOADS)

    def retry_all(self) -> BulkResult:
        """Retry every failed or cancelled download."""
        return self._bulk(BULK_RETRY_DOWNLOADS)

    def verify_all(self) -> BulkResult:
        """Verify every download whose file exists."""
        return self._bulk(BULK_VERIFY_DOWNLOADS)

    def _bulk(self, method: str) -> BulkResult:
        result = self._request(method, {})
        self._check(result)
        return BulkResult.from_reply(result)

    # -- the service ------------------------------------------------------
    def health(self) -> Health:
        """The service's health.

        :raises RequestFailed: when no reply came.
        :raises UnexpectedReply: when the reply was empty.
        """
        result = self._request(HEALTH, {})
        if not result:
            raise UnexpectedReply("The service sent no health")
        return Health.from_dict(result)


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
        try:
            result, error = self._client.send_request(method, params)
        except Exception as exc:  # pragma: no cover - defensive
            return False, None, str(exc)
        if error is not None:
            return False, None, error
        return True, result, None


__all__ = [
    "FLUSHABLE_STATUSES",
    "NOT_RUNNING",
    "Added",
    "BulkItem",
    "BulkResult",
    "BulkSummary",
    "Changed",
    "DownloadInfo",
    "DownloadNotFound",
    "EventStream",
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
    "client_version",
    "default_output_path",
    "ensure_service",
    "get_lifecycle",
    "is_running",
    "send_ipc_request",
    "service_status",
    "start_service",
    "stop_service",
]
