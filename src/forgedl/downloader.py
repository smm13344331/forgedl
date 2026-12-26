"""HTTP and HTTPS download manager for Forge-DL."""

import asyncio
import logging
import os
import re
import shutil
import time
from pathlib import Path

import aiohttp

from .database import DownloadDatabase
from .models import (
    Chunk,
    ChunkStatus,
    Download,
    DownloadConfig,
    DownloadStatus,
)
from .progress import ProgressCallbacks, ProgressTracker
from .site_request import SiteRequest
from .utils import get_data_dir

logger = logging.getLogger(__name__)


def http_session(
    timeout: aiohttp.ClientTimeout, site: SiteRequest | None = None
) -> aiohttp.ClientSession:
    """The HTTP session of one download.

    With ``site`` (a browser's hand-over, #22) every request sends its referer
    and user agent, and its cookies each to the domain and path they belong
    to. Call it on the download's event loop.
    """
    if not site:
        return aiohttp.ClientSession(timeout=timeout)
    return aiohttp.ClientSession(
        timeout=timeout, headers=site.headers(), cookie_jar=site.cookie_jar()
    )

# Every request of a download asks for the file's own bytes. A server that
# compresses its answers otherwise reports the compressed size and a weak ETag,
# and serves byte ranges of the compressed stream instead of the file.
IDENTITY_ENCODING = {"Accept-Encoding": "identity"}

# How a download's error starts when it failed before its first request, a file
# it may not write over being at its destination: one it did not write, as
# another download's or one put there by hand. Verify never takes that file as
# the download's own (#76).
DESTINATION_TAKEN = "File already exists and cannot be safely resumed"


def is_identity_response(response) -> bool:
    """Return whether a response's body is the file itself, not an encoding."""

    encoding = response.headers.get("Content-Encoding", "")
    return encoding.strip().lower() in ("", "identity")


def if_range_validator(
    etag: str | None,
    last_modified: str | None,
) -> str | None:
    """Return the validator to send in If-Range, or None for no If-Range.

    A weak ETag (``W/...``) never matches in If-Range, so the server would
    answer every range with the whole file; Last-Modified stands in for it.
    """

    if etag and not etag.startswith("W/"):
        return etag

    return last_modified or None


class DownloadError(Exception):
    """Raised when a download cannot be completed safely."""

    def __init__(
        self,
        message: str,
        retryable: bool = False,
    ) -> None:
        super().__init__(message)
        self.retryable = retryable


# The ways a download is expected to fail: the server's or the network's
# (DownloadError, aiohttp's errors, a timeout), the disk's (OSError) and a
# request it refuses (ValueError). Anything else is a bug.
EXPECTED_FAILURES = (
    DownloadError,
    aiohttp.ClientError,
    asyncio.TimeoutError,
    OSError,
    ValueError,
)


def no_retry_passes(exc: BaseException) -> bool:
    """Whether a failure is one no retry can get past: the server's certificate
    failing verification (self-signed, expired, another host's, signed by an
    unknown CA). The download then fails at once, not after its retries."""

    return isinstance(exc, aiohttp.ClientConnectorCertificateError)


def attempts_text(count: int) -> str:
    """How many attempts a failure took, in words: ``1 attempt``, ``4 attempts``.
    A failure no retry passes, or one with ``retry_attempts = 0``, took one."""

    return f"{count} attempt" if count == 1 else f"{count} attempts"


# The cause of a connection the server closed in the TLS handshake. asyncio
# raises it as a ConnectionResetError with no errno and no text, as from a
# server that speaks only plain HTTP and closes on a request it cannot read.
TLS_HANDSHAKE_CLOSED = (
    "Connection closed in the TLS handshake (is it an HTTPS server?)"
)


def describe_failure(exc: BaseException) -> str:
    """A failure's text for a person.

    aiohttp's text for a connection that cannot be made names its TLS setting
    (``Cannot connect to host 127.0.0.1:1 ssl:default [Connect call failed
    ('127.0.0.1', 1)]``), even for a plain http URL. Its host, port and cause
    are kept and the TLS setting left out; a TLS failure keeps aiohttp's text.
    A cause with no text is named, never left blank.
    """

    if isinstance(exc, aiohttp.ClientConnectorError) and not isinstance(
        exc, aiohttp.ClientSSLError
    ):
        error = exc.os_error
        errno = error.errno
        if isinstance(errno, int) and errno > 0:
            cause = os.strerror(errno)
        elif isinstance(error, ConnectionResetError) and not error.args:
            cause = TLS_HANDSHAKE_CLOSED
        else:
            cause = error.strerror or str(error) or type(error).__name__
        return f"Cannot connect to host {exc.host}:{exc.port}: {cause}"

    return str(exc)


def unexpected_failure(exc: BaseException) -> bool:
    """Whether a download's failure is a bug, not one of
    :data:`EXPECTED_FAILURES`: its log line then carries the traceback."""
    return not isinstance(exc, EXPECTED_FAILURES)


class DownloadManager:
    """Manage asynchronous HTTP and HTTPS downloads."""

    RETRYABLE_HTTP_STATUSES = (429, 500, 502, 503, 504)

    # HEAD statuses that say nothing of a GET: the size then comes from a
    # one-byte GET. Some servers refuse HEAD alone: an S3 presigned GET URL
    # answers it 403, since its signature names the method, and some servers
    # answer it 404. A file that is truly gone fails at that GET instead.
    HEAD_REFUSED_HTTP_STATUSES = (403, 404, 405, 501)

    def __init__(
        self,
        progress_callback: ProgressCallbacks | None = None,
        database: DownloadDatabase | None = None,
    ) -> None:
        self._http_semaphore: asyncio.Semaphore | None = None
        self._http_semaphore_limit: int | None = None
        self._progress_callback = progress_callback or ProgressCallbacks()
        self._progress_tracker = ProgressTracker(self._progress_callback)
        self._progress_tracker.start()
        self._database = database
        # Default is a serial single-file download. Callers that want per-chunk
        # parallelism must opt in via ``set_max_concurrent_chunks``.
        self._max_concurrent_chunks = 1

    def _ensure_http_semaphore(self, max_requests: int) -> None:
        """Lazily create and validate the HTTP semaphore."""
        if self._http_semaphore is None:
            self._http_semaphore = asyncio.Semaphore(max_requests)
            self._http_semaphore_limit = max_requests
        elif self._http_semaphore_limit != max_requests:
            raise ValueError(
                f"HTTP concurrency limit changed from "
                f"{self._http_semaphore_limit} to {max_requests}"
            )

    @staticmethod
    def _validate_config(config: DownloadConfig) -> None:
        """Validate download configuration."""

        if config.max_concurrent <= 0:
            raise ValueError("max_concurrent must be positive")

        if config.timeout <= 0:
            raise ValueError("timeout must be positive")

        if config.retry_attempts < 0:
            raise ValueError("retry_attempts cannot be negative")

        if config.retry_backoff_base <= 0:
            raise ValueError("retry_backoff_base must be positive")

        if config.retry_backoff_max < 0:
            raise ValueError("retry_backoff_max cannot be negative")

        if (
            config.bandwidth_limit is not None
            and config.bandwidth_limit <= 0
        ):
            raise ValueError("bandwidth_limit must be positive")

    @staticmethod
    def _check_destination(
        download: Download, output_path: Path, owns_partial_file: bool = False
    ) -> None:
        """Refuse a destination that is a folder, or a file with bytes that
        cannot be safely resumed and is not the download's own
        (``owns_partial_file``): neither is ever overwritten."""

        if output_path.is_dir():
            raise IsADirectoryError(
                f"Destination is a folder, not a file: {output_path}"
            )

        if output_path.exists() and output_path.stat().st_size > 0:
            if (
                not download.etag
                and not download.last_modified
                and not owns_partial_file
            ):
                raise FileExistsError(f"{DESTINATION_TAKEN}: {output_path}")

    @property
    def max_concurrent_chunks(self) -> int:
        """How many chunks a file may download in parallel (default 1)."""
        return self._max_concurrent_chunks

    def set_max_concurrent_chunks(self, max_chunks: int) -> None:
        """Configure how many chunks a file may download in parallel.

        Values ``<= 1`` force the serial single-file path; values ``> 1`` make
        :meth:`download` split the file into parallel chunks and produce
        per-chunk telemetry. The download manager defaults to ``1`` (serial),
        so callers that want chunked downloads must opt in explicitly.
        """
        try:
            max_chunks = int(max_chunks)
        except (TypeError, ValueError):
            raise ValueError(
                "max_chunks must be an integer, not "
                f"{type(max_chunks).__name__}"
            ) from None

        if max_chunks < 1:
            raise ValueError(
                f"max_concurrent_chunks must be >= 1, got {max_chunks}"
            )

        self._max_concurrent_chunks = max_chunks

    async def download(
        self,
        download: Download,
        config: DownloadConfig,
        site: SiteRequest | None = None,
        owns_partial_file: bool = False,
    ) -> None:
        """Download one file with retries and safe resume support.

        ``site`` is what a browser handed over with it (its cookies, referer
        and user agent), sent with each of its requests.

        ``owns_partial_file`` says the file at the destination is the
        download's own, as a retry or a resume finds it (#69): with no ETag or
        Last-Modified to resume it, it is downloaded again over that file
        once the server sends the file, never before, so a link that no
        longer serves (a 404) leaves the file as it was. Any other file with
        bytes that cannot be resumed is refused.
        """

        self._validate_config(config)
        self._ensure_http_semaphore(config.max_http_requests)

        if not download.url.startswith(("http://", "https://")):
            raise ValueError("Only HTTP and HTTPS URLs are supported")

        output_path = download.output_path.expanduser()
        download.output_path = output_path
        output_path.parent.mkdir(parents=True, exist_ok=True)

        # Never overwrite an existing file unless it can be safely resumed.
        self._check_destination(download, output_path, owns_partial_file)

        # Dispatch to the parallel-chunk path when configured. ``download_parallel``
        # plans chunks, transfers them concurrently, and emits per-chunk
        # telemetry. Without this the single-file path runs (no chunks are ever
        # planned), which is what broke live chunk telemetry. This keeps a single
        # public entrypoint for both the serial and parallel download strategies.
        if self._max_concurrent_chunks > 1:
            await self.download_parallel(download, config, site, owns_partial_file)
            return

        timeout = aiohttp.ClientTimeout(
            total=None,
            sock_connect=config.timeout,
            sock_read=config.timeout,
        )

        retry_count = 0
        backoff = min(1.0, config.retry_backoff_max)

        download.status = DownloadStatus.DOWNLOADING
        download.error = None

        # The record says downloading from the start, as a download in chunks
        # does (``download_parallel``): ``list`` and ``info`` read its status
        # there while the stream runs.
        if self._database:
            if self._database.get_download(download.id) is None:
                self._database.add_download(download)
            else:
                self._database.update_download(download)

        try:
            async with http_session(timeout, site) as session:
                while True:
                    try:
                        await self._download_with_session(
                            session,
                            download,
                            config,
                            owns_partial_file,
                        )

                        download.status = DownloadStatus.COMPLETED
                        download.error = None
                        self._progress_tracker.complete(download.id)
                        return

                    except asyncio.CancelledError:
                        download.status = DownloadStatus.PAUSED

                        if output_path.exists():
                            download.downloaded_bytes = (
                                output_path.stat().st_size
                            )

                        raise

                    except (
                        aiohttp.ClientError,
                        asyncio.TimeoutError,
                    ) as exc:
                        if output_path.exists():
                            owns_partial_file = True
                            download.downloaded_bytes = (
                                output_path.stat().st_size
                            )

                        if (
                            retry_count >= config.retry_attempts
                            or no_retry_passes(exc)
                        ):
                            raise DownloadError(
                                "Download failed after "
                                f"{attempts_text(retry_count + 1)}: "
                                f"{describe_failure(exc)}"
                            ) from exc

                        retry_count += 1
                        await asyncio.sleep(backoff)

                        backoff = min(
                            backoff * config.retry_backoff_base,
                            config.retry_backoff_max,
                        )

                    except DownloadError as exc:
                        if output_path.exists():
                            owns_partial_file = True
                            download.downloaded_bytes = (
                                output_path.stat().st_size
                            )

                        if (
                            not exc.retryable
                            or retry_count >= config.retry_attempts
                        ):
                            raise

                        retry_count += 1
                        await asyncio.sleep(backoff)

                        backoff = min(
                            backoff * config.retry_backoff_base,
                            config.retry_backoff_max,
                        )

        except asyncio.CancelledError:
            raise

        except Exception as exc:
            # Any failure ends this download as failed, never its caller.
            logger.warning(
                "Download %s failed: %s",
                download.id,
                exc,
                exc_info=unexpected_failure(exc),
            )
            download.status = DownloadStatus.FAILED
            download.error = str(exc)
            self._progress_tracker.error(download.id, str(exc))

    async def _download_with_session(
        self,
        session: aiohttp.ClientSession,
        download: Download,
        config: DownloadConfig,
        owns_partial_file: bool,
    ) -> None:
        """Perform one HTTP download attempt."""

        output_path = download.output_path
        resume_from = 0
        headers: dict[str, str] = dict(IDENTITY_ENCODING)

        if output_path.exists():
            existing_size = output_path.stat().st_size

            if existing_size > 0:
                can_resume = bool(
                    download.etag or download.last_modified
                )

                if can_resume:
                    resume_from = existing_size
                    headers["Range"] = f"bytes={resume_from}-"

                    validator = if_range_validator(
                        download.etag,
                        download.last_modified,
                    )

                    if validator:
                        headers["If-Range"] = validator

                elif not owns_partial_file:
                    raise FileExistsError(
                        f"Cannot safely resume existing file: "
                        f"{output_path}"
                    )

        async with self._http_semaphore, session.get(
            download.url,
            headers=headers,
        ) as response:

            if response.status in self.RETRYABLE_HTTP_STATUSES:
                raise DownloadError(
                    f"Temporary HTTP error: {response.status}",
                    retryable=True,
                )

            if response.status not in (200, 206):
                raise DownloadError(
                    f"Unexpected HTTP response: {response.status}"
                )

            if response.status == 206:
                if resume_from == 0:
                    raise DownloadError(
                        "Server returned partial content without a "
                        "resume request"
                    )

                content_range = response.headers.get(
                    "Content-Range",
                    "",
                )

                match = re.fullmatch(
                    r"bytes (\d+)-(\d+)/(\d+|\*)",
                    content_range.strip(),
                )

                if not match:
                    raise DownloadError(
                        "Invalid or missing Content-Range header"
                    )

                range_start = int(match.group(1))
                range_end = int(match.group(2))
                range_total = match.group(3)

                if range_start != resume_from:
                    raise DownloadError(
                        "Server returned an incorrect range start"
                    )

                if range_end < range_start:
                    raise DownloadError(
                        "Server returned an invalid byte range"
                    )

                if range_total != "*":
                    total = int(range_total)

                    if range_end >= total:
                        raise DownloadError(
                            "Server returned a range outside the file size"
                        )

                    if (
                        download.total_bytes is not None
                        and total != download.total_bytes
                    ):
                        raise DownloadError(
                            "Server returned incorrect total size"
                        )

                    download.total_bytes = total
                # When range_total == "*", preserve existing total_bytes

                expected_response_size = (
                    range_end - range_start + 1
                )

                if (
                    response.content_length is not None
                    and response.content_length
                    != expected_response_size
                ):
                    raise DownloadError(
                        "Content-Length does not match Content-Range"
                    )

                response_etag = response.headers.get("ETag")
                response_modified = response.headers.get(
                    "Last-Modified"
                )

                if (
                    download.etag
                    and response_etag
                    and download.etag != response_etag
                ):
                    raise DownloadError(
                        "ETag changed during download"
                    )

                if (
                    download.last_modified
                    and response_modified
                    and download.last_modified != response_modified
                ):
                    raise DownloadError(
                        "Last-Modified changed during download"
                    )

                file_mode = "ab"

            else:
                # HTTP 200: new download or server ignored Range.
                resume_from = 0
                file_mode = "wb"

                download.etag = None
                download.last_modified = None

                # A compressed answer's Content-Length is the size of the
                # compressed stream, not of the file it decompresses to, so
                # the size stays unknown.
                if is_identity_response(response):
                    download.total_bytes = response.content_length
                else:
                    download.total_bytes = None

            # A compressed answer's validators describe the compressed stream:
            # an interrupted stream then starts over instead of resuming.
            if is_identity_response(response):
                etag = response.headers.get("ETag")
                last_modified = response.headers.get("Last-Modified")

                if etag:
                    download.etag = etag

                if last_modified:
                    download.last_modified = last_modified

            download.downloaded_bytes = resume_from

            # The record holds the size and validators the answer gave from
            # the start, as a pause would write them: the stream writes its
            # bytes only when it stops, so after a crash list showed it with
            # no total, its bytes as if complete, and info 'Total: Unknown'
            # (#103).
            if self._database:
                self._database.update_download(download)

            with output_path.open(file_mode) as file:
                started_at = time.monotonic()
                bytes_this_attempt = 0

                async for chunk in response.content.iter_chunked(
                    64 * 1024
                ):
                    if not chunk:
                        continue

                    file.write(chunk)
                    bytes_this_attempt += len(chunk)

                    download.downloaded_bytes = (
                        resume_from + bytes_this_attempt
                    )

                    # Report progress
                    if self._progress_tracker:
                        self._progress_tracker.update_download(
                            download.id,
                            download.url,
                            download.output_path.name,
                            download.downloaded_bytes,
                            download.total_bytes,
                            download.status.value,
                        )

                    if config.bandwidth_limit is not None:
                        expected_elapsed = (
                            bytes_this_attempt / config.bandwidth_limit
                        )

                        actual_elapsed = (
                            time.monotonic() - started_at
                        )

                        delay = expected_elapsed - actual_elapsed

                        if delay > 0:
                            await asyncio.sleep(delay)

                file.flush()

            actual_size = output_path.stat().st_size

            if download.total_bytes is not None:
                if actual_size != download.total_bytes:
                    raise DownloadError(
                        f"Incomplete download: expected "
                        f"{download.total_bytes} bytes, "
                        f"received {actual_size}",
                        retryable=True,
                    )

            download.downloaded_bytes = actual_size

            # A stream that gave no size of the file (a compressed or a
            # chunked answer) has the size it arrived at.
            if download.total_bytes is None:
                download.total_bytes = actual_size

            # The record holds the bytes written, as the chunks' assembly
            # writes them: the service records the completion from it.
            if self._database:
                self._database.update_download(download)

    async def download_parallel(
        self,
        download: Download,
        config: DownloadConfig,
        site: SiteRequest | None = None,
        owns_partial_file: bool = False,
    ) -> None:
        """Download a file using parallel chunk downloads (``site`` and
        ``owns_partial_file``: as :meth:`download`; the chunks of a file the
        download owns replace it only once they are all assembled)."""

        self._validate_config(config)
        self._ensure_http_semaphore(config.max_http_requests)

        if not download.url.startswith(("http://", "https://")):
            raise ValueError("Only HTTP and HTTPS URLs are supported")

        output_path = download.output_path.expanduser()
        download.output_path = output_path
        output_path.parent.mkdir(parents=True, exist_ok=True)

        self._check_destination(download, output_path, owns_partial_file)

        timeout = aiohttp.ClientTimeout(
            total=None,
            sock_connect=config.timeout,
            sock_read=config.timeout,
        )

        retry_count = 0
        backoff = min(1.0, config.retry_backoff_max)
        # A file at the output path after a failed attempt is the one stream's
        # (chunks are assembled elsewhere and moved there whole): with no
        # validator to resume it, the next attempt starts it over.

        download.status = DownloadStatus.DOWNLOADING
        download.error = None

        try:
            async with http_session(timeout, site) as session:
                while True:
                    try:
                        await self._download_parallel_with_session(
                            session,
                            download,
                            config,
                            owns_partial_file,
                        )

                        download.status = DownloadStatus.COMPLETED
                        download.error = None
                        self._progress_tracker.complete(download.id)
                        return

                    except asyncio.CancelledError:
                        download.status = DownloadStatus.PAUSED
                        raise

                    except (
                        aiohttp.ClientError,
                        asyncio.TimeoutError,
                    ) as exc:
                        if output_path.exists():
                            owns_partial_file = True

                        if (
                            retry_count >= config.retry_attempts
                            or no_retry_passes(exc)
                        ):
                            raise DownloadError(
                                "Download failed after "
                                f"{attempts_text(retry_count + 1)}: "
                                f"{describe_failure(exc)}"
                            ) from exc

                        retry_count += 1
                        await asyncio.sleep(backoff)

                        backoff = min(
                            backoff * config.retry_backoff_base,
                            config.retry_backoff_max,
                        )

                    except DownloadError as exc:
                        if output_path.exists():
                            owns_partial_file = True

                        if (
                            not exc.retryable
                            or retry_count >= config.retry_attempts
                        ):
                            raise

                        retry_count += 1
                        await asyncio.sleep(backoff)

                        backoff = min(
                            backoff * config.retry_backoff_base,
                            config.retry_backoff_max,
                        )

        except asyncio.CancelledError:
            raise

        except Exception as exc:
            # Any failure ends this download as failed, never its caller.
            logger.warning(
                "Download %s failed: %s",
                download.id,
                exc,
                exc_info=unexpected_failure(exc),
            )
            download.status = DownloadStatus.FAILED
            download.error = str(exc)
            self._progress_tracker.error(download.id, str(exc))

    async def _download_parallel_with_session(
        self,
        session: aiohttp.ClientSession,
        download: Download,
        config: DownloadConfig,
        owns_partial_file: bool = False,
    ) -> None:
        """Perform a parallel chunk download.

        A server without byte ranges sends the file in one stream instead
        (:meth:`_download_with_session`, given ``owns_partial_file``).
        """

        # Ensure the parent download exists before persisting chunks.
        existing_chunks = []
        if self._database:
            existing_chunks = self._database.get_chunks(download.id)

            if self._database.get_download(download.id) is None:
                self._database.add_download(download)
            else:
                # Download already exists - persist the in-memory status change
                # (set to DOWNLOADING in download_parallel()) before async operations.
                # This ensures the database is in sync with reality for clients that
                # connect during the async HTTP operations that follow.
                self._database.update_download(download)

        if existing_chunks:
            # Chunk files a pause left in the home chunk folder join the
            # current one before they are checked.
            self._adopt_home_chunk_files(
                download, existing_chunks, self._get_chunk_temp_dir(download)
            )

            # Retrieve saved download metadata from database
            saved_download = None
            if self._database:
                saved_download = self._database.get_download(download.id)

            # Fetch CURRENT remote metadata to validate against saved state
            remote_metadata = await self._get_file_metadata(session, download.url)

            # Update active download with current remote metadata
            download.total_bytes = remote_metadata.get("total_bytes")
            download.etag = remote_metadata.get("etag")
            download.last_modified = remote_metadata.get("last_modified")

            # Conservative validator handling: require positive validation
            can_reuse = False
            if saved_download:
                # Require both sizes to be available and equal
                saved_total = saved_download.total_bytes
                remote_total = remote_metadata.get("total_bytes")

                if saved_total is not None and remote_total is not None and saved_total == remote_total:
                    # Check ETag match when both saved and remote have ETags
                    if saved_download.etag and remote_metadata.get("etag"):
                        if saved_download.etag == remote_metadata["etag"]:
                            can_reuse = True
                    # Otherwise check Last-Modified match when both have no ETag
                    elif not saved_download.etag and not remote_metadata.get("etag"):
                        if saved_download.last_modified and remote_metadata.get("last_modified"):
                            if saved_download.last_modified == remote_metadata["last_modified"]:
                                can_reuse = True

            if can_reuse:
                # Generate expected chunk plan from current remote size
                expected_chunks = self._plan_chunks(
                    download.id,
                    remote_metadata["total_bytes"],
                    config.chunk_size,
                    config.min_chunk_size,
                )

                # Verify chunk geometry matches
                if len(expected_chunks) != len(existing_chunks):
                    can_reuse = False
                else:
                    for expected, actual in zip(expected_chunks, existing_chunks, strict=False):
                        if (expected.id != actual.id or
                            expected.download_id != actual.download_id or
                            expected.start_byte != actual.start_byte or
                            expected.end_byte != actual.end_byte):
                            can_reuse = False
                            break

                if can_reuse:
                    # Validate each chunk independently
                    valid_chunks = []
                    chunks_needing_download = []
                    temp_dir = self._get_chunk_temp_dir(download)

                    for chunk in existing_chunks:
                        is_valid = False

                        # Check correct status (COMPLETED or VERIFIED)
                        if chunk.status in (ChunkStatus.COMPLETED, ChunkStatus.VERIFIED):
                            # Check existing regular file with proper validation
                            if chunk.temp_path is not None:
                                try:
                                    temp_path = Path(chunk.temp_path)
                                    if temp_path.is_file():
                                        # Check exact expected file size
                                        actual_size = temp_path.stat().st_size
                                        expected_size = chunk.chunk_size
                                        if actual_size == expected_size:
                                            # Check correct download ID and byte range
                                            if chunk.download_id == download.id:
                                                is_valid = True
                                except OSError:
                                    # File inaccessible, treat as invalid
                                    pass

                        if is_valid:
                            valid_chunks.append(chunk)
                        else:
                            # A completed chunk whose file is wrong starts
                            # over; an unfinished one (FAILED, PAUSED) keeps
                            # its bytes and resumes after them.
                            if (
                                chunk.status
                                in (ChunkStatus.COMPLETED, ChunkStatus.VERIFIED)
                                and chunk.temp_path is not None
                            ):
                                Path(chunk.temp_path).unlink(missing_ok=True)
                            chunk.status = ChunkStatus.PENDING
                            # It holds the bytes it keeps from now on, not
                            # only once it starts again: the resume's first
                            # report counts them all, so they never arrive as
                            # new bytes (a speed many times the real one), and
                            # a chunk that waits for a place is not left out.
                            chunk.downloaded_bytes = self._chunk_resume_offset(
                                download, chunk, temp_dir
                            )
                            chunk.retries = 0
                            chunk.error = None
                            chunks_needing_download.append(chunk)

                    if not chunks_needing_download:
                        # All chunks are valid, just assemble
                        # Assign complete ordered chunk list before assembly
                        download.chunks = valid_chunks
                        await self._assemble_chunks(download, download.chunks, temp_dir)
                        # Clean up chunk directory after successful assembly
                        self._cleanup_temp_dir(temp_dir)
                        return
                    # Keep the FULL ordered chunk list in download.chunks
                    download.chunks = existing_chunks

                    # Download only missing chunks.
                    # Ensure temp paths are set for chunks needing download
                    for chunk in chunks_needing_download:
                        if chunk.temp_path is None:
                            chunk.temp_path = Path(temp_dir) / f"chunk_{chunk.start_byte}_{chunk.end_byte}.tmp"

                    # Persist the full chunk plan
                    if self._database:
                        self._database.replace_chunks(download.id, download.chunks)

                    await self._download_chunks(
                        session,
                        download,
                        chunks_needing_download,
                        config,
                        temp_dir,
                    )

                    # Assemble using the FULL chunk list
                    await self._assemble_chunks(download, download.chunks, temp_dir)
                    # Clean up chunk directory after successful assembly
                    self._cleanup_temp_dir(temp_dir)
                    return

            # Unconditional invalidation after failed reuse
            # Cannot safely reuse - remote changed or no validator match
            # Invalidate old state
            if self._database:
                self._database.replace_chunks(download.id, [])
            download.chunks = []
            temp_dir = self._get_chunk_temp_dir(download)
            self._cleanup_temp_dir(temp_dir)
            range_supported = await self._detect_range_support(
                session,
                download.url,
            )
            if not range_supported:
                await self._download_with_session(
                    session,
                    download,
                    config,
                    owns_partial_file=owns_partial_file,
                )
                return
            temp_dir = self._get_chunk_temp_dir(download)
        else:
            # New download - persist status BEFORE async operations.
            # The download status was set to DOWNLOADING in download_parallel().
            # Without this, clients connecting during the async HTTP calls below
            # would see stale status=PENDING in the database.
            if self._database:
                download.chunks = []
                self._database.update_download(download)

            range_supported = await self._detect_range_support(
                session,
                download.url,
            )

            if not range_supported:
                await self._download_with_session(
                    session,
                    download,
                    config,
                    owns_partial_file=owns_partial_file,
                )
                return

            metadata = await self._get_file_metadata(
                session,
                download.url,
            )

            download.total_bytes = metadata["total_bytes"]
            download.etag = metadata["etag"]
            download.last_modified = metadata["last_modified"]

            chunks = self._plan_chunks(
                download.id,
                download.total_bytes,
                config.chunk_size,
                config.min_chunk_size,
            )

            # A new plan owns no bytes yet: files left from an earlier
            # download with the same id and path must not be resumed.
            self._cleanup_temp_dir(self._get_chunk_temp_dir(download))
            temp_dir = self._get_chunk_temp_dir(download)

            for chunk in chunks:
                chunk.temp_path = Path(temp_dir) / f"chunk_{chunk.start_byte}_{chunk.end_byte}.tmp"

            download.chunks = chunks

            # Persist the full chunk plan before starting transfers
            if self._database:
                self._database.replace_chunks(download.id, download.chunks)

        # Attach chunks to download and persist
        if not download.chunks:
            chunks = self._plan_chunks(
                download.id,
                download.total_bytes,
                config.chunk_size,
                config.min_chunk_size,
            )
            download.chunks = chunks
            for chunk in chunks:
                chunk.temp_path = Path(temp_dir) / f"chunk_{chunk.start_byte}_{chunk.end_byte}.tmp"

        if self._database:
            self._database.update_download(download)

        try:
            await self._download_chunks(
                session,
                download,
                download.chunks,
                config,
                temp_dir,
            )

            await self._assemble_chunks(
                download,
                download.chunks,
                temp_dir,
            )

            # Clean up chunk directory after successful assembly
            self._cleanup_temp_dir(temp_dir)

        except asyncio.CancelledError:
            # Preserve valid chunks on cancellation - do not clean up
            raise
        except Exception:
            # Preserve chunk files on failure - do not clean up
            # Incomplete chunks resume after their kept bytes on retry
            raise

    async def _detect_range_support(
        self,
        session: aiohttp.ClientSession,
        url: str,
    ) -> bool:
        """Detect byte-range support using a bounded one-byte probe.

        Return False when the answer cannot be used for chunks (a 200 to the
        range request, a 416 for a file with no first byte, a compressed
        answer, a body of the wrong length): the file then downloads in one
        stream from the start.
        """

        headers = {"Range": "bytes=0-0", **IDENTITY_ENCODING}

        async with self._http_semaphore, session.get(
            url,
            headers=headers,
        ) as response:

            # HTTP 200 means the server ignored Range.
            # This is unsupported Range, not a protocol error.
            if response.status == 200:
                return False

            # A 416 to the first byte says the file has none: it is empty
            # (RFC 9110 answers so for 0 bytes, with ``bytes */0``). It has
            # no chunks to plan, and one stream fetches it whole.
            if response.status == 416:
                return False

            # Other non-206 statuses are classified explicitly.
            if response.status != 206:
                retryable = (
                    response.status in self.RETRYABLE_HTTP_STATUSES
                )

                raise DownloadError(
                    f"Unexpected HTTP response: {response.status}",
                    retryable=retryable,
                )

            # A compressed 206 covers bytes of the compressed stream, not of
            # the file, even though identity was asked for (as a proxy may).
            if not is_identity_response(response):
                return False

            # From this point onward, the server claims to support
            # Range. Malformed 206 responses are protocol errors.
            def malformed(reason: str) -> DownloadError:
                return DownloadError(
                    "Malformed HTTP 206 probe response: "
                    f"{reason}",
                    retryable=False,
                )

            content_range = response.headers.get("Content-Range")

            if not content_range:
                raise malformed("missing Content-Range")

            match = re.fullmatch(
                r"bytes (\d+)-(\d+)/(\d+|\*)",
                content_range.strip(),
            )

            if not match:
                raise malformed("invalid Content-Range syntax")

            range_start = int(match.group(1))
            range_end = int(match.group(2))
            range_total = match.group(3)

            if range_start != 0:
                raise malformed("incorrect range start")

            if range_end != 0:
                raise malformed("incorrect range end")

            if range_total == "*":
                raise malformed("wildcard total size")

            try:
                total = int(range_total)
            except ValueError as exc:
                raise malformed("invalid total size") from exc

            if total <= 0:
                raise malformed("invalid total size")

            if range_end >= total:
                raise malformed("range exceeds total size")

            # Validate Content-Length before reading the body.
            content_length_header = response.headers.get(
                "Content-Length"
            )

            if content_length_header is not None:
                try:
                    content_length = int(content_length_header)
                except ValueError as exc:
                    raise malformed(
                        "invalid Content-Length"
                    ) from exc

                # A body of the wrong length cannot be trusted for chunks.
                if content_length != 1:
                    return False

            # Read at most TWO bytes.
            #
            # readexactly(2) allows us to distinguish:
            # - exactly one byte followed by EOF: valid probe
            # - two bytes: oversized probe
            # - zero bytes: empty probe
            #
            # It never consumes more than two bytes.
            try:
                body = await response.content.readexactly(2)

            except asyncio.IncompleteReadError as exc:
                body = exc.partial

            if len(body) != 1:
                return False

            return True

    async def _get_file_metadata(
        self,
        session: aiohttp.ClientSession,
        url: str,
    ) -> dict[str, int | str | None]:
        """Get metadata using HEAD, with a bounded GET fallback."""

        async with self._http_semaphore, session.head(
            url,
            headers=IDENTITY_ENCODING,
            allow_redirects=True,
        ) as response:
            if response.status == 200 and response.content_length is not None:
                return {
                    "total_bytes": response.content_length,
                    "etag": response.headers.get("ETag"),
                    "last_modified": response.headers.get("Last-Modified"),
                }

            if (
                response.status != 200
                and response.status not in self.HEAD_REFUSED_HTTP_STATUSES
            ):
                retryable = (
                    response.status in self.RETRYABLE_HTTP_STATUSES
                )
                raise DownloadError(
                    f"HEAD request failed: {response.status}",
                    retryable=retryable,
                )

        # HEAD is refused or lacks Content-Length.
        # Request only the first byte to discover the complete size.
        headers = {"Range": "bytes=0-0", **IDENTITY_ENCODING}

        async with self._http_semaphore, session.get(
            url,
            headers=headers,
            allow_redirects=True,
        ) as response:
            etag = response.headers.get("ETag")
            last_modified = response.headers.get("Last-Modified")

            if response.status == 200:
                total_bytes = response.content_length
                if total_bytes is None:
                    raise DownloadError(
                        "Content-Length is missing from GET metadata fallback"
                    )

                return {
                    "total_bytes": total_bytes,
                    "etag": etag,
                    "last_modified": last_modified,
                }

            if response.status != 206:
                retryable = (
                    response.status in self.RETRYABLE_HTTP_STATUSES
                )
                raise DownloadError(
                    f"GET metadata fallback failed: {response.status}",
                    retryable=retryable,
                )

            content_range = response.headers.get("Content-Range", "")
            match = re.fullmatch(
                r"bytes 0-0/(\d+)",
                content_range.strip(),
            )
            if not match:
                raise DownloadError(
                    "Malformed HTTP 206 metadata response: invalid Content-Range",
                    retryable=False,
                )

            total_bytes = int(match.group(1))
            if total_bytes <= 0:
                raise DownloadError(
                    "Malformed HTTP 206 metadata response: invalid total size",
                    retryable=False,
                )

            content_length = response.headers.get("Content-Length")
            if content_length is not None:
                try:
                    if int(content_length) != 1:
                        raise DownloadError(
                            "Malformed HTTP 206 metadata response: expected one byte",
                            retryable=False,
                        )
                except ValueError as exc:
                    raise DownloadError(
                        "Malformed HTTP 206 metadata response: invalid Content-Length",
                        retryable=False,
                    ) from exc

            try:
                body = await response.content.readexactly(2)
            except asyncio.IncompleteReadError as exc:
                body = exc.partial

            if len(body) != 1:
                raise DownloadError(
                    "Malformed HTTP 206 metadata response: expected exactly one byte",
                    retryable=False,
                )

            return {
                "total_bytes": total_bytes,
                "etag": etag,
                "last_modified": last_modified,
            }

    def _plan_chunks(
        self,
        download_id: int,
        total_bytes: int,
        chunk_size: int,
        min_chunk_size: int,
    ) -> list[Chunk]:
        """Plan chunks for parallel download."""

        if total_bytes <= 0:
            raise ValueError("total_bytes must be positive")

        chunks = []
        start_byte = 0

        while start_byte < total_bytes:
            end_byte = min(
                start_byte + chunk_size,
                total_bytes,
            )

            chunk_size_bytes = end_byte - start_byte

            if (
                chunk_size_bytes < min_chunk_size
                and start_byte + min_chunk_size < total_bytes
            ):
                end_byte = start_byte + min_chunk_size

            chunk = Chunk(
                download_id=download_id,
                start_byte=start_byte,
                end_byte=end_byte,
                id=len(chunks) + 1,
            )

            chunks.append(chunk)
            start_byte = end_byte

        return chunks

    def _cleanup_temp_dir(self, temp_dir: str) -> None:
        """Safely remove a temporary chunk directory.

        Handles already-absent directories and ensures cleanup errors
        do not mask the original transfer or assembly exception.
        """
        from pathlib import Path

        dir_path = Path(temp_dir)
        if dir_path.exists():
            try:
                shutil.rmtree(dir_path)
            except OSError:
                # Ignore cleanup errors - they should not mask the original exception
                pass

    async def _download_chunks(
        self,
        session: aiohttp.ClientSession,
        download: Download,
        chunks: list[Chunk],
        config: DownloadConfig,
        temp_dir: str,
    ) -> None:
        """Download chunks concurrently with proper concurrency limits."""

        per_file_semaphore = asyncio.Semaphore(
            config.max_concurrent_chunks_per_file
        )

        async def download_chunk(chunk: Chunk) -> None:
            async with per_file_semaphore:
                await self._download_single_chunk(
                    session,
                    download,
                    chunk,
                    config,
                    temp_dir,
                )

        tasks = [
            download_chunk(chunk)
            for chunk in chunks
        ]

        results = await asyncio.gather(
            *tasks,
            return_exceptions=True,
        )

        errors = [
            result
            for result in results
            if isinstance(result, BaseException)
        ]

        if not errors:
            return

        # Cancellation must propagate rather than being converted
        # into an ordinary download failure.
        cancellation = next(
            (
                error
                for error in errors
                if isinstance(error, asyncio.CancelledError)
            ),
            None,
        )

        if cancellation is not None:
            # Mark remaining chunks as PAUSED instead of CANCELLED
            for chunk in chunks:
                if chunk.status == ChunkStatus.DOWNLOADING:
                    chunk.status = ChunkStatus.PAUSED
                    if self._database:
                        self._database.update_chunk(chunk)
            raise cancellation

        # Prefer a permanent error if multiple chunks fail.
        # A permanent 404 must not be hidden by another chunk's
        # temporary 503 error.
        permanent_error = next(
            (
                error
                for error in errors
                if (
                    isinstance(error, DownloadError)
                    and not error.retryable
                )
            ),
            None,
        )

        if permanent_error is not None:
            raise permanent_error

        # Preserve the original retryability classification.
        # Do not convert every failed chunk into retryable=True.
        first_error = errors[0]
        raise first_error

    async def _download_single_chunk(
        self,
        session: aiohttp.ClientSession,
        download: Download,
        chunk: Chunk,
        config: DownloadConfig,
        temp_dir: str,
    ) -> None:
        """Download a single chunk with retries.

        Each attempt resumes after the bytes the chunk keeps on disk. An
        attempt that kept new bytes does not count against
        ``config.retry_attempts``: a link that drops every few hundred
        kilobytes still finishes, while one that makes no progress gives up.
        """

        chunk.status = ChunkStatus.DOWNLOADING
        chunk.error = None

        retries = 0  # every retry of this chunk, for its telemetry
        stalled = 0  # retries since the chunk last kept new bytes
        initial_backoff = min(1.0, config.retry_backoff_max)
        backoff = initial_backoff
        kept = self._chunk_resume_offset(download, chunk, temp_dir)
        chunk.downloaded_bytes = kept

        # Report chunk start, and the download's bytes with the ones it keeps
        if self._progress_tracker:
            self._progress_tracker.update_chunk(
                download.id,
                chunk.id,
                chunk.start_byte,
                chunk.end_byte,
                chunk.downloaded_bytes,
                chunk.status.value,
                chunk.retries,
                chunk.error,
            )
            self._report_chunked_download(download)

        while True:
            try:
                await self._download_chunk_attempt(
                    session,
                    download,
                    chunk,
                    config,
                    temp_dir,
                )

                chunk.status = ChunkStatus.COMPLETED

                # Persist chunk completion
                if self._database:
                    self._database.update_chunk(chunk)

                # Report chunk completion
                if self._progress_tracker:
                    self._progress_tracker.update_chunk(
                        download.id,
                        chunk.id,
                        chunk.start_byte,
                        chunk.end_byte,
                        chunk.downloaded_bytes,
                        chunk.status.value,
                        chunk.retries,
                        chunk.error,
                    )

                return

            except asyncio.CancelledError:
                chunk.status = ChunkStatus.PAUSED

                # Persist chunk pause state
                if self._database:
                    self._database.update_chunk(chunk)

                # Report chunk pause
                if self._progress_tracker:
                    self._progress_tracker.update_chunk(
                        download.id,
                        chunk.id,
                        chunk.start_byte,
                        chunk.end_byte,
                        chunk.downloaded_bytes,
                        chunk.status.value,
                        chunk.retries,
                        chunk.error,
                    )

                raise

            except (
                aiohttp.ClientError,
                asyncio.TimeoutError,
                DownloadError,
            ) as exc:
                chunk.error = describe_failure(exc)
                chunk.status = ChunkStatus.FAILED

                # Persist chunk failure
                if self._database:
                    self._database.update_chunk(chunk)

                # Report chunk failure
                if self._progress_tracker:
                    self._progress_tracker.update_chunk(
                        download.id,
                        chunk.id,
                        chunk.start_byte,
                        chunk.end_byte,
                        chunk.downloaded_bytes,
                        chunk.status.value,
                        chunk.retries,
                        chunk.error,
                    )

                if isinstance(exc, DownloadError) and not exc.retryable:
                    raise

                # The attempt kept new bytes: the link works, it only drops.
                now_kept = self._chunk_resume_offset(download, chunk, temp_dir)
                if now_kept > kept:
                    stalled = 0
                    backoff = initial_backoff
                kept = now_kept

                if stalled >= config.retry_attempts or no_retry_passes(exc):
                    if isinstance(exc, DownloadError):
                        raise

                    raise DownloadError(
                        "Chunk download failed after "
                        f"{attempts_text(retries + 1)}: {describe_failure(exc)}",
                        retryable=not no_retry_passes(exc),
                    ) from exc

                stalled += 1
                retries += 1

                await asyncio.sleep(backoff)

                backoff = min(
                    backoff * config.retry_backoff_base,
                    config.retry_backoff_max,
                )

                chunk.retries = retries
                chunk.status = ChunkStatus.DOWNLOADING

    @staticmethod
    def _chunk_resume_offset(
        download: Download,
        chunk: Chunk,
        temp_dir: str,
    ) -> int:
        """How many bytes of the chunk's file the next attempt keeps.

        The bytes are kept only when an If-Range validator guards the request
        for the rest (a changed file then answers 200, never a wrong range),
        and only when fewer than the chunk's size are on disk; otherwise the
        chunk starts over from its first byte.
        """

        if if_range_validator(download.etag, download.last_modified) is None:
            return 0

        temp_path = (
            Path(temp_dir) / f"chunk_{chunk.start_byte}_{chunk.end_byte}.tmp"
        )

        try:
            if not temp_path.is_file():
                return 0
            size = temp_path.stat().st_size
        except OSError:
            return 0

        return size if size < chunk.end_byte - chunk.start_byte else 0

    def _aggregate_downloaded_bytes(self, download: Download) -> int:
        """Return the total file bytes produced across all current chunks.

        Each chunk owns a disjoint byte range ``[start_byte, end_byte)`` of the
        file, and ``chunk.downloaded_bytes`` is the number of bytes that chunk
        holds within that range (the bytes it kept from earlier attempts and
        those of the current one, all in its own temp file). Because the
        ranges never overlap, the number of file bytes produced so far is
        exactly the sum of the per-chunk counts. This is the download-level
        aggregate reported to ``update_download``; it equals the sum of the
        per-chunk contributions and can never exceed ``download.total_bytes``:
        an attempt resumes after its chunk's kept bytes or starts the file
        over, so no byte is counted twice.
        """
        total = 0
        for chunk in download.chunks:
            total += chunk.downloaded_bytes
        return total

    def _report_chunked_download(self, download: Download) -> None:
        """Report a download in chunks as its chunks hold it now.

        Its bytes are :meth:`_aggregate_downloaded_bytes`, reported as each
        chunk starts (with the bytes it keeps) and after each block a chunk
        writes, so its bytes, percentage and speed move as data arrives, not
        only when a chunk ends. A chunk that pauses or fails reports only
        itself: the download's status is the service's to set then.
        """
        self._progress_tracker.update_download(
            download.id,
            download.url,
            download.output_path.name,
            self._aggregate_downloaded_bytes(download),
            download.total_bytes,
            download.status.value,
        )

    async def _download_chunk_attempt(
        self,
        session: aiohttp.ClientSession,
        download: Download,
        chunk: Chunk,
        config: DownloadConfig,
        temp_dir: str,
    ) -> None:
        """Attempt to download a single chunk, after the bytes it keeps."""

        temp_path = (
            Path(temp_dir)
            / f"chunk_{chunk.start_byte}_{chunk.end_byte}.tmp"
        )

        chunk.temp_path = temp_path

        resume_from = self._chunk_resume_offset(download, chunk, temp_dir)
        request_start = chunk.start_byte + resume_from

        range_header = (
            f"bytes={request_start}-{chunk.end_byte - 1}"
        )

        headers = {"Range": range_header, **IDENTITY_ENCODING}

        validator = if_range_validator(
            download.etag,
            download.last_modified,
        )

        if validator:
            headers["If-Range"] = validator

        async with self._http_semaphore, session.get(
            download.url,
            headers=headers,
        ) as response:

            if response.status != 206:
                if response.status in self.RETRYABLE_HTTP_STATUSES:
                    raise DownloadError(
                        f"Temporary HTTP error: {response.status}",
                        retryable=True,
                    )

                raise DownloadError(
                    f"Unexpected HTTP response: {response.status}"
                )

            content_range = response.headers.get("Content-Range")

            if not content_range:
                raise DownloadError(
                    "Missing Content-Range header"
                )

            match = re.fullmatch(
                r"bytes (\d+)-(\d+)/(\d+|\*)",
                content_range.strip(),
            )

            if not match:
                raise DownloadError(
                    "Invalid Content-Range header"
                )

            range_start = int(match.group(1))
            range_end = int(match.group(2))
            range_total = match.group(3)

            if range_start != request_start:
                raise DownloadError(
                    "Server returned incorrect range start"
                )

            if range_end != chunk.end_byte - 1:
                raise DownloadError(
                    "Server returned incorrect range end"
                )

            if range_start > range_end:
                raise DownloadError(
                    "Server returned an invalid byte range"
                )

            # Validate total size.
            #
            # A wildcard total is not acceptable when the expected
            # total size is already known.
            if range_total == "*":
                if download.total_bytes is not None:
                    raise DownloadError(
                        "Server returned incorrect total size"
                    )

            else:
                try:
                    total = int(range_total)
                except ValueError as exc:
                    raise DownloadError(
                        "Invalid total size in Content-Range"
                    ) from exc

                if total <= 0:
                    raise DownloadError(
                        "Invalid total size in Content-Range"
                    )

                if (
                    download.total_bytes is not None
                    and total != download.total_bytes
                ):
                    raise DownloadError(
                        "Server returned incorrect total size"
                    )

                if range_end >= total:
                    raise DownloadError(
                        "Server returned range outside file size"
                    )

            expected_size = (
                chunk.end_byte - chunk.start_byte
            )

            if (
                response.content_length is not None
                and response.content_length != expected_size - resume_from
            ):
                raise DownloadError(
                    "Content-Length does not match requested range"
                )

            response_etag = response.headers.get("ETag")
            response_modified = response.headers.get("Last-Modified")

            if (
                download.etag
                and response_etag
                and download.etag != response_etag
            ):
                raise DownloadError(
                    "ETag changed during download"
                )

            if (
                download.last_modified
                and response_modified
                and download.last_modified != response_modified
            ):
                raise DownloadError(
                    "Last-Modified changed during download"
                )

            # The chunk's file holds its first bytes_written bytes: the kept
            # ones, then this attempt's, appended.
            bytes_written = resume_from
            chunk.downloaded_bytes = bytes_written

            with temp_path.open("ab" if resume_from else "wb") as file:
                async for chunk_data in response.content.iter_chunked(
                    64 * 1024
                ):
                    if not chunk_data:
                        continue

                    file.write(chunk_data)
                    bytes_written += len(chunk_data)
                    chunk.downloaded_bytes = bytes_written

                    # Report incremental chunk progress, then the download's:
                    # the sum of the bytes every chunk holds in its own range.
                    # The ranges never overlap and a retried chunk resumes
                    # after its kept bytes (or starts its file over), so the
                    # sum counts no byte twice and can never exceed
                    # ``download.total_bytes``.
                    if self._progress_tracker:
                        self._progress_tracker.update_chunk(
                            download.id,
                            chunk.id,
                            chunk.start_byte,
                            chunk.end_byte,
                            chunk.downloaded_bytes,
                            chunk.status.value,
                            chunk.retries,
                            chunk.error,
                        )
                        self._report_chunked_download(download)

            if bytes_written != expected_size:
                # A short body is a dropped transfer: the next attempt
                # resumes after it. A long one is the server's error.
                raise DownloadError(
                    f"Chunk size mismatch: expected "
                    f"{expected_size}, got {bytes_written}",
                    retryable=bytes_written < expected_size,
                )

            chunk.downloaded_bytes = bytes_written

    async def _assemble_chunks(
        self,
        download: Download,
        chunks: list[Chunk],
        temp_dir: str,
    ) -> None:
        """Assemble chunks into the final file."""

        chunks.sort(key=lambda c: c.start_byte)

        staging_path = download.output_path.with_suffix(
            ".forgedl-staging"
        )

        try:
            with staging_path.open("wb") as staging_file:
                for chunk in chunks:
                    # Accept COMPLETED or VERIFIED chunks
                    if chunk.status not in (ChunkStatus.COMPLETED, ChunkStatus.VERIFIED):
                        raise DownloadError(
                            f"Chunk {chunk.id} not completed or verified"
                        )

                    if chunk.temp_path is None:
                        raise DownloadError(
                            f"Chunk {chunk.id} has no temp path"
                        )

                    with chunk.temp_path.open("rb") as chunk_file:
                        chunk_data = chunk_file.read()

                    staging_file.write(chunk_data)

                    expected_size = (
                        chunk.end_byte - chunk.start_byte
                    )

                    if len(chunk_data) != expected_size:
                        raise DownloadError(
                            f"Chunk {chunk.id} size mismatch: "
                            f"expected {expected_size}, "
                            f"got {len(chunk_data)}"
                        )

            actual_size = staging_path.stat().st_size

            if (
                download.total_bytes is not None
                and actual_size != download.total_bytes
            ):
                raise DownloadError(
                    f"Final file size mismatch: "
                    f"expected {download.total_bytes}, "
                    f"got {actual_size}"
                )

            staging_path.replace(download.output_path)

            download.downloaded_bytes = actual_size

            # Persist the byte total to the DB so the COMPLETE lifecycle event
            # (and any reconnection sync) reflects the real amount downloaded.
            # The per-chunk aggregate during transfer is never assigned back to
            # download.downloaded_bytes, so without this the store sees 0 bytes.
            if self._database:
                self._database.update_download(download)

        except Exception:
            if staging_path.exists():
                staging_path.unlink()

            raise

    @staticmethod
    def _chunk_dir_name(download: Download) -> str:
        """The name of a download's chunk folder: its ID and output path."""
        safe_name = "".join(c if c.isalnum() or c in "-_" else "_" for c in str(download.output_path))
        return f"download_{download.id}_{safe_name}"

    def _get_chunk_temp_dir(self, download: Download) -> str:
        """Get a stable temporary directory for chunk storage."""
        # Use a deterministic path based on download ID and output path, in
        # the data folder beside the database (it honours XDG_DATA_HOME)
        temp_dir = chunk_folder(download)
        temp_dir.mkdir(parents=True, exist_ok=True)

        return str(temp_dir)

    def _adopt_home_chunk_files(
        self,
        download: Download,
        chunks: list[Chunk],
        temp_dir: str,
    ) -> None:
        """Move a resumed download's chunk files out of its home chunk folder.

        Chunk files were kept in ``~/.local/share/forgedl/chunks`` whatever
        ``XDG_DATA_HOME`` said. A download paused then has its saved chunks
        naming files there, while its chunk folder is now under
        ``XDG_DATA_HOME``. Each file a chunk names in the old folder moves to
        the current one, and the chunk names it there, so the resume keeps
        every byte; the old folder is then removed, since the cleanup after
        assembly removes only the current one, and so are the home ``chunks``
        folder and the ``forgedl`` folder it is in, each only when it is left
        empty: another paused download's chunks, or a database, keep them. A
        move that fails leaves the rest of the files, and the old folder,
        where they are.
        """

        old_dir = (
            Path.home() / ".local" / "share" / "forgedl" / "chunks"
            / self._chunk_dir_name(download)
        )
        new_dir = Path(temp_dir)

        try:
            if not old_dir.is_dir() or old_dir.samefile(new_dir):
                return
        except OSError:
            return

        moved = False
        for chunk in chunks:
            if chunk.temp_path is None or chunk.temp_path.parent != old_dir:
                continue

            target = new_dir / chunk.temp_path.name
            try:
                shutil.move(chunk.temp_path, target)
            except FileNotFoundError:
                pass  # no bytes kept: the chunk is downloaded again
            except OSError as exc:
                logger.warning(
                    "Could not move chunk file %s to %s: %s",
                    chunk.temp_path,
                    target,
                    exc,
                )
                return

            chunk.temp_path = target
            if self._database:
                self._database.update_chunk(chunk)
            moved = True

        if moved:
            self._cleanup_temp_dir(str(old_dir))
            # rmdir removes a folder only when it is empty, and nothing above
            # ~/.local/share/forgedl is touched.
            for folder in (old_dir.parent, old_dir.parent.parent):
                try:
                    folder.rmdir()
                except OSError:
                    break

    async def download_many(
        self,
        downloads: list[Download],
        config: DownloadConfig,
    ) -> None:
        """Download multiple files with bounded concurrency."""

        self._validate_config(config)
        self._ensure_http_semaphore(config.max_http_requests)

        destinations = [
            item.output_path.expanduser().resolve()
            for item in downloads
        ]

        if len(destinations) != len(set(destinations)):
            raise ValueError(
                "Multiple downloads have the same destination path"
            )

        semaphore = asyncio.Semaphore(config.max_concurrent)

        async def run_one(item: Download) -> None:
            async with semaphore:
                try:
                    await self.download_parallel(item, config)

                except asyncio.CancelledError:
                    item.status = DownloadStatus.PAUSED
                    raise

                except Exception as exc:
                    # One download's failure does not stop the others.
                    logger.warning(
                        "Download %s failed: %s",
                        item.id,
                        exc,
                        exc_info=unexpected_failure(exc),
                    )
                    item.status = DownloadStatus.FAILED
                    item.error = str(exc)
                    self._progress_tracker.error(item.id, str(exc))

                finally:
                    item.updated_at = int(time.time())

        await asyncio.gather(
            *(run_one(item) for item in downloads)
        )


def chunk_folder(download: Download) -> Path:
    """Where a download keeps its chunk files: a folder named for its ID and
    output path, in ``chunks`` of the data folder (it honours XDG_DATA_HOME)."""
    return get_data_dir() / "chunks" / DownloadManager._chunk_dir_name(download)


def _bytes_in(path: Path) -> int:
    """How many bytes the file at ``path`` holds; 0 when there is no file."""
    try:
        return path.stat().st_size if path.is_file() else 0
    except OSError:
        return 0


def count_bytes_on_disk(download: Download) -> bool:
    """Give a download the bytes its files hold, as a pause records them, for
    one a crash left running (``kill -9``, a power cut); returns whether its
    record changed.

    A running download in chunks writes each chunk's bytes into its record
    only when the chunk stops (a pause, a failure, its end), and 0 when it is
    planned. So after a crash ``list`` and ``info`` showed 0 bytes, or what an
    earlier pause left, while its chunk files held more (#103). Each
    unfinished chunk now holds what its file holds, at most its size.

    A download in one stream writes its bytes only when it stops too, and a
    resume takes the partial file at its destination for its own only when
    its record holds that file's size: with no ranges and no ETag or
    Last-Modified, a resume after a crash refused it as another's file
    (:data:`DESTINATION_TAKEN`) (#103). It now holds its file's size. The file
    is its own: a download runs only once its destination is free, its own,
    or a file it can resume (:meth:`DownloadManager._check_destination`). A
    file bigger than the download's total is not what it wrote, and is left
    uncounted.
    """
    changed = False
    if not download.chunks:
        held = _bytes_in(download.output_path)
        if download.total_bytes is not None and held > download.total_bytes:
            return False
        if held != download.downloaded_bytes:
            download.downloaded_bytes = held
            changed = True
        return changed
    for chunk in download.chunks:
        if chunk.temp_path is None or chunk.status in (
            ChunkStatus.COMPLETED,
            ChunkStatus.VERIFIED,
        ):
            continue
        held = min(_bytes_in(Path(chunk.temp_path)), chunk.chunk_size)
        if held != chunk.downloaded_bytes:
            chunk.downloaded_bytes = held
            changed = True
    return changed


def remove_chunk_files(download: Download) -> None:
    """Remove a download's chunk files, for a record that is deleted (#50).

    Its chunk folder goes (:func:`chunk_folder`), and so does each file its
    chunks name elsewhere. The folder holding such a file goes too when it
    bears the download's chunk folder name: a download paused before chunk
    files followed ``XDG_DATA_HOME`` still names files in the home chunk
    folder. A folder of any other name is left. A cancelled, failed or paused
    download keeps its chunk files to resume from, and no command could remove
    them once its record had gone. A file or a folder that cannot be removed
    is logged and left.
    """
    name = DownloadManager._chunk_dir_name(download)
    folders = {chunk_folder(download)}
    for chunk in download.chunks:
        if chunk.temp_path is None:
            continue
        temp_path = Path(chunk.temp_path)
        try:
            temp_path.unlink(missing_ok=True)
        except OSError as exc:
            logger.warning(
                "Could not remove chunk file %s of download %s: %s",
                temp_path,
                download.id,
                exc,
            )
        if temp_path.parent.name == name:
            folders.add(temp_path.parent)
    for folder in folders:
        try:
            shutil.rmtree(folder)
        except FileNotFoundError:
            pass
        except OSError as exc:
            logger.warning(
                "Could not remove chunk folder %s of download %s: %s",
                folder,
                download.id,
                exc,
            )
