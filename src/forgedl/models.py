"""Domain models and configuration for Forge-DL."""

import math
import time
from dataclasses import dataclass, field, fields
from enum import Enum
from pathlib import Path
from typing import NamedTuple


class DownloadStatus(str, Enum):
    """Lifecycle states for a download."""

    PENDING = "pending"
    DOWNLOADING = "downloading"
    COMPLETED = "completed"
    VERIFYING = "verifying"
    VERIFIED = "verified"
    PAUSED = "paused"
    CANCELLED = "cancelled"
    FAILED = "failed"


class DownloadCommand(str, Enum):
    """A command a user gives one download, as ``forgedl pause 2``.

    Which states each accepts is :data:`DOWNLOAD_COMMANDS`.
    """

    PAUSE = "pause"
    RESUME = "resume"
    CANCEL = "cancel"
    RETRY = "retry"


class ChunkStatus(str, Enum):
    """Lifecycle states for an individual download chunk."""

    PENDING = "pending"
    DOWNLOADING = "downloading"
    COMPLETED = "completed"
    VERIFYING = "verifying"
    VERIFIED = "verified"
    PAUSED = "paused"
    CANCELLED = "cancelled"
    FAILED = "failed"


@dataclass
class Chunk:
    """A byte range belonging to one download.

    The range follows Python's half-open convention: ``start_byte`` is
    inclusive and ``end_byte`` is exclusive.
    """

    download_id: int
    start_byte: int
    end_byte: int
    id: int = 0
    downloaded_bytes: int = 0
    status: ChunkStatus = ChunkStatus.PENDING
    retries: int = 0
    checksum: str | None = None
    error: str | None = None
    temp_path: Path | None = None
    etag: str | None = None
    last_modified: str | None = None

    def __post_init__(self) -> None:
        if self.start_byte < 0:
            raise ValueError("start_byte must be non-negative")

        # A zero-length range is permitted for an empty file.
        if self.end_byte < self.start_byte or (
            self.end_byte == self.start_byte
            and not (self.start_byte == 0 and self.end_byte == 0)
        ):
            raise ValueError("end_byte must be greater than start_byte")

        if self.downloaded_bytes < 0:
            raise ValueError("downloaded_bytes must be non-negative")

        if self.downloaded_bytes > self.chunk_size:
            raise ValueError("downloaded_bytes cannot exceed chunk size")

        if self.retries < 0:
            raise ValueError("retries must be non-negative")

        if not isinstance(self.status, ChunkStatus):
            self.status = ChunkStatus(self.status)

        if self.temp_path is not None:
            self.temp_path = Path(self.temp_path)

    @property
    def chunk_size(self) -> int:
        """Expected size of this chunk in bytes."""

        return self.end_byte - self.start_byte

    @property
    def size(self) -> int:
        """Alias for :attr:`chunk_size`."""

        return self.chunk_size

    @property
    def progress(self) -> float:
        """Return chunk progress as a percentage."""

        if self.chunk_size == 0:
            return 0.0

        return self.downloaded_bytes / self.chunk_size * 100.0

    @property
    def retry_count(self) -> int:
        """Compatibility alias for :attr:`retries`."""

        return self.retries

    @retry_count.setter
    def retry_count(self, value: int) -> None:
        if value < 0:
            raise ValueError("retry_count cannot be negative")
        self.retries = value

    def can_transition_to(self, new_status: ChunkStatus) -> bool:
        """Check whether a chunk status transition is valid."""

        if not isinstance(new_status, ChunkStatus):
            new_status = ChunkStatus(new_status)

        transitions = {
            ChunkStatus.PENDING: {
                ChunkStatus.DOWNLOADING,
                ChunkStatus.CANCELLED,
            },
            ChunkStatus.DOWNLOADING: {
                ChunkStatus.COMPLETED,
                ChunkStatus.PAUSED,
                ChunkStatus.CANCELLED,
                ChunkStatus.FAILED,
            },
            ChunkStatus.COMPLETED: {
                ChunkStatus.VERIFYING,
                ChunkStatus.FAILED,
            },
            ChunkStatus.VERIFYING: {
                ChunkStatus.VERIFIED,
                ChunkStatus.FAILED,
            },
            ChunkStatus.VERIFIED: set(),
            ChunkStatus.PAUSED: {
                ChunkStatus.PENDING,
                ChunkStatus.DOWNLOADING,
                ChunkStatus.CANCELLED,
                ChunkStatus.FAILED,
            },
            ChunkStatus.CANCELLED: set(),
            ChunkStatus.FAILED: {
                ChunkStatus.PENDING,
            },
        }

        return new_status in transitions[self.status]

    def transition(self, new_status: ChunkStatus) -> None:
        """Apply a valid chunk status transition."""

        if not isinstance(new_status, ChunkStatus):
            new_status = ChunkStatus(new_status)

        if not self.can_transition_to(new_status):
            raise ValueError(
                f"Invalid transition from {self.status.value} "
                f"to {new_status.value}"
            )

        self.status = new_status


@dataclass
class Download:
    """Represents one file being downloaded."""

    url: str
    output_path: Path
    id: int = 0
    status: DownloadStatus = DownloadStatus.PENDING
    total_bytes: int | None = None
    downloaded_bytes: int = 0
    etag: str | None = None
    last_modified: str | None = None
    error: str | None = None
    chunks: list[Chunk] = field(default_factory=list)
    created_at: int = field(default_factory=lambda: int(time.time()))
    updated_at: int = field(default_factory=lambda: int(time.time()))
    # Verification fields
    actual_size: int | None = None
    verified_size: int | None = None
    sha256: str | None = None
    expected_sha256: str | None = None
    verified_at: int | None = None
    verification_error: str | None = None

    def __post_init__(self) -> None:
        self.output_path = Path(self.output_path)

        if not isinstance(self.status, DownloadStatus):
            self.status = DownloadStatus(self.status)

        if self.total_bytes is not None and self.total_bytes < 0:
            raise ValueError("total_bytes cannot be negative")

        if self.downloaded_bytes < 0:
            raise ValueError("downloaded_bytes cannot be negative")

        if (
            self.total_bytes is not None
            and self.downloaded_bytes > self.total_bytes
        ):
            raise ValueError("downloaded_bytes cannot exceed total_bytes")

    @property
    def filename(self) -> str:
        """Return the destination filename."""

        return self.output_path.name

    @property
    def total_downloaded_bytes(self) -> int:
        """Return aggregate downloaded bytes."""

        if self.chunks:
            return sum(chunk.downloaded_bytes for chunk in self.chunks)

        return self.downloaded_bytes

    @property
    def progress(self) -> float:
        """Return download progress as a percentage."""

        if not self.total_bytes:
            return 0.0

        return min(
            100.0,
            self.total_downloaded_bytes / self.total_bytes * 100.0,
        )

    @property
    def remaining_bytes(self) -> int | None:
        """Return remaining bytes when total size is known."""

        if self.total_bytes is None:
            return None

        return max(0, self.total_bytes - self.total_downloaded_bytes)

    @property
    def completed_chunks(self) -> int:
        """Return the number of completed or verified chunks."""

        return sum(
            chunk.status in {
                ChunkStatus.COMPLETED,
                ChunkStatus.VERIFIED,
            }
            for chunk in self.chunks
        )

    @property
    def total_chunks(self) -> int:
        """Return the number of registered chunks."""

        return len(self.chunks)

    def add_chunk(self, chunk: Chunk) -> None:
        """Add a validated, non-overlapping chunk."""

        if chunk.download_id != self.id:
            raise ValueError(
                f"Chunk download_id {chunk.download_id} "
                f"does not match download id {self.id}"
            )

        if any(existing.id == chunk.id for existing in self.chunks):
            raise ValueError(f"Chunk with id {chunk.id} already exists")

        for existing in self.chunks:
            overlaps = (
                chunk.start_byte < existing.end_byte
                and existing.start_byte < chunk.end_byte
            )
            if overlaps:
                raise ValueError("Chunk ranges overlap with existing chunks")

        if self.total_bytes is not None and chunk.end_byte > self.total_bytes:
            raise ValueError(
                f"Chunk end_byte {chunk.end_byte} exceeds file size "
                f"{self.total_bytes}"
            )

        self.chunks.append(chunk)
        self.chunks.sort(key=lambda item: item.start_byte)

        # Keep the legacy aggregate field synchronized.
        self.downloaded_bytes = sum(
            item.downloaded_bytes for item in self.chunks
        )
        self.updated_at = int(time.time())

    def all_chunks_completed(self) -> bool:
        """Return whether every non-cancelled chunk is verified."""

        if not self.chunks:
            return False

        active_chunks = [
            chunk
            for chunk in self.chunks
            if chunk.status != ChunkStatus.CANCELLED
        ]
        return all(
            chunk.status == ChunkStatus.VERIFIED
            for chunk in active_chunks
        )

    def all_chunks_verified(self) -> bool:
        """Return whether every non-cancelled chunk is verified."""

        return self.all_chunks_completed()

    def can_transition_to(self, new_status: DownloadStatus) -> bool:
        """Check whether a download status transition is valid."""

        if not isinstance(new_status, DownloadStatus):
            new_status = DownloadStatus(new_status)

        transitions = {
            DownloadStatus.PENDING: {
                DownloadStatus.DOWNLOADING,
                DownloadStatus.PAUSED,
                DownloadStatus.CANCELLED,
                DownloadStatus.FAILED,
            },
            DownloadStatus.DOWNLOADING: {
                DownloadStatus.COMPLETED,
                DownloadStatus.PAUSED,
                DownloadStatus.CANCELLED,
                DownloadStatus.FAILED,
            },
            DownloadStatus.COMPLETED: {
                DownloadStatus.VERIFYING,
                DownloadStatus.FAILED,
            },
            DownloadStatus.VERIFYING: {
                DownloadStatus.VERIFIED,
                DownloadStatus.FAILED,
            },
            DownloadStatus.VERIFIED: set(),
            DownloadStatus.PAUSED: {
                DownloadStatus.DOWNLOADING,
                DownloadStatus.CANCELLED,
                DownloadStatus.FAILED,
            },
            DownloadStatus.CANCELLED: set(),
            DownloadStatus.FAILED: set(),
        }

        return new_status in transitions[self.status]

    def transition(self, new_status: DownloadStatus) -> None:
        """Apply a valid download status transition."""

        if not isinstance(new_status, DownloadStatus):
            new_status = DownloadStatus(new_status)

        if not self.can_transition_to(new_status):
            raise ValueError(
                f"Invalid transition from {self.status.value} "
                f"to {new_status.value}"
            )

        self.status = new_status
        self.updated_at = int(time.time())

    def allows(self, command: DownloadCommand) -> bool:
        """Whether ``command`` may act on this download in its state
        (:data:`DOWNLOAD_COMMANDS`)."""

        return self.status in DOWNLOAD_COMMANDS[DownloadCommand(command)].sources

    def refusal(self, command: DownloadCommand) -> str | None:
        """The message refusing ``command`` in this download's state, naming
        the state; None when :data:`DOWNLOAD_COMMANDS` allows it."""

        if self.allows(command):
            return None
        return (
            f"Cannot {DownloadCommand(command).value} download {self.id} "
            f"in {self.status.value} state"
        )


class CommandRule(NamedTuple):
    """The states a command accepts a download in, and the state it puts the
    download in."""

    sources: frozenset[DownloadStatus]
    target: DownloadStatus


# The state changes each command allows (#15). The service refuses a command
# given a download in any other state with an error naming that state, and
# leaves the download as it was: its state, its error and any running task.
# Download.can_transition_to, above, is the changes the downloader may make;
# this table is apart from it, since retry takes a failed or cancelled download
# back to pending, a change that one does not list.
DOWNLOAD_COMMANDS: dict[DownloadCommand, CommandRule] = {
    DownloadCommand.PAUSE: CommandRule(
        frozenset({DownloadStatus.PENDING, DownloadStatus.DOWNLOADING}),
        DownloadStatus.PAUSED,
    ),
    DownloadCommand.RESUME: CommandRule(
        frozenset({DownloadStatus.PAUSED}),
        DownloadStatus.DOWNLOADING,
    ),
    DownloadCommand.CANCEL: CommandRule(
        frozenset({
            DownloadStatus.PENDING,
            DownloadStatus.DOWNLOADING,
            DownloadStatus.PAUSED,
        }),
        DownloadStatus.CANCELLED,
    ),
    DownloadCommand.RETRY: CommandRule(
        frozenset({DownloadStatus.FAILED, DownloadStatus.CANCELLED}),
        DownloadStatus.PENDING,
    ),
}


# The time between two progress updates of a download on the service's event
# stream, in milliseconds: 100 (10 a second) by default, 100 to 200 accepted.
PROGRESS_INTERVAL_MS_DEFAULT = 100
PROGRESS_INTERVAL_MS_MIN = 100
PROGRESS_INTERVAL_MS_MAX = 200


@dataclass(init=False)
class DownloadConfig:
    """Configuration controlling download behavior, and the service's
    progress interval (``progress_interval_ms``)."""

    chunk_size: int
    min_file_size: int
    min_chunk_size: int
    max_concurrent_files: int
    max_concurrent_chunks_per_file: int
    max_http_requests: int
    timeout: float
    retry_attempts: int
    retry_backoff_base: float
    retry_backoff_max: float
    max_redirects: int
    bandwidth_limit: int | None
    progress_interval_ms: int

    def __init__(
        self,
        chunk_size: int = 4 * 1024 * 1024,
        min_file_size: int = 1024 * 1024,
        min_chunk_size: int = 1024 * 1024,
        max_concurrent_files: int = 4,
        max_concurrent_chunks_per_file: int = 4,
        max_http_requests: int = 8,
        timeout: float = 30.0,
        retry_attempts: int = 3,
        retry_backoff_base: float = 1.5,
        retry_backoff_max: float = 30.0,
        max_redirects: int = 5,
        bandwidth_limit: int | None = None,
        max_concurrent: int | None = None,
        progress_interval_ms: int = PROGRESS_INTERVAL_MS_DEFAULT,
    ) -> None:
        if max_concurrent is not None:
            max_concurrent_files = max_concurrent

        self.progress_interval_ms = progress_interval_ms
        self.chunk_size = chunk_size
        self.min_file_size = min_file_size
        self.min_chunk_size = min_chunk_size
        self.max_concurrent_files = max_concurrent_files
        self.max_concurrent_chunks_per_file = max_concurrent_chunks_per_file
        self.max_http_requests = max_http_requests
        self.timeout = timeout
        self.retry_attempts = retry_attempts
        self.retry_backoff_base = retry_backoff_base
        self.retry_backoff_max = retry_backoff_max
        self.max_redirects = max_redirects
        self.bandwidth_limit = bandwidth_limit

        self.validate()

    @property
    def max_concurrent(self) -> int:
        """Backward-compatible alias for max_concurrent_files."""

        return self.max_concurrent_files

    @max_concurrent.setter
    def max_concurrent(self, value: int) -> None:
        self.max_concurrent_files = value
        self.validate()

    def validate(self) -> None:
        """Validate configuration values."""

        # TOML has nan and inf, and no comparison below refuses them (nan <= 0
        # is false): a timeout of nan ended the service at its first download.
        # The command line refuses them too (settings.py).
        for item in fields(self):
            value = getattr(self, item.name)
            if isinstance(value, float) and not math.isfinite(value):
                raise ValueError(
                    f"{item.name} must be a finite number, not {value!r}"
                )

        positive_values = {
            "chunk_size": self.chunk_size,
            "min_file_size": self.min_file_size,
            "min_chunk_size": self.min_chunk_size,
            "max_concurrent_files": self.max_concurrent_files,
            "max_concurrent_chunks_per_file": (
                self.max_concurrent_chunks_per_file
            ),
            "max_http_requests": self.max_http_requests,
            "timeout": self.timeout,
        }
        for name, value in positive_values.items():
            if value <= 0:
                raise ValueError(f"{name} must be positive")

        if self.max_redirects < 0:
            raise ValueError("max_redirects must be non-negative")

        if self.chunk_size < self.min_chunk_size:
            raise ValueError("chunk_size must be >= min_chunk_size")

        if self.min_file_size < self.min_chunk_size:
            raise ValueError("min_file_size must be >= min_chunk_size")

        if self.retry_attempts < 0:
            raise ValueError("retry_attempts must be non-negative")

        if self.retry_backoff_base <= 1:
            raise ValueError("retry_backoff_base must be greater than 1.0")

        if self.retry_backoff_max <= 0:
            raise ValueError("retry_backoff_max must be positive")

        if self.bandwidth_limit is not None and self.bandwidth_limit <= 0:
            raise ValueError("bandwidth_limit must be positive or None")

        interval = self.progress_interval_ms
        if (
            isinstance(interval, bool)
            or not isinstance(interval, int)
            or not PROGRESS_INTERVAL_MS_MIN <= interval <= PROGRESS_INTERVAL_MS_MAX
        ):
            raise ValueError(
                "progress_interval_ms must be a whole number of milliseconds "
                f"from {PROGRESS_INTERVAL_MS_MIN} to {PROGRESS_INTERVAL_MS_MAX} "
                f"(10 to 5 progress updates a second), not {interval!r}"
            )
