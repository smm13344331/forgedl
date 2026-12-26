"""The service's event stream: its typed events, defined once.

The service encodes these events (:mod:`forgedl.service.stream`) and its
clients decode them with the same classes: the interactive app
(:mod:`forgedl.interactive.producer`) and ``download --watch``
(:class:`forgedl.cli.WatchProgressHandler`).

A client subscribes with the ``SUBSCRIBE`` request on the IPC socket. The
service then sends, on that connection:

1. a ``snapshot`` of every download with its chunks, and whether a stop waits
   (``stopping``);
2. after it, one event per change: ``added``, ``paused``, ``resumed``,
   ``completed``, ``error``, ``cancelled``, ``verified`` and ``removed``;
   for a running download, ``progress``: at most one an interval (100 ms
   by default), with the download's numbers and the chunks that changed in it
   (:mod:`forgedl.service.coalescer`); and ``stopping`` when a stop begins:
   the service waits for its running downloads and starts no download.

Each is one IPC frame of type ``IPC_TYPE_EVENT`` whose JSON payload is::

    {"v": 1, "seq": 12, "type": "progress", "data": {...}}

- ``v`` is the stream's version, one integer, raised only by a breaking change.
- ``seq`` numbers the connection's events: the snapshot carries one, and every
  event after it carries the next. A number skipped means an event was lost
  (the service drops events for a client that does not keep up), so the client
  asks for a fresh snapshot by subscribing again.
- ``type`` is one of :class:`EventType`; ``data`` is that type's body.

:class:`EventDecoder` skips what it cannot read (an unknown type, another
version, a malformed body), never raising: it counts every skip and logs each
kind of it once, as a warning. :class:`StreamState` folds the decoded events
into the current downloads and checks the sequence: an event lost (a number
skipped, or a malformed event it could not apply) is counted and logged as a
warning, and the client asks for a fresh snapshot.
"""

from __future__ import annotations

import enum
import logging
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Any

logger = logging.getLogger(__name__)

# The stream's version: raised only by a breaking change to an event's shape.
STREAM_VERSION = 1

# The request that subscribes a connection, or asks a subscribed one for a
# fresh snapshot.
SUBSCRIBE = "SUBSCRIBE"


class EventType(str, enum.Enum):
    """The stream's event types."""

    SNAPSHOT = "snapshot"
    ADDED = "added"
    PROGRESS = "progress"
    PAUSED = "paused"
    RESUMED = "resumed"
    COMPLETED = "completed"
    ERROR = "error"
    CANCELLED = "cancelled"
    VERIFIED = "verified"
    REMOVED = "removed"
    STOPPING = "stopping"


# The events that carry a download's whole record after its status changed.
DOWNLOAD_EVENTS = frozenset(
    {
        EventType.ADDED,
        EventType.PAUSED,
        EventType.RESUMED,
        EventType.COMPLETED,
        EventType.ERROR,
        EventType.CANCELLED,
        EventType.VERIFIED,
    }
)


def _optional_int(value: Any) -> int | None:
    return None if value is None else int(value)


def _optional_str(value: Any) -> str | None:
    return None if value is None else str(value)


# ---------------------------------------------------------------------------
# What the events carry
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class ChunkState:
    """One chunk of a download."""

    id: int
    start_byte: int
    end_byte: int
    downloaded_bytes: int = 0
    status: str = "pending"
    retries: int = 0
    error: str | None = None

    @property
    def progress(self) -> float:
        """The chunk's progress as a percentage."""
        size = self.end_byte - self.start_byte
        if size <= 0:
            return 0.0
        return min(100.0, self.downloaded_bytes / size * 100.0)

    def to_wire(self) -> dict:
        return {
            "id": self.id,
            "start_byte": self.start_byte,
            "end_byte": self.end_byte,
            "downloaded_bytes": self.downloaded_bytes,
            "status": self.status,
            "retries": self.retries,
            "error": self.error,
        }

    @classmethod
    def from_wire(cls, data: dict) -> ChunkState:
        return cls(
            id=int(data["id"]),
            start_byte=int(data["start_byte"]),
            end_byte=int(data["end_byte"]),
            downloaded_bytes=int(data.get("downloaded_bytes", 0)),
            status=str(data.get("status", "pending")),
            retries=int(data.get("retries", 0)),
            error=_optional_str(data.get("error")),
        )


@dataclass(frozen=True)
class DownloadState:
    """One download as the stream shows it, with its chunks."""

    id: int
    url: str
    output_path: str
    status: str
    downloaded_bytes: int = 0
    total_bytes: int | None = None
    progress: float = 0.0
    speed_bytes_per_sec: float = 0.0
    error: str | None = None
    created_at: float = 0.0
    updated_at: float = 0.0
    chunks: tuple[ChunkState, ...] = ()

    def to_wire(self) -> dict:
        return {
            "id": self.id,
            "url": self.url,
            "output_path": self.output_path,
            "status": self.status,
            "downloaded_bytes": self.downloaded_bytes,
            "total_bytes": self.total_bytes,
            "progress": self.progress,
            "speed_bytes_per_sec": self.speed_bytes_per_sec,
            "error": self.error,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "chunks": [chunk.to_wire() for chunk in self.chunks],
        }

    @classmethod
    def from_wire(cls, data: dict) -> DownloadState:
        return cls(
            id=int(data["id"]),
            url=str(data.get("url", "")),
            output_path=str(data.get("output_path", "")),
            status=str(data["status"]),
            downloaded_bytes=int(data.get("downloaded_bytes", 0)),
            total_bytes=_optional_int(data.get("total_bytes")),
            progress=float(data.get("progress", 0.0)),
            speed_bytes_per_sec=float(data.get("speed_bytes_per_sec", 0.0)),
            error=_optional_str(data.get("error")),
            created_at=float(data.get("created_at", 0.0)),
            updated_at=float(data.get("updated_at", 0.0)),
            chunks=tuple(ChunkState.from_wire(c) for c in data.get("chunks") or ()),
        )


# ---------------------------------------------------------------------------
# The event bodies, one class per kind
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Snapshot:
    """``snapshot``: every download with its chunks, and ``stopping``: whether
    a stop waits (False from a service that does not say)."""

    downloads: tuple[DownloadState, ...] = ()
    stopping: bool = False

    def to_wire(self) -> dict:
        return {
            "downloads": [d.to_wire() for d in self.downloads],
            "stopping": self.stopping,
        }

    @classmethod
    def from_wire(cls, data: dict) -> Snapshot:
        return cls(
            tuple(DownloadState.from_wire(d) for d in data["downloads"]),
            stopping=bool(data.get("stopping", False)),
        )


@dataclass(frozen=True)
class DownloadChanged:
    """``added``, ``paused``, ``resumed``, ``completed``, ``error``,
    ``cancelled`` or ``verified``: the download's record after the change."""

    download: DownloadState

    def to_wire(self) -> dict:
        return {"download": self.download.to_wire()}

    @classmethod
    def from_wire(cls, data: dict) -> DownloadChanged:
        return cls(DownloadState.from_wire(data["download"]))


@dataclass(frozen=True)
class Progress:
    """``progress``: what changed in a running download in one interval.

    The download's bytes, percentage, speed and status as they are now; the
    chunks that changed since its last update (each whole: id, byte range,
    bytes done, status, retries, error); and ``sampled_at``, when the service
    took these numbers. ``sampled_at`` is in seconds on the service's
    monotonic clock: only the difference between two updates means anything,
    so a client derives a chunk's speed from two updates that carry it (the
    difference of its bytes over the difference of their times). The service
    computes no speed per chunk.
    """

    download_id: int
    downloaded_bytes: int
    total_bytes: int | None
    progress: float
    speed_bytes_per_sec: float
    status: str
    chunks: tuple[ChunkState, ...] = ()
    sampled_at: float = 0.0

    def to_wire(self) -> dict:
        return {
            "download_id": self.download_id,
            "downloaded_bytes": self.downloaded_bytes,
            "total_bytes": self.total_bytes,
            "progress": self.progress,
            "speed_bytes_per_sec": self.speed_bytes_per_sec,
            "status": self.status,
            "chunks": [chunk.to_wire() for chunk in self.chunks],
            "sampled_at": self.sampled_at,
        }

    @classmethod
    def from_wire(cls, data: dict) -> Progress:
        return cls(
            download_id=int(data["download_id"]),
            downloaded_bytes=int(data["downloaded_bytes"]),
            total_bytes=_optional_int(data.get("total_bytes")),
            progress=float(data["progress"]),
            speed_bytes_per_sec=float(data.get("speed_bytes_per_sec", 0.0)),
            status=str(data["status"]),
            chunks=tuple(ChunkState.from_wire(c) for c in data.get("chunks") or ()),
            sampled_at=float(data.get("sampled_at", 0.0)),
        )


@dataclass(frozen=True)
class Removed:
    """``removed``: downloads whose records were deleted."""

    download_ids: tuple[int, ...]

    def to_wire(self) -> dict:
        return {"download_ids": list(self.download_ids)}

    @classmethod
    def from_wire(cls, data: dict) -> Removed:
        return cls(tuple(int(i) for i in data["download_ids"]))


@dataclass(frozen=True)
class Stopping:
    """``stopping``: a stop began. The service waits for its running
    downloads, then pauses the rest and exits; it starts no download until
    then. The body is empty."""

    def to_wire(self) -> dict:
        return {}

    @classmethod
    def from_wire(cls, data: dict) -> Stopping:
        return cls()


EventBody = Snapshot | DownloadChanged | Progress | Removed | Stopping

# The body class of each event type: the encoder and the decoder both use it.
BODY_TYPES: dict[EventType, type] = {
    EventType.SNAPSHOT: Snapshot,
    EventType.PROGRESS: Progress,
    EventType.REMOVED: Removed,
    EventType.STOPPING: Stopping,
    **{event_type: DownloadChanged for event_type in DOWNLOAD_EVENTS},
}


@dataclass(frozen=True)
class StreamEvent:
    """One event of the stream."""

    type: EventType
    seq: int
    body: EventBody
    version: int = STREAM_VERSION

    def __post_init__(self) -> None:
        if not isinstance(self.body, BODY_TYPES[self.type]):
            raise TypeError(
                f"a {self.type.value} event carries a "
                f"{BODY_TYPES[self.type].__name__}, not {type(self.body).__name__}"
            )

    def to_wire(self) -> dict:
        return encode_event(self.type, self.body.to_wire(), self.seq, self.version)


def encode_event(
    event_type: EventType, data: dict, seq: int, version: int = STREAM_VERSION
) -> dict:
    """The payload of one event frame, from a body already in wire form."""
    return {"v": version, "seq": seq, "type": event_type.value, "data": data}


# ---------------------------------------------------------------------------
# Decoding
# ---------------------------------------------------------------------------
# The kinds of message EventDecoder skips.
SKIP_MALFORMED = "malformed"  # not an object, or a body it cannot read
SKIP_VERSION = "version"  # another version of the stream
SKIP_TYPE = "type"  # a type this client does not know


class EventDecoder:
    """Decodes the stream's messages into :class:`StreamEvent`.

    A message it cannot read is skipped, never raised: one of another version,
    one of a type it does not know, or one whose body is malformed. Every skip
    is counted in :attr:`skipped`, by kind; each kind of skip (a version, a
    type) is logged once per decoder.

    :param log: Called with the message of each first skip; logs a warning to
        this module's logger by default.
    """

    def __init__(self, log: Callable[[str], None] | None = None) -> None:
        self._log = log or logger.warning
        self._reported: set[tuple[str, str]] = set()
        # How many messages were skipped, by kind (SKIP_MALFORMED, ...).
        self.skipped: Counter[str] = Counter()
        # The kind of the last message's skip; None when it was decoded.
        self.last_skip: str | None = None

    def decode(self, message: dict) -> StreamEvent | None:
        """Return the event ``message`` carries, or ``None`` when skipped."""
        self.last_skip = None
        if not isinstance(message, dict):
            self._report(SKIP_MALFORMED, "not an object", "a stream message")
            return None
        version = message.get("v")
        if version != STREAM_VERSION:
            self._report(
                SKIP_VERSION,
                repr(version),
                f"events of stream version {version!r} "
                f"(this client reads version {STREAM_VERSION})",
            )
            return None
        name = message.get("type")
        try:
            event_type = EventType(name)
        except ValueError:
            self._report(SKIP_TYPE, repr(name), f"events of unknown type {name!r}")
            return None
        try:
            body = BODY_TYPES[event_type].from_wire(message.get("data") or {})
            return StreamEvent(event_type, int(message["seq"]), body, version)
        except (KeyError, TypeError, ValueError) as exc:
            self._report(
                SKIP_MALFORMED,
                event_type.value,
                f"malformed {event_type.value} events ({exc!r})",
            )
            return None

    def _report(self, kind: str, key: str, what: str) -> None:
        self.skipped[kind] += 1
        self.last_skip = kind
        if (kind, key) in self._reported:
            return
        self._reported.add((kind, key))
        self._log(f"Skipping {what}.")


def message_seq(message: dict) -> int | None:
    """The sequence number of a message of this stream version, if it has one.

    An event of this version that the decoder skips (a type this client does
    not know) still takes its number, so the next one is not a gap.
    """
    if not isinstance(message, dict) or message.get("v") != STREAM_VERSION:
        return None
    seq = message.get("seq")
    return seq if isinstance(seq, int) else None


# ---------------------------------------------------------------------------
# Folding the stream into the current downloads
# ---------------------------------------------------------------------------
class Outcome(enum.Enum):
    """What :meth:`StreamState.receive` did with a message."""

    APPLIED = "applied"  # the downloads changed (or were rebuilt)
    SKIPPED = "skipped"  # unreadable or stale; the downloads did not change
    WAITING = "waiting"  # no snapshot yet: events are not applied until one
    GAP = "gap"  # a number was skipped: subscribe again for a fresh snapshot


class StreamState:
    """The downloads a subscriber holds, kept by the stream's events.

    A ``snapshot`` replaces the downloads and sets the next expected number.
    Each event after it must carry that number: one that skips ahead means an
    event was lost, so :meth:`receive` returns :attr:`Outcome.GAP` and applies
    nothing more until the next snapshot. So does a malformed event: the
    change it carried is lost as well. The caller then asks for a fresh
    snapshot (subscribes again). Each lost event is counted in :attr:`lost`,
    and each gap logged as a warning.

    (A type this client does not know is skipped and takes its number, as the
    stream allows: it is not a gap. The events that come before a snapshot
    are not applied, since the snapshot holds them.)

    :attr:`stopping` says whether a stop waits: from the snapshot, then True
    from a ``stopping`` event.
    """

    def __init__(self, decoder: EventDecoder | None = None) -> None:
        self.decoder = decoder or EventDecoder()
        self.downloads: dict[int, DownloadState] = {}
        self.stopping = False
        self._next_seq: int | None = None
        # How many events were lost, at every gap since the start.
        self.lost = 0

    @property
    def synced(self) -> bool:
        """Whether a snapshot was applied and no event was lost since."""
        return self._next_seq is not None

    def reset(self) -> None:
        """Wait for a fresh snapshot (a new connection); keep the downloads."""
        self._next_seq = None

    def receive(self, message: dict) -> Outcome:
        """Decode ``message`` and apply it."""
        event = self.decoder.decode(message)
        if event is not None:
            return self.apply(event)
        if self._next_seq is None:
            return Outcome.SKIPPED
        seq = message_seq(message)
        if self.decoder.last_skip == SKIP_MALFORMED and (
            seq is None or seq >= self._next_seq
        ):
            # An event this client could not apply: the downloads miss its change.
            if seq is None:
                return self._gap(1, "a malformed event")
            return self._gap(seq - self._next_seq + 1, f"a malformed event {seq}")
        if seq is not None:
            if seq > self._next_seq:
                return self._gap(seq - self._next_seq, f"event {seq}")
            if seq == self._next_seq:
                self._next_seq += 1
        return Outcome.SKIPPED

    def apply(self, event: StreamEvent) -> Outcome:
        """Apply a decoded event."""
        if event.type is EventType.SNAPSHOT:
            self.downloads = {d.id: d for d in event.body.downloads}
            self.stopping = event.body.stopping
            self._next_seq = event.seq + 1
            return Outcome.APPLIED
        if self._next_seq is None:
            return Outcome.WAITING
        if event.seq < self._next_seq:
            return Outcome.SKIPPED
        if event.seq > self._next_seq:
            return self._gap(event.seq - self._next_seq, f"event {event.seq}")
        self._next_seq += 1
        self._fold(event)
        return Outcome.APPLIED

    def _gap(self, lost: int, came: str) -> Outcome:
        """Count ``lost`` events, warn, and wait for a fresh snapshot."""
        logger.warning(
            "Lost %d event(s) of the service's stream: expected event %d, "
            "got %s; asking for a fresh snapshot",
            lost,
            self._next_seq,
            came,
        )
        self.lost += lost
        self._next_seq = None
        return Outcome.GAP

    def _fold(self, event: StreamEvent) -> None:
        body = event.body
        if event.type in DOWNLOAD_EVENTS:
            self.downloads[body.download.id] = body.download
        elif event.type is EventType.PROGRESS:
            current = self.downloads.get(body.download_id)
            if current is not None:
                self.downloads[body.download_id] = replace(
                    current,
                    downloaded_bytes=body.downloaded_bytes,
                    total_bytes=body.total_bytes,
                    progress=body.progress,
                    speed_bytes_per_sec=body.speed_bytes_per_sec,
                    status=body.status,
                    chunks=_with_chunks(current.chunks, body.chunks),
                )
        elif event.type is EventType.REMOVED:
            for download_id in body.download_ids:
                self.downloads.pop(download_id, None)
        elif event.type is EventType.STOPPING:
            self.stopping = True

    def ordered(self) -> list[DownloadState]:
        """The downloads in id order."""
        return [self.downloads[i] for i in sorted(self.downloads)]


def _with_chunks(
    chunks: tuple[ChunkState, ...], changed: tuple[ChunkState, ...]
) -> tuple[ChunkState, ...]:
    """The chunks with the changed ones put in, in id order."""
    if not changed:
        return chunks
    by_id = {c.id: c for c in chunks}
    for chunk in changed:
        by_id[chunk.id] = chunk
    return tuple(by_id[i] for i in sorted(by_id))


__all__ = [
    "BODY_TYPES",
    "DOWNLOAD_EVENTS",
    "STREAM_VERSION",
    "SUBSCRIBE",
    "ChunkState",
    "DownloadChanged",
    "DownloadState",
    "EventBody",
    "EventDecoder",
    "EventType",
    "Outcome",
    "Progress",
    "Removed",
    "SKIP_MALFORMED",
    "SKIP_TYPE",
    "SKIP_VERSION",
    "Snapshot",
    "Stopping",
    "StreamEvent",
    "StreamState",
    "encode_event",
    "message_seq",
]
