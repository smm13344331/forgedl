"""Tests for the service's typed event stream and the app's side of it.

- ``forgedl.service.events``: the event types, defined once; the decoder that
  skips (and logs once) what it cannot read; the state that folds the stream
  and catches a gap in its sequence numbers.
- ``forgedl.service.stream``: the service's subscribers, their sequence
  numbers and their bounded queues.
- ``forgedl.interactive.producer``: the app's reader of the stream, a task on
  the test's loop driven by a scripted client (the service itself runs in
  test_telemetry_e2e.py; the whole app on its loop in test_app_loop.py).
"""

from __future__ import annotations

import asyncio
import threading
import time
from dataclasses import replace

import pytest
from rich.text import Text

from forgedl.interactive.app import InteractiveDashboard
from forgedl.interactive.app_state import AppState
from forgedl.interactive.producer import (
    CONNECTION_LOST,
    RECONNECT_CAP,
    ServiceProducer,
    next_backoff,
)
from forgedl.service.events import (
    BODY_TYPES,
    DOWNLOAD_EVENTS,
    SKIP_MALFORMED,
    SKIP_TYPE,
    SKIP_VERSION,
    STREAM_VERSION,
    ChunkState,
    DownloadChanged,
    DownloadState,
    EventDecoder,
    EventType,
    Outcome,
    Progress,
    Removed,
    Snapshot,
    Stopping,
    StreamEvent,
    StreamState,
)
from forgedl.service.framing import decode_header, decode_payload
from forgedl.service.ipc import IPC_TYPE_EVENT
from forgedl.service.stream import EventStream

CHUNK = ChunkState(id=1, start_byte=0, end_byte=100, downloaded_bytes=40, status="downloading")
DOWNLOAD = DownloadState(
    id=1,
    url="http://127.0.0.1:9/a.bin",
    output_path="/downloads/a.bin",
    status="downloading",
    downloaded_bytes=0,
    total_bytes=200,
    progress=0.0,
    chunks=(CHUNK,),
)


def wire(event_type: EventType, body, seq: int) -> dict:
    """One event as the service sends it."""
    return StreamEvent(event_type, seq, body).to_wire()


def progress(download_id: int, done: int, total: int, seq: int) -> dict:
    return wire(
        EventType.PROGRESS,
        Progress(download_id, done, total, done / total * 100, 10.0, "downloading"),
        seq,
    )


# ---------------------------------------------------------------------------
# The event types, defined once
# ---------------------------------------------------------------------------
class TestEventTypes:
    def test_every_type_has_one_body_class(self) -> None:
        assert set(BODY_TYPES) == set(EventType)
        for event_type in DOWNLOAD_EVENTS:
            assert BODY_TYPES[event_type] is DownloadChanged

    @pytest.mark.parametrize(
        "event_type, body",
        [
            (EventType.SNAPSHOT, Snapshot((DOWNLOAD,))),
            (EventType.ADDED, DownloadChanged(DOWNLOAD)),
            (EventType.PROGRESS, Progress(1, 100, 200, 50.0, 12.5, "downloading")),
            (EventType.PAUSED, DownloadChanged(replace(DOWNLOAD, status="paused"))),
            (EventType.RESUMED, DownloadChanged(DOWNLOAD)),
            (EventType.COMPLETED, DownloadChanged(replace(DOWNLOAD, status="completed"))),
            (EventType.ERROR, DownloadChanged(replace(DOWNLOAD, error="boom"))),
            (EventType.CANCELLED, DownloadChanged(replace(DOWNLOAD, status="cancelled"))),
            (EventType.VERIFIED, DownloadChanged(replace(DOWNLOAD, status="verified"))),
            (EventType.REMOVED, Removed((1, 2))),
            (EventType.STOPPING, Stopping()),
            (EventType.SNAPSHOT, Snapshot((DOWNLOAD,), stopping=True)),
            (
                EventType.PROGRESS,
                Progress(1, 40, 200, 20.0, 5.0, "downloading", (CHUNK,), 812.5),
            ),
        ],
    )
    def test_what_the_service_encodes_the_client_decodes(self, event_type, body) -> None:
        event = StreamEvent(event_type, 7, body)
        message = event.to_wire()
        assert message["v"] == STREAM_VERSION
        assert message["seq"] == 7
        assert message["type"] == event_type.value
        assert EventDecoder().decode(message) == event

    def test_progress_is_sent_and_read_as_progress(self) -> None:
        """The field the service fills is the field the client reads (#4)."""
        message = wire(EventType.PROGRESS, Progress(1, 50, 200, 25.0, 0.0, "downloading"), 2)
        assert message["data"]["progress"] == 25.0
        assert "percentage" not in message["data"]
        assert EventDecoder().decode(message).body.progress == 25.0

    def test_a_body_of_the_wrong_kind_is_refused(self) -> None:
        with pytest.raises(TypeError):
            StreamEvent(EventType.PROGRESS, 1, Removed((1,)))

    def test_progress_carries_its_changed_chunks_and_their_time(self) -> None:
        """#5: each chunk whole (id, byte range, bytes done, status, retries,
        error) and the sample's time, so a client draws the chunks and derives
        a chunk's speed with no other request; no speed per chunk is sent."""
        failed = ChunkState(2, 100, 200, 7, "failed", retries=1, error="reset")
        body = Progress(1, 47, 200, 23.5, 9.0, "downloading", (CHUNK, failed), 31.25)
        data = wire(EventType.PROGRESS, body, 2)["data"]
        assert data["sampled_at"] == 31.25
        assert data["chunks"] == [
            {
                "id": 1,
                "start_byte": 0,
                "end_byte": 100,
                "downloaded_bytes": 40,
                "status": "downloading",
                "retries": 0,
                "error": None,
            },
            {
                "id": 2,
                "start_byte": 100,
                "end_byte": 200,
                "downloaded_bytes": 7,
                "status": "failed",
                "retries": 1,
                "error": "reset",
            },
        ]
        assert not any("speed" in chunk for chunk in data["chunks"])

    def test_progress_without_chunks_from_an_older_service_reads(self) -> None:
        """A ``progress`` with no chunks and no time (as the stream sent before
        #5) still decodes: no chunk changed, the time is 0."""
        message = wire(EventType.PROGRESS, Progress(1, 50, 200, 25.0, 0.0, "downloading"), 2)
        del message["data"]["chunks"], message["data"]["sampled_at"]
        body = EventDecoder(log=pytest.fail).decode(message).body
        assert (body.chunks, body.sampled_at) == ((), 0.0)

    def test_chunk_progress_is_retired(self) -> None:
        """#5: a chunk's change rides in its download's ``progress`` update;
        the separate ``chunk_progress`` event is gone."""
        assert "chunk_progress" not in {t.value for t in EventType}


class TestDecoder:
    def test_unknown_type_is_skipped_and_logged_once(self) -> None:
        logged: list[str] = []
        decoder = EventDecoder(log=logged.append)
        message = {"v": STREAM_VERSION, "seq": 3, "type": "teleported", "data": {}}
        assert decoder.decode(message) is None
        assert decoder.decode(dict(message, seq=4)) is None
        assert len(logged) == 1
        assert "teleported" in logged[0]

    def test_newer_version_is_skipped_and_logged_once(self) -> None:
        logged: list[str] = []
        decoder = EventDecoder(log=logged.append)
        newer = wire(EventType.REMOVED, Removed((1,)), 1) | {"v": STREAM_VERSION + 1}
        assert decoder.decode(newer) is None
        assert decoder.decode(newer) is None
        assert decoder.decode(dict(newer, type="anything")) is None
        assert len(logged) == 1
        assert str(STREAM_VERSION + 1) in logged[0]

    def test_malformed_body_is_skipped_not_raised(self) -> None:
        logged: list[str] = []
        decoder = EventDecoder(log=logged.append)
        bad = {"v": STREAM_VERSION, "seq": 1, "type": "progress", "data": {"download_id": "x"}}
        assert decoder.decode(bad) is None
        assert decoder.decode("not a dict") is None
        assert len(logged) == 2

    def test_every_skip_is_counted_by_kind(self) -> None:
        """#8: each kind is logged once, and every skip is counted."""
        decoder = EventDecoder(log=lambda _: None)
        decoder.decode({"v": STREAM_VERSION, "seq": 1, "type": "nope", "data": {}})
        decoder.decode({"v": STREAM_VERSION, "seq": 2, "type": "nope", "data": {}})
        decoder.decode({"v": STREAM_VERSION + 1, "seq": 3, "type": "removed", "data": {}})
        bad = {"v": STREAM_VERSION, "seq": 4, "type": "progress", "data": {"download_id": "x"}}
        decoder.decode(bad)
        assert decoder.skipped == {SKIP_TYPE: 2, SKIP_VERSION: 1, SKIP_MALFORMED: 1}
        assert decoder.last_skip == SKIP_MALFORMED
        assert decoder.decode(progress(1, 10, 200, seq=5)) is not None
        assert decoder.last_skip is None

    def test_default_log_is_the_module_logger(self, caplog) -> None:
        decoder = EventDecoder()
        with caplog.at_level("WARNING", logger="forgedl.service.events"):
            decoder.decode({"v": STREAM_VERSION, "seq": 1, "type": "nope", "data": {}})
            decoder.decode({"v": STREAM_VERSION, "seq": 2, "type": "nope", "data": {}})
        assert [r.getMessage() for r in caplog.records] == [
            "Skipping events of unknown type 'nope'."
        ]


# ---------------------------------------------------------------------------
# Folding the stream
# ---------------------------------------------------------------------------
class TestStreamState:
    def test_events_wait_for_the_snapshot(self) -> None:
        state = StreamState()
        assert state.receive(progress(1, 10, 200, seq=5)) is Outcome.WAITING
        assert state.receive(wire(EventType.SNAPSHOT, Snapshot((DOWNLOAD,)), 6)) is Outcome.APPLIED
        assert state.synced
        assert state.downloads[1].downloaded_bytes == 0

    def test_snapshot_then_events(self) -> None:
        state = StreamState()
        state.receive(wire(EventType.SNAPSHOT, Snapshot((DOWNLOAD,)), 1))
        assert state.receive(progress(1, 100, 200, seq=2)) is Outcome.APPLIED
        assert state.downloads[1].progress == 50.0
        assert state.downloads[1].downloaded_bytes == 100

        # A progress update carries only the chunks that changed: the others
        # are kept, a new one is added in id order.
        chunk = replace(CHUNK, downloaded_bytes=100, status="completed")
        new_chunk = ChunkState(id=2, start_byte=100, end_byte=200)
        body = Progress(1, 100, 200, 50.0, 0.0, "downloading", (new_chunk,), 1.0)
        state.receive(wire(EventType.PROGRESS, body, 3))
        assert state.downloads[1].chunks == (CHUNK, new_chunk)
        body = Progress(1, 100, 200, 50.0, 0.0, "downloading", (chunk,), 1.1)
        state.receive(wire(EventType.PROGRESS, body, 4))
        assert state.downloads[1].chunks == (chunk, new_chunk)

        added = replace(DOWNLOAD, id=2, chunks=())
        state.receive(wire(EventType.ADDED, DownloadChanged(added), 5))
        done = replace(DOWNLOAD, status="completed", downloaded_bytes=200, progress=100.0)
        state.receive(wire(EventType.COMPLETED, DownloadChanged(done), 6))
        assert [d.id for d in state.ordered()] == [1, 2]
        assert state.downloads[1].status == "completed"

        state.receive(wire(EventType.REMOVED, Removed((1, 2)), 7))
        assert state.downloads == {}

    def test_it_says_whether_a_stop_waits(self) -> None:
        """#104: from the snapshot, then from a ``stopping`` event; a snapshot
        from a service that does not say is one that runs."""
        state = StreamState()
        old = wire(EventType.SNAPSHOT, Snapshot((DOWNLOAD,)), 1)
        del old["data"]["stopping"]
        state.receive(old)
        assert not state.stopping
        assert state.receive(wire(EventType.STOPPING, Stopping(), 2)) is Outcome.APPLIED
        assert state.stopping and state.downloads[1] == DOWNLOAD
        state.receive(wire(EventType.SNAPSHOT, Snapshot((), stopping=False), 3))
        assert not state.stopping
        state.receive(wire(EventType.SNAPSHOT, Snapshot((), stopping=True), 4))
        assert state.stopping

    def test_a_gap_stops_the_events_until_a_snapshot(self) -> None:
        state = StreamState()
        state.receive(wire(EventType.SNAPSHOT, Snapshot((DOWNLOAD,)), 1))
        state.receive(progress(1, 20, 200, seq=2))
        # seq 3 was lost.
        assert state.receive(progress(1, 80, 200, seq=4)) is Outcome.GAP
        assert not state.synced
        assert state.downloads[1].downloaded_bytes == 20  # the event after the gap is not applied
        assert state.receive(progress(1, 90, 200, seq=5)) is Outcome.WAITING
        fresh = replace(DOWNLOAD, downloaded_bytes=150, progress=75.0)
        assert state.receive(wire(EventType.SNAPSHOT, Snapshot((fresh,)), 6)) is Outcome.APPLIED
        assert state.downloads[1].downloaded_bytes == 150
        assert state.receive(progress(1, 160, 200, seq=7)) is Outcome.APPLIED

    def test_a_skipped_type_still_takes_its_number(self) -> None:
        state = StreamState(EventDecoder(log=lambda _: None))
        state.receive(wire(EventType.SNAPSHOT, Snapshot((DOWNLOAD,)), 1))
        unknown = {"v": STREAM_VERSION, "seq": 2, "type": "future_kind", "data": {}}
        assert state.receive(unknown) is Outcome.SKIPPED
        assert state.receive(progress(1, 30, 200, seq=3)) is Outcome.APPLIED
        assert state.synced

    def test_a_skipped_type_after_a_gap_is_a_gap(self) -> None:
        state = StreamState(EventDecoder(log=lambda _: None))
        state.receive(wire(EventType.SNAPSHOT, Snapshot((DOWNLOAD,)), 1))
        unknown = {"v": STREAM_VERSION, "seq": 9, "type": "future_kind", "data": {}}
        assert state.receive(unknown) is Outcome.GAP

    def test_a_gap_is_counted_and_logged(self, caplog) -> None:
        """#8: the events lost at a gap are counted, and the gap is a warning."""
        state = StreamState()
        state.receive(wire(EventType.SNAPSHOT, Snapshot((DOWNLOAD,)), 1))
        state.receive(progress(1, 20, 200, seq=2))
        with caplog.at_level("WARNING", logger="forgedl.service.events"):
            assert state.receive(progress(1, 80, 200, seq=5)) is Outcome.GAP
            # Waiting for the snapshot is not another gap.
            assert state.receive(progress(1, 90, 200, seq=6)) is Outcome.WAITING
        assert state.lost == 2
        assert [(r.levelname, r.getMessage()) for r in caplog.records] == [
            (
                "WARNING",
                "Lost 2 event(s) of the service's stream: expected event 3, "
                "got event 5; asking for a fresh snapshot",
            )
        ]
        state.receive(wire(EventType.SNAPSHOT, Snapshot((DOWNLOAD,)), 7))
        state.receive(progress(1, 90, 200, seq=9))
        assert state.lost == 3

    def test_a_malformed_event_is_lost_and_asks_for_a_snapshot(self, caplog) -> None:
        """#8: the change a malformed event carried is lost: the client asks
        for a fresh snapshot instead of going on without it."""
        state = StreamState()
        state.receive(wire(EventType.SNAPSHOT, Snapshot((DOWNLOAD,)), 1))
        bad = {"v": STREAM_VERSION, "seq": 2, "type": "progress", "data": {"download_id": "x"}}
        with caplog.at_level("WARNING", logger="forgedl.service.events"):
            assert state.receive(bad) is Outcome.GAP
        assert not state.synced
        assert state.lost == 1
        assert state.decoder.skipped[SKIP_MALFORMED] == 1
        messages = [r.getMessage() for r in caplog.records]
        assert messages[0].startswith("Skipping malformed progress events")
        assert messages[1] == (
            "Lost 1 event(s) of the service's stream: expected event 2, "
            "got a malformed event 2; asking for a fresh snapshot"
        )

    def test_a_malformed_event_before_the_snapshot_is_skipped(self) -> None:
        state = StreamState(EventDecoder(log=lambda _: None))
        bad = {"v": STREAM_VERSION, "seq": 2, "type": "progress", "data": {"download_id": "x"}}
        assert state.receive(bad) is Outcome.SKIPPED
        assert state.lost == 0


# ---------------------------------------------------------------------------
# The service's side: subscribers, numbers and queues
# ---------------------------------------------------------------------------
def _messages(frames: list[bytes]) -> list[dict]:
    out = []
    for frame in frames:
        length, msg_type = decode_header(frame)
        assert msg_type == IPC_TYPE_EVENT
        out.append(decode_payload(frame[8 : 8 + length]))
    return out


class TestEventStream:
    async def test_a_subscriber_gets_the_snapshot_then_numbered_events(self) -> None:
        sent: list[bytes] = []

        async def send(frame: bytes) -> None:
            sent.append(frame)

        stream = EventStream(lambda: Snapshot((DOWNLOAD,)))
        seq = stream.subscribe("a", send)
        stream.publish(EventType.PROGRESS, Progress(1, 10, 200, 5.0, 1.0, "downloading"))
        stream.publish(EventType.REMOVED, Removed((1,)))
        await asyncio.sleep(0.05)
        messages = _messages(sent)
        assert [m["type"] for m in messages] == ["snapshot", "progress", "removed"]
        assert [m["seq"] for m in messages] == [seq, seq + 1, seq + 2]
        assert {m["v"] for m in messages} == {STREAM_VERSION}
        assert messages[0]["data"]["downloads"][0]["chunks"][0]["id"] == 1
        await stream.close()

    async def test_each_subscriber_has_its_own_numbers(self) -> None:
        got: dict[str, list[bytes]] = {"a": [], "b": []}
        stream = EventStream(Snapshot)

        def sender(key):
            async def send(frame: bytes) -> None:
                got[key].append(frame)

            return send

        stream.subscribe("a", sender("a"))
        stream.publish(EventType.REMOVED, Removed((1,)))
        stream.subscribe("b", sender("b"))
        stream.publish(EventType.REMOVED, Removed((2,)))
        await asyncio.sleep(0.05)
        assert [m["seq"] for m in _messages(got["a"])] == [1, 2, 3]
        assert [m["seq"] for m in _messages(got["b"])] == [1, 2]
        await stream.close()

    async def test_a_slow_subscriber_loses_events_as_a_gap_and_resyncs(self) -> None:
        """A full queue drops events but uses their numbers: the client sees
        the gap, subscribes again and gets a fresh snapshot first."""
        release = asyncio.Event()
        sent: list[bytes] = []

        async def send(frame: bytes) -> None:
            await release.wait()
            sent.append(frame)

        snapshots = iter([Snapshot((DOWNLOAD,)), Snapshot((replace(DOWNLOAD, downloaded_bytes=99),))])
        stream = EventStream(lambda: next(snapshots), queue_limit=3)
        stream.subscribe("a", send)
        # The client is not reading: the snapshot and two events fill the
        # queue, and the rest are dropped.
        for n in range(10):
            stream.publish(EventType.PROGRESS, Progress(1, n, 200, n / 2, 0.0, "downloading"))
        release.set()
        await asyncio.sleep(0.05)
        # The next event to get through shows the client the gap.
        stream.publish(EventType.PROGRESS, Progress(1, 50, 200, 25.0, 0.0, "downloading"))
        await asyncio.sleep(0.05)

        state = StreamState()
        outcomes = [state.receive(m) for m in _messages(sent)]
        assert outcomes == [Outcome.APPLIED] * 3 + [Outcome.GAP]
        assert state.downloads[1].downloaded_bytes == 1  # not 50: it came after the gap
        assert not state.synced

        sent.clear()
        stream.subscribe("a", send)  # what the client does after a gap
        await asyncio.sleep(0.05)
        messages = _messages(sent)
        assert messages[0]["type"] == "snapshot"
        assert state.receive(messages[0]) is Outcome.APPLIED
        assert state.downloads[1].downloaded_bytes == 99
        await stream.close()

    async def test_dropped_events_are_counted_and_warned_of_once_a_run(
        self, caplog
    ) -> None:
        """#8: every event a full queue drops is counted; one warning says the
        subscriber started to lose events, one how many once it resyncs."""
        release = asyncio.Event()

        async def send(frame: bytes) -> None:
            await release.wait()

        stream = EventStream(lambda: Snapshot((DOWNLOAD,)), queue_limit=3)
        stream.subscribe("a", send)
        with caplog.at_level("WARNING", logger="forgedl.service.stream"):
            for n in range(10):
                stream.publish(EventType.PROGRESS, Progress(1, n, 200, n / 2, 0.0, "downloading"))
            # The snapshot (1) and events 2 and 3 fill the queue: 4 to 11 are dropped.
            assert stream.dropped == 8
            assert [r.getMessage() for r in caplog.records] == [
                "Subscriber a is not keeping up: its queue holds 3 frames, so its "
                "events are dropped from progress event 4 until it asks for a "
                "fresh snapshot"
            ]
            release.set()
            await asyncio.sleep(0.05)
            stream.subscribe("a", send)  # what the client does after the gap
        assert caplog.records[-1].getMessage() == (
            "Subscriber a lost 8 events (8 in all) before it asked for a fresh snapshot"
        )
        assert [r.levelname for r in caplog.records] == ["WARNING", "WARNING"]
        assert stream.dropped == 8
        await stream.close()

    async def test_a_writer_that_fails_is_logged_and_its_subscriber_dropped(
        self, caplog
    ) -> None:
        async def send(frame: bytes) -> None:
            raise RuntimeError("a bug in the writer")

        stream = EventStream(Snapshot)
        with caplog.at_level("ERROR", logger="forgedl.service.stream"):
            stream.subscribe("a", send)
            await asyncio.sleep(0.05)
        assert stream.subscriber_count == 0
        [record] = caplog.records
        assert record.getMessage() == "The event writer for subscriber a failed"
        assert str(record.exc_info[1]) == "a bug in the writer"
        await stream.close()

    async def test_a_publish_from_another_thread_goes_through_the_loop(self) -> None:
        sent: list[bytes] = []

        async def send(frame: bytes) -> None:
            sent.append(frame)

        stream = EventStream(Snapshot)
        stream.subscribe("a", send)
        await asyncio.to_thread(stream.publish, EventType.REMOVED, Removed((1,)))
        await asyncio.sleep(0.05)
        assert [m["type"] for m in _messages(sent)] == ["snapshot", "removed"]
        await stream.close()

    async def test_close_sends_what_is_queued_first(self) -> None:
        """#90: a stop publishes the record of each download it paused, then
        closes the stream. Those frames go out before the writers stop, so a
        client sees the downloads paused, not lost while they ran."""
        sent: list[bytes] = []

        async def send(frame: bytes) -> None:
            sent.append(frame)  # written; the client reads it in its time
            await asyncio.sleep(0.01)

        stream = EventStream(Snapshot)
        stream.subscribe("a", send)
        for download_id in range(5):
            stream.publish(EventType.REMOVED, Removed((download_id,)))
        await stream.close()
        assert [m["type"] for m in _messages(sent)] == ["snapshot"] + ["removed"] * 5

    async def test_close_waits_no_longer_than_its_bound(self) -> None:
        """A subscriber that reads nothing holds a close up for
        ``CLOSE_WAIT`` at most."""

        async def send(frame: bytes) -> None:
            await asyncio.Event().wait()

        stream = EventStream(Snapshot)
        stream.subscribe("a", send)
        stream.publish(EventType.REMOVED, Removed((1,)))
        loop = asyncio.get_running_loop()
        started = loop.time()
        await stream.close()
        assert loop.time() - started < stream.CLOSE_WAIT + 0.2

    async def test_a_subscriber_whose_connection_went_is_dropped(self) -> None:
        async def send(frame: bytes) -> None:
            raise ConnectionResetError("gone")

        stream = EventStream(Snapshot)
        stream.subscribe("a", send)
        await asyncio.sleep(0.05)
        assert stream.subscriber_count == 0
        stream.publish(EventType.REMOVED, Removed((1,)))  # no one left: no error


# ---------------------------------------------------------------------------
# The app's producer, driven by a scripted client
# ---------------------------------------------------------------------------
class ScriptedClient:
    """Stands in for AsyncIPCClient: the test feeds events and watches requests.

    Each connection has its own event queue, as the client's do; :meth:`went`
    ends it as a service that goes.
    """

    _END = object()

    def __init__(self) -> None:
        self.events: asyncio.Queue = asyncio.Queue()
        self.connected = False
        self.reachable = True
        self.subscribes = 0
        self.connects = 0
        self.on_subscribe = None  # called with the subscribe count

    async def connect(self, timeout: float = 5.0) -> bool:
        self.connects += 1
        self.connected = self.reachable
        if self.connected:
            self.events = asyncio.Queue()
        return self.connected

    async def disconnect(self) -> None:
        self.went()

    def went(self) -> None:
        """The connection goes: its events end."""
        if self.connected:
            self.connected = False
            self.events.put_nowait(self._END)

    def is_connected(self) -> bool:
        return self.connected

    async def subscribe(self, timeout: float = 5.0):
        self.subscribes += 1
        if self.on_subscribe is not None:
            self.on_subscribe(self.subscribes)
        return None

    async def read_event(self, timeout: float | None = None):
        try:
            message = await asyncio.wait_for(self.events.get(), timeout)
        except asyncio.TimeoutError:
            return None
        return None if message is self._END else message

    async def send_request(self, method, params, timeout=30.0):
        return {}, None


class FakeLifecycle:
    def is_service_running(self) -> bool:
        return True


async def _until(predicate, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.01)


@pytest.fixture
async def scripted():
    client = ScriptedClient()
    state = AppState()
    producer = ServiceProducer(
        state, FakeLifecycle(), client, reconnect_first=0.05, reconnect_cap=0.2
    )
    yield client, state, producer
    await producer.stop()


class TestProducer:
    async def test_a_progress_event_moves_the_shown_progress(self, scripted) -> None:
        """#4: the service sent "percentage" and the app read "progress", so
        pushed progress never moved the bar. Both now use the one model."""
        client, state, producer = scripted
        client.on_subscribe = lambda n: client.events.put_nowait(
            wire(EventType.SNAPSHOT, Snapshot((DOWNLOAD,)), 1)
        )
        assert await producer.connect()
        producer.start()
        dashboard = InteractiveDashboard(app_state=state)
        assert "  0.0%" in dashboard._render_download_row(state.snapshot.download(1))

        client.events.put_nowait(progress(1, 100, 200, seq=2))
        await _until(lambda: state.snapshot.download(1).progress == 50.0)
        view = state.snapshot.download(1)
        assert view.downloaded_bytes == 100
        row = Text.from_markup(dashboard._render_download_row(view)).plain
        assert " 50.0%" in row
        assert " ##########---------- " in row

    async def test_the_app_redraws_on_each_progress_update_and_not_between(
        self, scripted
    ) -> None:
        """#5: each progress update the stream brings redraws the app (the
        dashboard refreshes when the state publishes); with no update, nothing
        is redrawn: there is no tick. A row looks as before: the chunks an
        update carries change the stored download, not the row."""
        client, state, producer = scripted
        client.on_subscribe = lambda n: client.events.put_nowait(
            wire(EventType.SNAPSHOT, Snapshot((DOWNLOAD,)), 1)
        )
        assert await producer.connect()
        redraws: list[float] = []
        state.subscribe(lambda snapshot: redraws.append(time.monotonic()))
        redraws.clear()  # subscribing draws the current state once
        producer.start()
        dashboard = InteractiveDashboard(app_state=state)

        await asyncio.sleep(1.2)  # longer than any tick would wait
        assert redraws == []

        chunk = replace(CHUNK, downloaded_bytes=100, status="completed")
        updates = [
            Progress(1, 100, 200, 50.0, 8.0, "downloading", (chunk,), 1.0),
            Progress(1, 150, 200, 75.0, 8.0, "downloading", (), 1.1),
        ]
        for seq, body in enumerate(updates, start=2):
            client.events.put_nowait(wire(EventType.PROGRESS, body, seq))
        await _until(lambda: state.snapshot.download(1).progress == 75.0)
        assert len(redraws) == len(updates)
        view = state.snapshot.download(1)
        assert [c.downloaded_bytes for c in view.chunks] == [100]

        # The row of the same numbers without chunks, as the stream sent it
        # before #5.
        before = AppState()
        before_producer = ServiceProducer(before, FakeLifecycle(), ScriptedClient())
        before_producer._stream.receive(
            wire(EventType.SNAPSHOT, Snapshot((replace(DOWNLOAD, chunks=()),)), 1)
        )
        before_producer._stream.receive(
            wire(EventType.PROGRESS, Progress(1, 150, 200, 75.0, 8.0, "downloading"), 2)
        )
        before_producer._publish()
        old_row = dashboard._render_download_row(before.snapshot.download(1))
        assert dashboard._render_download_row(view) == old_row
        assert " 75.0%" in old_row

    async def test_removing_the_last_download_empties_the_list(self, scripted) -> None:
        """#4: the 2 s poll published only a non-empty list, so the last
        download stayed on screen after it was removed or flushed."""
        client, state, producer = scripted
        client.on_subscribe = lambda n: client.events.put_nowait(
            wire(EventType.SNAPSHOT, Snapshot((DOWNLOAD,)), 1)
        )
        assert await producer.connect()
        producer.start()
        assert state.snapshot.download_count == 1

        client.events.put_nowait(wire(EventType.REMOVED, Removed((1,)), 2))
        await _until(lambda: state.snapshot.download_count == 0)
        assert state.snapshot.downloads == ()
        dashboard = InteractiveDashboard(app_state=state)
        assert "No downloads" in dashboard._render(state.snapshot).plain

    async def test_the_header_says_stopping_while_a_stop_waits(self, scripted) -> None:
        """#104: the header said RUNNING while a stop waited and the service
        refused every download (service status said STOPPING). It says
        STOPPING from the ``stopping`` event; the next service's snapshot
        brings RUNNING back."""
        client, state, producer = scripted
        client.on_subscribe = lambda n: client.events.put_nowait(
            wire(EventType.SNAPSHOT, Snapshot((DOWNLOAD,)), 1)
        )
        assert await producer.connect()
        producer.start()
        dashboard = InteractiveDashboard(app_state=state)

        def header() -> str:
            return dashboard._render(state.snapshot).plain.splitlines()[1]

        assert header() == "Service: RUNNING"
        client.events.put_nowait(wire(EventType.STOPPING, Stopping(), 2))
        await _until(lambda: state.snapshot.connection.service_stopping)
        assert header() == "Service: STOPPING"
        assert state.snapshot.download(1) is not None

        # The service exits; the app reconnects to a new one.
        client.went()
        await _until(lambda: "DISCONNECTED" in header())
        await _until(lambda: header() == "Service: RUNNING")

    async def test_an_app_that_connects_in_a_stop_says_stopping(self, scripted) -> None:
        """#104: the snapshot of a service whose stop waits says so."""
        client, state, producer = scripted
        client.on_subscribe = lambda n: client.events.put_nowait(
            wire(EventType.SNAPSHOT, Snapshot((DOWNLOAD,), stopping=True), 1)
        )
        assert await producer.connect()
        dashboard = InteractiveDashboard(app_state=state)
        assert "Service: STOPPING" in dashboard._render(state.snapshot).plain

    async def test_an_empty_snapshot_empties_the_list(self, scripted) -> None:
        client, state, producer = scripted
        snapshots = iter([Snapshot((DOWNLOAD,)), Snapshot(())])
        client.on_subscribe = lambda n: client.events.put_nowait(
            wire(EventType.SNAPSHOT, next(snapshots), 1)
        )
        assert await producer.connect()
        assert state.snapshot.download_count == 1
        await producer._request_snapshot()
        await producer._handle(client.events.get_nowait())
        assert state.snapshot.downloads == ()

    async def test_a_gap_asks_for_a_fresh_snapshot(self, scripted) -> None:
        client, state, producer = scripted
        fresh = replace(DOWNLOAD, downloaded_bytes=150, progress=75.0)
        snapshots = iter([Snapshot((DOWNLOAD,)), Snapshot((fresh,))])
        snapshot_seq = iter([1, 10])
        client.on_subscribe = lambda n: client.events.put_nowait(
            wire(EventType.SNAPSHOT, next(snapshots), next(snapshot_seq))
        )
        assert await producer.connect()
        assert client.subscribes == 1

        await producer._handle(progress(1, 20, 200, seq=2))
        assert state.snapshot.download(1).downloaded_bytes == 20
        # seq 3 was lost: the next event is not shown; a snapshot is asked for.
        await producer._handle(progress(1, 120, 200, seq=4))
        assert client.subscribes == 2
        assert state.snapshot.download(1).downloaded_bytes == 20
        await producer._handle(progress(1, 130, 200, seq=5))  # before the snapshot
        assert state.snapshot.download(1).downloaded_bytes == 20

        await producer._handle(client.events.get_nowait())  # the fresh snapshot
        assert state.snapshot.download(1).downloaded_bytes == 150
        await producer._handle(progress(1, 160, 200, seq=11))
        assert state.snapshot.download(1).downloaded_bytes == 160

    async def test_a_malformed_event_asks_for_a_fresh_snapshot(self, scripted) -> None:
        client, state, producer = scripted
        client.on_subscribe = lambda n: client.events.put_nowait(
            wire(EventType.SNAPSHOT, Snapshot((DOWNLOAD,)), 1)
        )
        assert await producer.connect()
        assert client.subscribes == 1
        bad = {"v": STREAM_VERSION, "seq": 2, "type": "progress", "data": {"download_id": "x"}}
        await producer._handle(bad)
        assert client.subscribes == 2

    async def test_a_lost_connection_shows_disconnected_and_reconnects(
        self, scripted
    ) -> None:
        client, state, producer = scripted
        snapshots = iter([Snapshot((DOWNLOAD,)), Snapshot((DOWNLOAD, replace(DOWNLOAD, id=2)))])
        client.on_subscribe = lambda n: client.events.put_nowait(
            wire(EventType.SNAPSHOT, next(snapshots), 1)
        )
        assert await producer.connect()
        producer.start()
        assert state.snapshot.connection.service_connected

        client.reachable = False
        client.went()  # the service went
        await _until(lambda: not state.snapshot.connection.service_connected)
        assert state.snapshot.connection.last_error == CONNECTION_LOST
        attempts = client.connects
        await _until(lambda: client.connects >= attempts + 2)  # it keeps trying

        client.reachable = True  # the service is back
        await _until(lambda: state.snapshot.connection.service_connected)
        await _until(lambda: state.snapshot.download_count == 2)

    async def test_the_state_changes_only_on_the_loop(self, scripted) -> None:
        """#7: every snapshot is published on the app's loop, in its one
        thread: on connect, on each event, when the connection goes and when
        it comes back."""
        client, state, producer = scripted
        loop = asyncio.get_running_loop()
        published: list[tuple[threading.Thread, asyncio.AbstractEventLoop | None]] = []

        def where(snapshot) -> None:
            try:
                running = asyncio.get_running_loop()
            except RuntimeError:
                running = None
            published.append((threading.current_thread(), running))

        state.subscribe(where)
        published.clear()
        client.on_subscribe = lambda n: client.events.put_nowait(
            wire(EventType.SNAPSHOT, Snapshot((DOWNLOAD,)), 1)
        )
        assert await producer.connect()
        producer.start()
        client.events.put_nowait(progress(1, 100, 200, seq=2))
        await _until(lambda: state.snapshot.download(1).progress == 50.0)
        client.went()
        await _until(lambda: not state.snapshot.connection.service_connected)
        await _until(lambda: state.snapshot.connection.service_connected)
        assert len(published) >= 5  # connected, snapshot, progress, lost, back
        assert set(published) == {(threading.main_thread(), loop)}

    def test_the_backoff_doubles_up_to_its_cap(self) -> None:
        delays = [0.25]
        for _ in range(8):
            delays.append(next_backoff(delays[-1]))
        assert delays[:5] == [0.25, 0.5, 1.0, 2.0, 4.0]
        assert max(delays) == RECONNECT_CAP
        assert delays[-1] == RECONNECT_CAP

    def test_skipped_events_reach_the_dashboard_output(self) -> None:
        """The app owns the terminal: a skipped event's warning goes to its
        output area while it runs."""
        import logging

        from forgedl.interactive.app import _FeedbackLogHandler

        dashboard = InteractiveDashboard(app_state=AppState())
        handler = _FeedbackLogHandler(dashboard)
        logger = logging.getLogger("forgedl.service.events")
        logger.addHandler(handler)
        try:
            EventDecoder().decode({"v": 99, "seq": 1, "type": "x", "data": {}})
        finally:
            logger.removeHandler(handler)
        assert any("stream version 99" in line for line in dashboard._feedback)
