"""Tests for the service's typed event stream and the app's side of it.

- ``forgedl.service.events``: the event types, defined once; the decoder that
  skips (and logs once) what it cannot read; the state that folds the stream
  and catches a gap in its sequence numbers.
- ``forgedl.service.stream``: the service's subscribers, their sequence
  numbers and their bounded queues.
- ``forgedl.interactive.producer``: the app's reader of the stream, driven by
  a scripted client (the service itself runs in test_telemetry_e2e.py).
"""

from __future__ import annotations

import asyncio
import queue
import time
from dataclasses import replace

import pytest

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
    STREAM_VERSION,
    ChunkProgress,
    ChunkState,
    DownloadChanged,
    DownloadState,
    EventDecoder,
    EventType,
    Outcome,
    Progress,
    Removed,
    Snapshot,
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
            (EventType.CHUNK_PROGRESS, ChunkProgress(1, CHUNK)),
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

        chunk = replace(CHUNK, downloaded_bytes=100, status="completed")
        state.receive(wire(EventType.CHUNK_PROGRESS, ChunkProgress(1, chunk), 3))
        new_chunk = ChunkState(id=2, start_byte=100, end_byte=200)
        state.receive(wire(EventType.CHUNK_PROGRESS, ChunkProgress(1, new_chunk), 4))
        assert state.downloads[1].chunks == (chunk, new_chunk)

        added = replace(DOWNLOAD, id=2, chunks=())
        state.receive(wire(EventType.ADDED, DownloadChanged(added), 5))
        done = replace(DOWNLOAD, status="completed", downloaded_bytes=200, progress=100.0)
        state.receive(wire(EventType.COMPLETED, DownloadChanged(done), 6))
        assert [d.id for d in state.ordered()] == [1, 2]
        assert state.downloads[1].status == "completed"

        state.receive(wire(EventType.REMOVED, Removed((1, 2)), 7))
        assert state.downloads == {}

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
    """Stands in for IPCClient: the test feeds events and watches requests."""

    def __init__(self) -> None:
        self.events: queue.Queue = queue.Queue()
        self.connected = False
        self.reachable = True
        self.subscribes = 0
        self.connects = 0
        self.on_subscribe = None  # called with the subscribe count

    def connect(self, timeout: float = 5.0) -> bool:
        self.connects += 1
        self.connected = self.reachable
        return self.connected

    def disconnect(self) -> None:
        self.connected = False

    def is_connected(self) -> bool:
        return self.connected

    def subscribe(self, timeout: float = 5.0):
        self.subscribes += 1
        if self.on_subscribe is not None:
            self.on_subscribe(self.subscribes)
        return None

    def clear_events(self) -> None:
        while not self.events.empty():
            self.events.get_nowait()

    def read_event(self, timeout: float = 1.0):
        try:
            return self.events.get(timeout=max(0.0, timeout))
        except queue.Empty:
            return None

    def send_request(self, method, params, timeout=30.0):
        return {}, None


class FakeLifecycle:
    def is_service_running(self) -> bool:
        return True


def _wait_for(predicate, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError("condition not met in time")
        time.sleep(0.01)


@pytest.fixture
def scripted():
    client = ScriptedClient()
    state = AppState()
    producer = ServiceProducer(
        state, FakeLifecycle(), client, reconnect_first=0.05, reconnect_cap=0.2
    )
    yield client, state, producer
    producer.stop()


class TestProducer:
    def test_a_progress_event_moves_the_shown_progress(self, scripted) -> None:
        """#4: the service sent "percentage" and the app read "progress", so
        pushed progress never moved the bar. Both now use the one model."""
        client, state, producer = scripted
        client.on_subscribe = lambda n: client.events.put(
            wire(EventType.SNAPSHOT, Snapshot((DOWNLOAD,)), 1)
        )
        assert producer.connect()
        producer.start()
        dashboard = InteractiveDashboard(app_state=state)
        assert "  0.0%" in dashboard._render_download_row(state.snapshot.download(1))

        client.events.put(progress(1, 100, 200, seq=2))
        _wait_for(lambda: state.snapshot.download(1).progress == 50.0)
        view = state.snapshot.download(1)
        assert view.downloaded_bytes == 100
        assert " 50.0%" in dashboard._render_download_row(view)
        assert "##########----------" in dashboard._render_download_row(view)

    def test_removing_the_last_download_empties_the_list(self, scripted) -> None:
        """#4: the 2 s poll published only a non-empty list, so the last
        download stayed on screen after it was removed or flushed."""
        client, state, producer = scripted
        client.on_subscribe = lambda n: client.events.put(
            wire(EventType.SNAPSHOT, Snapshot((DOWNLOAD,)), 1)
        )
        assert producer.connect()
        producer.start()
        assert state.snapshot.download_count == 1

        client.events.put(wire(EventType.REMOVED, Removed((1,)), 2))
        _wait_for(lambda: state.snapshot.download_count == 0)
        assert state.snapshot.downloads == ()
        dashboard = InteractiveDashboard(app_state=state)
        assert "No downloads" in dashboard._render(state.snapshot).plain

    def test_an_empty_snapshot_empties_the_list(self, scripted) -> None:
        client, state, producer = scripted
        snapshots = iter([Snapshot((DOWNLOAD,)), Snapshot(())])
        client.on_subscribe = lambda n: client.events.put(
            wire(EventType.SNAPSHOT, next(snapshots), 1)
        )
        assert producer.connect()
        assert state.snapshot.download_count == 1
        producer._request_snapshot()
        producer._handle(client.events.get(timeout=1.0))
        assert state.snapshot.downloads == ()

    def test_a_gap_asks_for_a_fresh_snapshot(self, scripted) -> None:
        client, state, producer = scripted
        fresh = replace(DOWNLOAD, downloaded_bytes=150, progress=75.0)
        snapshots = iter([Snapshot((DOWNLOAD,)), Snapshot((fresh,))])
        snapshot_seq = iter([1, 10])
        client.on_subscribe = lambda n: client.events.put(
            wire(EventType.SNAPSHOT, next(snapshots), next(snapshot_seq))
        )
        assert producer.connect()
        assert client.subscribes == 1

        producer._handle(progress(1, 20, 200, seq=2))
        assert state.snapshot.download(1).downloaded_bytes == 20
        # seq 3 was lost: the next event is not shown; a snapshot is asked for.
        producer._handle(progress(1, 120, 200, seq=4))
        assert client.subscribes == 2
        assert state.snapshot.download(1).downloaded_bytes == 20
        producer._handle(progress(1, 130, 200, seq=5))  # before the snapshot
        assert state.snapshot.download(1).downloaded_bytes == 20

        producer._handle(client.events.get(timeout=1.0))  # the fresh snapshot
        assert state.snapshot.download(1).downloaded_bytes == 150
        producer._handle(progress(1, 160, 200, seq=11))
        assert state.snapshot.download(1).downloaded_bytes == 160

    def test_a_lost_connection_shows_disconnected_and_reconnects(self, scripted) -> None:
        client, state, producer = scripted
        snapshots = iter([Snapshot((DOWNLOAD,)), Snapshot((DOWNLOAD, replace(DOWNLOAD, id=2)))])
        client.on_subscribe = lambda n: client.events.put(
            wire(EventType.SNAPSHOT, next(snapshots), 1)
        )
        assert producer.connect()
        producer.start()
        assert state.snapshot.connection.service_connected

        client.reachable = False
        client.connected = False  # the service went
        _wait_for(lambda: not state.snapshot.connection.service_connected)
        assert state.snapshot.connection.last_error == CONNECTION_LOST
        attempts = client.connects
        _wait_for(lambda: client.connects >= attempts + 2)  # it keeps trying

        client.reachable = True  # the service is back
        _wait_for(lambda: state.snapshot.connection.service_connected)
        _wait_for(lambda: state.snapshot.download_count == 2)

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
