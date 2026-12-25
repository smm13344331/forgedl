"""The service's telemetry of a running download in chunks (#42).

A download in chunks reports its bytes after each block any of its chunks
writes, often several within a millisecond. The speed is the bytes gained over
the last second of reports (at least 0.1 s), so reports close together never
read as a rate of gigabytes a second, and a download's first bytes after its
start already have a speed. Each report keeps the download's chunks.
"""

import pytest

from forgedl.service import telemetry as telemetry_module
from forgedl.service.telemetry import (
    SPEED_MIN_SPAN,
    SPEED_WINDOW,
    TelemetryCollector,
)


class Clock:
    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> Clock:
    clock = Clock()
    monkeypatch.setattr(telemetry_module.time, "monotonic", clock)
    return clock


def report(collector: TelemetryCollector, clock: Clock, at: float, done: int) -> float:
    """Report download 1 at ``done`` bytes, ``at`` seconds from the start;
    return the speed its telemetry then holds."""
    clock.now = 100.0 + at
    return collector.update_download(
        download_id=1, url="http://127.0.0.1:9/f.bin", output_path="f.bin",
        status="downloading", downloaded_bytes=done, total_bytes=10_000_000,
    ).speed_bytes_per_sec


def test_the_first_report_has_no_speed(clock: Clock) -> None:
    assert report(TelemetryCollector(), clock, 0.0, 0) == 0.0


def test_reports_a_microsecond_apart_are_not_a_rate(clock: Clock) -> None:
    """Four chunks write 16 KiB each within microseconds, 0.2 s after the
    download started: the speed is the bytes over the 0.2 s, not over the
    microseconds between the reports."""
    collector = TelemetryCollector()
    report(collector, clock, 0.0, 0)  # the chunks start
    speeds = [
        report(collector, clock, 0.2 + n * 1e-6, (n + 1) * 16384) for n in range(4)
    ]
    assert speeds[-1] == pytest.approx(4 * 16384 / 0.2, rel=1e-3)
    assert max(speeds) <= 4 * 16384 / 0.2


def test_the_first_bytes_have_a_speed_bounded_by_the_shortest_span(clock: Clock) -> None:
    """Bytes a few milliseconds after the start count as gained over
    SPEED_MIN_SPAN: a speed at once, never far above what arrives."""
    collector = TelemetryCollector()
    report(collector, clock, 0.0, 0)
    assert report(collector, clock, 0.003, 30_000) == pytest.approx(
        30_000 / SPEED_MIN_SPAN
    )


def test_the_speed_follows_the_last_second(clock: Clock) -> None:
    """100 kB/s for 2 s, then 500 kB/s: a second later the speed is the new
    rate alone."""
    collector = TelemetryCollector()
    done = 0
    for step in range(21):
        speed = report(collector, clock, step / 10, done)
        done += 10_000
    assert speed == pytest.approx(100_000)

    done -= 10_000
    steps = round(SPEED_WINDOW * 10)
    for step in range(1, steps + 1):
        done += 50_000
        speed = report(collector, clock, 2.0 + step / 10, done)
    assert speed == pytest.approx(500_000)


def test_bytes_that_fall_start_the_measurement_again(clock: Clock) -> None:
    """A chunk that starts its file over takes bytes off the download: the
    speed is measured from there, not held at 0 for a second."""
    collector = TelemetryCollector()
    report(collector, clock, 0.0, 0)
    report(collector, clock, 0.5, 50_000)
    assert report(collector, clock, 0.6, 10_000) == 0.0
    assert report(collector, clock, 0.7, 20_000) == pytest.approx(100_000)


def test_each_report_keeps_the_chunks(clock: Clock) -> None:
    """A report of the download after its chunks' keeps them, as they are
    now: the chunk list update_chunk keeps is carried over."""
    collector = TelemetryCollector()
    report(collector, clock, 0.0, 0)
    for chunk_id, start in ((2, 100), (1, 0)):
        collector.update_chunk(1, chunk_id, start, start + 100, 0, "downloading")
    collector.update_chunk(1, 1, 0, 100, 40, "downloading")
    report(collector, clock, 0.1, 40)
    assert [(c.id, c.downloaded_bytes) for c in collector.get(1).chunks] == [
        (1, 40), (2, 0),
    ]
    collector.update_chunk(1, 2, 100, 200, 30, "downloading")
    report(collector, clock, 0.2, 70)
    assert [(c.id, c.downloaded_bytes) for c in collector.get(1).chunks] == [
        (1, 40), (2, 30),
    ]


def test_a_stopped_download_has_no_speed(clock: Clock) -> None:
    collector = TelemetryCollector()
    report(collector, clock, 0.0, 0)
    report(collector, clock, 0.5, 50_000)
    collector.pause_download(1)
    assert collector.get(1).speed_bytes_per_sec == 0.0
    # Its next run measures from its own first report.
    assert report(collector, clock, 5.0, 60_000) == 0.0


def test_a_download_that_reports_nothing_for_a_window_has_no_speed(
    clock: Clock,
) -> None:
    """#90: a server that stops sending and holds the connection sends no
    report: a second after its last one the download has no speed, rather
    than the one its last report measured. Its next bytes start the
    measurement again (#103)."""
    collector = TelemetryCollector()
    report(collector, clock, 0.0, 0)
    assert report(collector, clock, 0.5, 50_000) == pytest.approx(100_000)
    clock.now = 100.5 + SPEED_WINDOW - 0.01
    assert collector.get(1).speed_bytes_per_sec == pytest.approx(100_000)
    clock.now = 100.5 + SPEED_WINDOW
    assert collector.get(1).speed_bytes_per_sec == 0.0
    assert report(collector, clock, 3.0, 60_000) == 0.0
    assert report(collector, clock, 3.1, 70_000) == pytest.approx(100_000)


def test_bytes_in_bursts_seconds_apart_keep_their_speed_between_them(
    clock: Clock,
) -> None:
    """#90: a server that sends 16 KiB every 2 s. Each burst is measured over
    the 2 s since the last, and the speed stays between two bursts rather than
    falling to nothing a second after each: twice the longest wait between the
    reports it spans. Once the bursts stop, it falls after that long."""
    collector = TelemetryCollector()
    report(collector, clock, 0.0, 16384)
    for burst in range(1, 6):
        at = 2.0 * burst
        assert report(collector, clock, at, (burst + 1) * 16384) == pytest.approx(8192)
        for quiet in (0.5, 1.0, 1.5, 1.99):
            clock.now = 100.0 + at + quiet
            assert collector.get(1).speed_bytes_per_sec == pytest.approx(8192)
    clock.now = 100.0 + 10.0 + 2 * 2.0 - 0.01
    assert collector.get(1).speed_bytes_per_sec == pytest.approx(8192)
    clock.now = 100.0 + 10.0 + 2 * 2.0
    assert collector.get(1).speed_bytes_per_sec == 0.0


def test_a_burst_read_in_several_reports_keeps_the_wait_before_it(
    clock: Clock,
) -> None:
    """A burst that arrives as reports over 0.3 s still counts the 2 s wait
    between bursts before it: its speed is kept until twice that wait after
    its last report, not dropped a second after it."""
    collector = TelemetryCollector()
    report(collector, clock, 0.1, 16384)  # the first burst, in one report
    for n in range(4):
        report(collector, clock, 2.1 + n * 0.1, 16384 + (n + 1) * 4096)
    clock.now = 100.0 + 2.4 + 1.5
    assert collector.get(1).speed_bytes_per_sec > 0
    clock.now = 100.0 + 2.4 + 2 * 2.0 + 0.01
    assert collector.get(1).speed_bytes_per_sec == 0.0


def _stream(collector, clock, start: float, done: int, size: int, rate: float) -> float:
    """Report ``size`` bytes more than ``done`` arriving at ``rate`` bytes a
    second from ``start``, 64 KiB a report, as a stream is read; return the
    time of the last report."""
    at = start
    for _ in range(size // 65536):
        at += 65536 / rate
        done += 65536
        report(collector, clock, at, done)
    return at


def test_a_stream_that_stalls_again_after_a_stall_has_no_speed_a_second_on(
    clock: Clock,
) -> None:
    """#103: 1 MiB, a hold of 6 s, 256 KiB in 0.1 s, then a hold of 15 s:
    ``download --watch`` showed 46.7 kB/s for 12 s of the second hold, as the
    first hold counted as a wait between bursts. The stream stalled, so a
    second after its last bytes it has no speed, as after the first."""
    collector = TelemetryCollector()
    report(collector, clock, 0.0, 0)
    held = _stream(collector, clock, 0.0, 0, 1024 * 1024, 3.2 * 1024 * 1024)
    clock.now = 100.0 + held + SPEED_WINDOW
    assert collector.get(1).speed_bytes_per_sec == 0.0  # the first hold

    last = _stream(collector, clock, held + 6.0, 1024 * 1024, 256 * 1024, 2.56e6)
    clock.now = 100.0 + last + SPEED_WINDOW - 0.01
    assert collector.get(1).speed_bytes_per_sec > 0
    clock.now = 100.0 + last + SPEED_WINDOW
    assert collector.get(1).speed_bytes_per_sec == 0.0


def test_the_speed_after_a_stall_leaves_the_stall_out(clock: Clock) -> None:
    """#103: a stream at 256 KiB/s held 4 s after 512 KiB, then going on at
    that rate: ``download --watch`` showed 3.6 kB/s rising to 50 kB/s over
    1.4 s before 262 kB/s, as the speed was measured from the last report
    before the stall. It starts again after the stall, so from the second
    report on it is the stream's rate."""
    rate = 256 * 1024
    collector = TelemetryCollector()
    report(collector, clock, 0.0, 0)
    held = _stream(collector, clock, 0.0, 0, 512 * 1024, rate)
    clock.now = 100.0 + held + SPEED_WINDOW
    assert collector.get(1).speed_bytes_per_sec == 0.0  # the stall

    at, done, speeds = held + 4.0, 512 * 1024, []
    for _ in range(8):  # two seconds of the stream
        at += 65536 / rate
        done += 65536
        speeds.append(report(collector, clock, at, done))
    assert speeds[0] == 0.0  # its first report since the stall, as a start's
    assert speeds[1:] == [pytest.approx(rate)] * 7


def test_bursts_read_in_several_reports_keep_their_speed_between_them(
    clock: Clock,
) -> None:
    """#103: a server that sends 128 KiB at 1 MiB/s every 2 s, read in two
    reports a burst: ``download --watch`` showed each burst at 1.0-1.1 MB/s,
    then 0 bytes/s a second on, as the wait after each, which lost the speed
    its two reports measured, counted as a stall. A wait that comes again is
    one between bursts: from the third burst the speed is the 128 KiB over
    the 2 s since the last, kept between two bursts. The first wait could be
    a stall, as after a stream, so the second burst still has its own."""
    rate, size, every = 1024 * 1024, 128 * 1024, 2.0
    collector = TelemetryCollector()
    report(collector, clock, 0.0, 0)
    for burst in range(6):
        last = _stream(collector, clock, every * burst, burst * size, size, rate)
        clock.now = 100.0 + last + SPEED_WINDOW
        quiet = collector.get(1).speed_bytes_per_sec
        if burst < 2:
            assert quiet == 0.0
            continue
        for wait in (0.0, 0.5, 1.0, 1.5, 1.9):
            clock.now = 100.0 + last + wait
            assert collector.get(1).speed_bytes_per_sec == pytest.approx(size / every)
    # Once they stop, it falls after twice the wait between them: from a
    # burst's last report to the next's first, 64 KiB into it.
    between = every - (size - 65536) / rate
    clock.now = 100.0 + last + 2 * between - 0.01
    assert collector.get(1).speed_bytes_per_sec == pytest.approx(size / every)
    clock.now = 100.0 + last + 2 * between
    assert collector.get(1).speed_bytes_per_sec == 0.0


def test_a_stall_after_a_stream_of_a_second_is_a_stall_again(clock: Clock) -> None:
    """Bursts are shorter than the speed window: a stream at 256 KiB/s for 2 s,
    held 4 s, three times, stalled each time, though each hold came again, so
    the speed after each hold leaves it out."""
    rate = 256 * 1024
    collector = TelemetryCollector()
    report(collector, clock, 0.0, 0)
    at, done = 0.0, 0
    for _ in range(3):
        at = _stream(collector, clock, at, done, 512 * 1024, rate) + 4.0
        done += 512 * 1024
        speeds = []
        for _ in range(2):
            at += 65536 / rate
            done += 65536
            speeds.append(report(collector, clock, at, done))
        assert speeds == [0.0, pytest.approx(rate)]
