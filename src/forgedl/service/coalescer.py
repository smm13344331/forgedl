"""Coalescing the running downloads' changes into progress updates.

A running download reports far more often than a client can use: every 64 KiB
a chunk writes is a change. :class:`ProgressCoalescer` notes which downloads
and which of their chunks changed, and once an interval (100 ms by default,
the ``progress_interval_ms`` setting) sends one ``progress`` update for each
download that changed, carrying the chunks that changed in it.

- A change after a quiet interval goes out at once; the changes that follow it
  within the interval go out together when the interval ends.
- Each download sends at most one update an interval, however many of its
  chunks change.
- Nothing changes, nothing is sent: no timer runs while no change waits.
- A download whose last update had a speed gets one more once it has been
  quiet for a speed window (the telemetry's ``SPEED_WINDOW``), and another
  each window after while that update still has one (the telemetry keeps the
  speed of bytes that come in bursts further apart). Once its bytes have
  stopped, that update carries a speed of nothing. A stall sends no report,
  so without it a client kept the last speed for as long as the stall lasted.

The coalescer keeps no numbers of its own. When it sends, it asks the service
to build each update (:meth:`DownloadService._progress_update`) from the live
telemetry, so the update carries the download as it is at that moment.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from typing import Protocol

from ..models import PROGRESS_INTERVAL_MS_DEFAULT
from .events import Progress
from .telemetry import SPEED_WINDOW

# Builds a download's update from the ids of its chunks that changed and the
# time it is sampled, or None when the download has nothing to show.
Build = Callable[[int, frozenset[int], float], Progress | None]


class Handle(Protocol):
    def cancel(self) -> None: ...


# Runs a callback after a delay in seconds; returns a handle that cancels it.
Schedule = Callable[[float, Callable[[], None]], Handle]


class ProgressCoalescer:
    """Sends one ``progress`` update per changed download per interval.

    Everything runs on the service's event loop: a change marked from another
    thread is handed to it.

    :param build: Builds one download's update when it is sent.
    :param publish: Sends one update to the subscribers.
    :param interval: Seconds between two updates of a download.
    :param quiet: Seconds after an update with a speed that a download which
        changed no more gets its next one, so a stalled download's speed falls
        to nothing once the telemetry drops it.
    :param clock: The time in seconds; the event loop's clock by default.
    :param schedule: Runs a callback after a delay; the event loop's
        ``call_later`` by default. A test gives a clock and a schedule of its
        own, so it needs no loop and waits for nothing.
    """

    def __init__(
        self,
        build: Build,
        publish: Callable[[Progress], None],
        interval: float = PROGRESS_INTERVAL_MS_DEFAULT / 1000,
        *,
        quiet: float = SPEED_WINDOW,
        clock: Callable[[], float] | None = None,
        schedule: Schedule | None = None,
    ) -> None:
        self._build = build
        self._publish = publish
        self.interval = interval
        self.quiet = quiet
        self._clock = clock
        self._schedule = schedule
        self._loop: asyncio.AbstractEventLoop | None = None
        # The downloads that changed since the last send, each with the ids
        # of its chunks that changed.
        self._pending: dict[int, set[int]] = {}
        self._timer: Handle | None = None
        self._last_sent: float | None = None
        # The downloads whose last update had a speed, each with the timer of
        # the update it gets once it has been quiet.
        self._quiet_timers: dict[int, Handle] = {}

    @property
    def pending(self) -> int:
        """How many downloads have changes waiting to be sent."""
        return len(self._pending)

    def mark(self, download_id: int, chunk_id: int | None = None) -> None:
        """Note that a download changed, or one of its chunks."""
        if not self._on_loop():
            if self._loop is not None:
                self._loop.call_soon_threadsafe(self.mark, download_id, chunk_id)
            return  # no loop yet: the snapshot shows the live numbers
        chunks = self._pending.setdefault(download_id, set())
        if chunk_id is not None:
            chunks.add(chunk_id)
        if self._timer is None:
            self._arm()

    def discard(self, download_id: int) -> None:
        """Drop a download's waiting changes: an event that carries its whole
        record (``completed``, ``paused``, ``removed`` ...) holds them."""
        if not self._on_loop():
            if self._loop is not None:
                self._loop.call_soon_threadsafe(self.discard, download_id)
            return
        self._pending.pop(download_id, None)
        self._end_quiet(download_id)
        if not self._pending and self._timer is not None:
            self._timer.cancel()
            self._timer = None

    def close(self) -> None:
        """Stop the timers and drop every waiting change."""
        self._pending.clear()
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None
        for download_id in list(self._quiet_timers):
            self._end_quiet(download_id)

    # -- the timer -------------------------------------------------------------
    def _next_due(self, now: float) -> float:
        """The earliest time the next update may go: an interval after the
        last, or now after a quiet interval."""
        if self._last_sent is None:
            return now
        return max(now, self._last_sent + self.interval)

    def _arm(self) -> None:
        now = self._now()
        self._timer = self._call_later(self._next_due(now) - now, self._fire)

    def _fire(self) -> None:
        self._timer = None
        now = self._now()
        due = self._next_due(now)
        if due > now:
            # Woken early: an update an interval is the most a download sends.
            self._timer = self._call_later(due - now, self._fire)
            return
        self._send(now)

    def _send(self, now: float) -> None:
        pending, self._pending = self._pending, {}
        if not pending:
            return
        self._last_sent = now
        for download_id, chunk_ids in pending.items():
            update = self._build(download_id, frozenset(chunk_ids), now)
            if update is not None:
                self._publish(update)
            # Each update with a speed puts off the quiet one.
            self._end_quiet(download_id)
            if update is not None and update.speed_bytes_per_sec > 0:
                self._quiet_timers[download_id] = self._call_later(
                    self.quiet, lambda d=download_id: self._quieted(d)
                )

    def _quieted(self, download_id: int) -> None:
        """A download sent no change for ``quiet`` seconds after an update with
        a speed: its next update shows the speed it has now."""
        self._quiet_timers.pop(download_id, None)
        self.mark(download_id)

    def _end_quiet(self, download_id: int) -> None:
        timer = self._quiet_timers.pop(download_id, None)
        if timer is not None:
            timer.cancel()

    # -- the clock and the loop --------------------------------------------------
    def _on_loop(self) -> bool:
        """Whether this call may go on here: with a schedule of its own (a
        test), always; else on the service's loop, taken on first use."""
        if self._schedule is not None:
            return True
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if self._loop is None:
            self._loop = running
        return running is not None and running is self._loop

    def _now(self) -> float:
        if self._clock is not None:
            return self._clock()
        if self._loop is not None:
            return self._loop.time()  # the clock its call_later keeps
        return time.monotonic()

    def _call_later(self, delay: float, callback: Callable[[], None]) -> Handle:
        if self._schedule is not None:
            return self._schedule(delay, callback)
        return self._loop.call_later(delay, callback)


__all__ = ["ProgressCoalescer"]
