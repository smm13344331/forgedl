"""Tests for Forge-DL's Rich progress integration."""

from io import StringIO

import pytest
from rich.console import Console

from forgedl.cli import RichProgressHandler
from forgedl.models import ChunkStatus
from forgedl.progress import ChunkProgress, DownloadProgress


def make_handler() -> RichProgressHandler:
    """Create a RichProgressHandler with a mock console for testing."""

    console = Console(file=StringIO(), force_terminal=False)
    return RichProgressHandler(console)


class TestRichProgressHandler:
    """Tests for RichProgressHandler class."""

    def test_creates_one_task_per_download_and_updates_progress(self) -> None:
        """Verify that the first progress event creates one Rich task."""
        console = Console(file=StringIO(), force_terminal=False)
        handler = RichProgressHandler(console)
        handler.start()

        try:
            progress1 = DownloadProgress(
                download_id=1,
                url="http://example.com/file1.bin",
                filename="file1.bin",
                downloaded_bytes=100,
                total_bytes=1000,
                status="downloading",
                percentage=10.0,
                speed_bytes_per_sec=50.0,
            )

            handler.on_download_progress(progress1)

            # Verify one task was created
            assert len(handler.download_tasks) == 1
            assert 1 in handler.download_tasks

            task_id = handler.download_tasks[1]
            task = next((t for t in handler.progress.tasks if t.id == task_id), None)
            assert task is not None
            assert "ID 1" in task.description
            assert "file1.bin" in task.description
            assert task.total == 1000
            assert task.completed == 100

            # Send another update for the same download
            progress2 = DownloadProgress(
                download_id=1,
                url="http://example.com/file1.bin",
                filename="file1.bin",
                downloaded_bytes=500,
                total_bytes=1000,
                status="downloading",
                percentage=50.0,
                speed_bytes_per_sec=250.0,
            )

            handler.on_download_progress(progress2)

            # Confirm the existing task is updated rather than duplicated
            assert len(handler.download_tasks) == 1
            assert 1 in handler.download_tasks

            # Verify only one Rich task exists after the update
            assert len(handler.progress.tasks) == 1

            task = next((t for t in handler.progress.tasks if t.id == task_id), None)
            assert task is not None
            assert task.completed == 500
        finally:
            handler.finish()

    def test_unknown_total_becomes_determinate_on_completion(self) -> None:
        """Create a task with total_bytes=None and verify completion sets total."""
        console = Console(file=StringIO(), force_terminal=False)
        handler = RichProgressHandler(console)
        handler.start()

        try:
            progress = DownloadProgress(
                download_id=1,
                url="http://example.com/file1.bin",
                filename="file1.bin",
                downloaded_bytes=500,
                total_bytes=None,
                status="downloading",
                percentage=0.0,
                speed_bytes_per_sec=100.0,
            )

            handler.on_download_progress(progress)

            task_id = handler.download_tasks[1]
            task = next((t for t in handler.progress.tasks if t.id == task_id), None)
            assert task is not None
            # Initially total should be None (unknown)
            assert task.total is None
            assert task.completed == 500

            # Complete the download
            handler.on_download_complete(1)

            # Verify the final total and completed bytes equal the last reported downloaded bytes
            task = next((t for t in handler.progress.tasks if t.id == task_id), None)
            assert task is not None
            assert task.total == 500
            assert task.completed == 500
        finally:
            handler.finish()

    def test_completion_finds_task_by_id_not_list_position(self) -> None:
        """Verify completion works using the actual Rich task ID, not position."""
        console = Console(file=StringIO(), force_terminal=False)
        handler = RichProgressHandler(console)
        handler.start()

        try:
            # Create first task
            progress1 = DownloadProgress(
                download_id=1,
                url="http://example.com/file1.bin",
                filename="file1.bin",
                downloaded_bytes=100,
                total_bytes=1000,
                status="downloading",
                percentage=10.0,
                speed_bytes_per_sec=50.0,
            )
            handler.on_download_progress(progress1)
            task_id_1 = handler.download_tasks[1]

            # Create second task
            progress2 = DownloadProgress(
                download_id=2,
                url="http://example.com/file2.bin",
                filename="file2.bin",
                downloaded_bytes=200,
                total_bytes=2000,
                status="downloading",
                percentage=10.0,
                speed_bytes_per_sec=100.0,
            )
            handler.on_download_progress(progress2)
            task_id_2 = handler.download_tasks[2]

            # Verify we have two tasks
            assert len(handler.progress.tasks) == 2

            # Remove the first task from the Rich Progress instance
            handler.progress.remove_task(task_id_1)

            # Complete the second task
            handler.on_download_complete(2)

            # Verify completion worked using the actual task ID
            task = next((t for t in handler.progress.tasks if t.id == task_id_2), None)
            assert task is not None
            assert task.completed == 2000
            assert task.total == 2000
        finally:
            handler.finish()

    def test_completion_handles_missing_task(self) -> None:
        """Verify no exception is raised when completing a missing task."""
        console = Console(file=StringIO(), force_terminal=False)
        handler = RichProgressHandler(console)
        handler.start()

        try:
            progress = DownloadProgress(
                download_id=1,
                url="http://example.com/file1.bin",
                filename="file1.bin",
                downloaded_bytes=100,
                total_bytes=1000,
                status="downloading",
                percentage=10.0,
                speed_bytes_per_sec=50.0,
            )
            handler.on_download_progress(progress)
            task_id = handler.download_tasks[1]

            # Remove the task from the Rich Progress instance
            handler.progress.remove_task(task_id)

            # Call on_download_complete using the stale mapping
            # Should not raise an exception
            handler.on_download_complete(1)
        finally:
            handler.finish()

    def test_progress_handler_start_and_finish(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify start() calls Progress start() once and finish() calls stop() once."""
        console = Console(file=StringIO(), force_terminal=False)

        # Create a spy Progress class
        class ProgressSpy:
            def __init__(self, *args: object, **kwargs: object) -> None:
                self.start_count = 0
                self.stop_count = 0

            def start(self) -> None:
                self.start_count += 1

            def stop(self) -> None:
                self.stop_count += 1

            def add_task(self, *args: object, **kwargs: object) -> int:
                return 1

            def update(self, *args: object, **kwargs: object) -> None:
                pass

            def remove_task(self, *args: object, **kwargs: object) -> None:
                pass

            @property
            def tasks(self) -> list[object]:
                return []

        spy = ProgressSpy()
        monkeypatch.setattr("forgedl.cli.Progress", lambda *args, **kwargs: spy)

        handler = RichProgressHandler(console)

        # Verify start() calls the underlying Progress start() exactly once
        handler.start()
        assert spy.start_count == 1

        # Verify finish() calls its stop() exactly once
        handler.finish()
        assert spy.stop_count == 1

# ---------------------------------------------------------------------------
# Individual chunk progress tests
# ---------------------------------------------------------------------------


def make_chunk_progress(
    chunk_id: int = 1,
    start_byte: int = 0,
    end_byte: int = 100,
    downloaded_bytes: int = 0,
    status: str = "downloading",
    retries: int = 0,
    error: str | None = None,
) -> ChunkProgress:
    """Create a chunk progress snapshot for testing."""

    chunk_size = end_byte - start_byte

    percentage = (
        downloaded_bytes / chunk_size * 100
        if chunk_size > 0
        else 0.0
    )

    return ChunkProgress(
        chunk_id=chunk_id,
        start_byte=start_byte,
        end_byte=end_byte,
        downloaded_bytes=downloaded_bytes,
        status=status,
        retries=retries,
        error=error,
        percentage=percentage,
    )


def get_chunk_task(handler, download_id: int, chunk_id: int):
    """Retrieve a Rich task using its download and chunk IDs."""

    task_id = handler.chunk_tasks[(download_id, chunk_id)]

    return next(
        task
        for task in handler.progress.tasks
        if task.id == task_id
    )


def test_chunk_progress_creates_and_updates_task() -> None:
    """Verify chunk task creation and incremental progress updates."""

    handler = make_handler()
    handler.start()

    try:
        first = make_chunk_progress(downloaded_bytes=25)

        handler.on_chunk_progress(10, first)

        assert (10, 1) in handler.chunk_tasks
        assert len(handler.progress.tasks) == 1

        task_id = handler.chunk_tasks[(10, 1)]
        task = get_chunk_task(handler, 10, 1)

        assert task.total == 100
        assert task.completed == 25
        assert "DL10" in task.description
        assert "Chunk1" in task.description
        assert "0-99" in task.description
        assert "downloading" in task.description

        second = make_chunk_progress(downloaded_bytes=70)

        handler.on_chunk_progress(10, second)

        assert len(handler.progress.tasks) == 1
        assert handler.chunk_tasks[(10, 1)] == task_id
        assert task.completed == 70

    finally:
        handler.finish()


def test_pending_chunks_do_not_create_tasks() -> None:
    """Verify PENDING chunks do not create visible tasks."""

    handler = make_handler()
    handler.start()

    try:
        pending = make_chunk_progress(
            downloaded_bytes=0,
            status=ChunkStatus.PENDING.value,
        )

        handler.on_chunk_progress(10, pending)

        # No task should be created for PENDING status
        assert (10, 1) not in handler.chunk_tasks
        assert len(handler.progress.tasks) == 0

    finally:
        handler.finish()


def test_completed_chunks_are_removed() -> None:
    """Verify COMPLETED chunks are removed from display."""

    handler = make_handler()
    handler.start()

    try:
        # Start downloading
        downloading = make_chunk_progress(
            downloaded_bytes=50,
            status=ChunkStatus.DOWNLOADING.value,
        )
        handler.on_chunk_progress(10, downloading)

        assert (10, 1) in handler.chunk_tasks
        assert len(handler.progress.tasks) == 1

        # Complete the chunk
        completed = make_chunk_progress(
            downloaded_bytes=100,
            status=ChunkStatus.COMPLETED.value,
        )
        handler.on_chunk_progress(10, completed)

        # Task should be removed after COMPLETED
        assert (10, 1) not in handler.chunk_tasks
        assert len(handler.progress.tasks) == 0

    finally:
        handler.finish()


def test_verified_chunks_are_removed() -> None:
    """Verify VERIFIED chunks are removed from display."""

    handler = make_handler()
    handler.start()

    try:
        # Start downloading
        downloading = make_chunk_progress(
            downloaded_bytes=100,
            status=ChunkStatus.DOWNLOADING.value,
        )
        handler.on_chunk_progress(10, downloading)

        # Complete the chunk
        completed = make_chunk_progress(
            downloaded_bytes=100,
            status=ChunkStatus.COMPLETED.value,
        )
        handler.on_chunk_progress(10, completed)

        # Verify the chunk
        verifying = make_chunk_progress(
            downloaded_bytes=100,
            status=ChunkStatus.VERIFYING.value,
        )
        handler.on_chunk_progress(10, verifying)

        verified = make_chunk_progress(
            downloaded_bytes=100,
            status=ChunkStatus.VERIFIED.value,
        )
        handler.on_chunk_progress(10, verified)

        # Task should be removed after VERIFIED
        assert (10, 1) not in handler.chunk_tasks
        assert len(handler.progress.tasks) == 0

    finally:
        handler.finish()


def test_cancelled_chunks_are_removed() -> None:
    """Verify CANCELLED chunks are removed from display."""

    handler = make_handler()
    handler.start()

    try:
        # Start downloading
        downloading = make_chunk_progress(
            downloaded_bytes=50,
            status=ChunkStatus.DOWNLOADING.value,
        )
        handler.on_chunk_progress(10, downloading)

        # Cancel the chunk
        cancelled = make_chunk_progress(
            downloaded_bytes=50,
            status=ChunkStatus.CANCELLED.value,
        )
        handler.on_chunk_progress(10, cancelled)

        # Task should be removed after CANCELLED
        assert (10, 1) not in handler.chunk_tasks
        assert len(handler.progress.tasks) == 0

    finally:
        handler.finish()


def test_failed_chunks_remain() -> None:
    """Verify FAILED chunks remain in display for potential retry."""

    handler = make_handler()
    handler.start()

    try:
        # Start downloading
        downloading = make_chunk_progress(
            downloaded_bytes=50,
            status=ChunkStatus.DOWNLOADING.value,
        )
        handler.on_chunk_progress(10, downloading)

        # Fail the chunk
        failed = make_chunk_progress(
            downloaded_bytes=50,
            status=ChunkStatus.FAILED.value,
            error="Connection lost",
        )
        handler.on_chunk_progress(10, failed)

        # Task should remain for FAILED status (retryable)
        assert (10, 1) in handler.chunk_tasks
        assert len(handler.progress.tasks) == 1

    finally:
        handler.finish()


def test_retry_progress_can_move_backwards() -> None:
    """Verify retry resets progress and can update the same task."""

    handler = make_handler()
    handler.start()

    try:
        # Start downloading
        downloading = make_chunk_progress(
            downloaded_bytes=80,
            status=ChunkStatus.DOWNLOADING.value,
        )
        handler.on_chunk_progress(10, downloading)

        task_id = handler.chunk_tasks[(10, 1)]
        task = get_chunk_task(handler, 10, 1)
        assert task.completed == 80

        # Chunk fails
        failed = make_chunk_progress(
            downloaded_bytes=80,
            status=ChunkStatus.FAILED.value,
        )
        handler.on_chunk_progress(10, failed)

        # Retry starts from 0
        retry = make_chunk_progress(
            downloaded_bytes=0,
            status=ChunkStatus.DOWNLOADING.value,
            retries=1,
        )
        handler.on_chunk_progress(10, retry)

        # Same task should be updated
        assert handler.chunk_tasks[(10, 1)] == task_id
        task = get_chunk_task(handler, 10, 1)
        assert task.completed == 0

        # Progress continues
        progress = make_chunk_progress(
            downloaded_bytes=40,
            status=ChunkStatus.DOWNLOADING.value,
            retries=1,
        )
        handler.on_chunk_progress(10, progress)
        task = get_chunk_task(handler, 10, 1)
        assert task.completed == 40

    finally:
        handler.finish()


def test_chunk_retry_resets_progress_and_updates_description() -> None:
    """Verify retry events reset bytes and refresh status and retry count."""

    handler = make_handler()
    handler.start()

    try:
        failed = make_chunk_progress(
            downloaded_bytes=65,
            status=ChunkStatus.FAILED.value,
            error="Connection interrupted",
        )

        handler.on_chunk_progress(10, failed)

        task = get_chunk_task(handler, 10, 1)

        assert task.completed == 65
        assert "failed" in task.description

        # The next attempt starts again from zero.
        retry = make_chunk_progress(
            downloaded_bytes=0,
            status=ChunkStatus.DOWNLOADING.value,
            retries=1,
        )

        handler.on_chunk_progress(10, retry)

        assert task.completed == 0
        assert task.total == 100
        assert "downloading" in task.description
        assert "retries: 1" in task.description

        # Incremental progress resumes from the new attempt.
        update = make_chunk_progress(
            downloaded_bytes=30,
            status=ChunkStatus.DOWNLOADING.value,
            retries=1,
        )

        handler.on_chunk_progress(10, update)

        assert task.completed == 30
        # FAILED chunks remain in display, so task should still exist
        assert len(handler.progress.tasks) == 1

    finally:
        handler.finish()


def test_same_chunk_id_from_different_downloads_creates_separate_tasks() -> None:
    """Chunk IDs must be scoped to their parent download."""

    handler = make_handler()
    handler.start()

    try:
        handler.on_chunk_progress(
            10,
            make_chunk_progress(chunk_id=1, downloaded_bytes=20),
        )

        handler.on_chunk_progress(
            20,
            make_chunk_progress(chunk_id=1, downloaded_bytes=60),
        )

        assert (10, 1) in handler.chunk_tasks
        assert (20, 1) in handler.chunk_tasks

        first_id = handler.chunk_tasks[(10, 1)]
        second_id = handler.chunk_tasks[(20, 1)]

        assert first_id != second_id
        assert len(handler.progress.tasks) == 2

        first_task = get_chunk_task(handler, 10, 1)
        second_task = get_chunk_task(handler, 20, 1)

        assert first_task.completed == 20
        assert second_task.completed == 60

        assert "DL10" in first_task.description
        assert "DL20" in second_task.description

    finally:
        handler.finish()


@pytest.mark.parametrize(
    ("status", "expected_style", "downloaded_bytes"),
    [
        (ChunkStatus.PENDING, "bright_blue", 0),  # Changed from white to bright_blue
        (ChunkStatus.DOWNLOADING, "bright_green", 40),  # Changed from cyan to bright_green per requirements
        (ChunkStatus.COMPLETED, "green", 100),
        (ChunkStatus.VERIFYING, "blue", 100),
        (ChunkStatus.VERIFIED, "green", 100),
        (ChunkStatus.PAUSED, "yellow", 35),
        (ChunkStatus.CANCELLED, "grey70", 25),  # Changed from yellow to grey70 per spec
        (ChunkStatus.FAILED, "red", 45),
    ],
)
def test_chunk_status_styles_and_progress(
    status: ChunkStatus,
    expected_style: str,
    downloaded_bytes: int,
) -> None:
    """Verify every chunk status has the expected style and byte count."""

    handler = make_handler()
    handler.start()

    try:
        progress = make_chunk_progress(
            downloaded_bytes=downloaded_bytes,
            status=status.value,
        )

        handler.on_chunk_progress(10, progress)

        # PENDING, VERIFIED, CANCELLED do not create tasks
        hidden_statuses = (
            ChunkStatus.PENDING,
            ChunkStatus.COMPLETED,
            ChunkStatus.VERIFYING,
            ChunkStatus.VERIFIED,
            ChunkStatus.CANCELLED,
        )
        if status in hidden_statuses:
            assert (10, 1) not in handler.chunk_tasks
            assert len(handler.progress.tasks) == 0
        else:
            task = get_chunk_task(handler, 10, 1)

            assert f"[{expected_style}]" in task.description
            assert status.value in task.description
            assert task.total == 100
            assert task.completed == downloaded_bytes

    finally:
        handler.finish()
