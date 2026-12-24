"""Tests for Forge-DL progress tracking."""

import time
from dataclasses import FrozenInstanceError

import pytest

from forgedl.progress import (
    ChunkProgress,
    DownloadProgress,
    ProgressCallbacks,
    ProgressTracker,
)


class TestDownloadProgress:
    """Tests for DownloadProgress snapshot."""

    def test_snapshot_construction(self) -> None:
        """Test creating a valid download progress snapshot."""
        progress = DownloadProgress(
            download_id=1,
            url="https://example.com/file.bin",
            filename="file.bin",
            downloaded_bytes=1024,
            total_bytes=4096,
            status="downloading",
            percentage=25.0,
            speed_bytes_per_sec=1024.0,
        )
        assert progress.download_id == 1
        assert progress.url == "https://example.com/file.bin"
        assert progress.filename == "file.bin"
        assert progress.downloaded_bytes == 1024
        assert progress.total_bytes == 4096
        assert progress.status == "downloading"
        assert progress.percentage == 25.0
        assert progress.speed_bytes_per_sec == 1024.0

    def test_snapshot_immutability(self) -> None:
        """Test that DownloadProgress is immutable."""
        progress = DownloadProgress(
            download_id=1,
            url="https://example.com/file.bin",
            filename="file.bin",
            downloaded_bytes=1024,
            total_bytes=4096,
            status="downloading",
            percentage=25.0,
            speed_bytes_per_sec=1024.0,
        )
        with pytest.raises(FrozenInstanceError):
            progress.downloaded_bytes = 2048

    def test_percentage_calculation(self) -> None:
        """Test percentage calculation in tracker."""
        callbacks = ProgressCallbacks()
        tracker = ProgressTracker(callbacks)

        received_progress = []

        def capture(progress: DownloadProgress) -> None:
            received_progress.append(progress)

        callbacks._on_download_progress = capture

        tracker.update_download(
            download_id=1,
            url="https://example.com/file.bin",
            filename="file.bin",
            downloaded_bytes=256,
            total_bytes=1024,
            status="downloading",
        )

        assert len(received_progress) == 1
        assert received_progress[0].percentage == 25.0

    def test_unknown_total_size(self) -> None:
        """Test handling of unknown total size."""
        callbacks = ProgressCallbacks()
        tracker = ProgressTracker(callbacks)

        received_progress = []

        def capture(progress: DownloadProgress) -> None:
            received_progress.append(progress)

        callbacks._on_download_progress = capture

        tracker.update_download(
            download_id=1,
            url="https://example.com/file.bin",
            filename="file.bin",
            downloaded_bytes=1024,
            total_bytes=None,
            status="downloading",
        )

        assert len(received_progress) == 1
        assert received_progress[0].percentage == 0.0
        assert received_progress[0].total_bytes is None

    def test_zero_byte_file(self) -> None:
        """Test handling of zero-byte files."""
        callbacks = ProgressCallbacks()
        tracker = ProgressTracker(callbacks)

        received_progress = []

        def capture(progress: DownloadProgress) -> None:
            received_progress.append(progress)

        callbacks._on_download_progress = capture

        tracker.update_download(
            download_id=1,
            url="https://example.com/empty.bin",
            filename="empty.bin",
            downloaded_bytes=0,
            total_bytes=0,
            status="completed",
        )

        assert len(received_progress) == 1
        assert received_progress[0].percentage == 0.0


class TestChunkProgress:
    """Tests for ChunkProgress snapshot."""

    def test_snapshot_construction(self) -> None:
        """Test creating a valid chunk progress snapshot."""
        progress = ChunkProgress(
            chunk_id=1,
            start_byte=0,
            end_byte=1024,
            downloaded_bytes=512,
            status="downloading",
            retries=0,
            error=None,
            percentage=50.0,
        )
        assert progress.chunk_id == 1
        assert progress.start_byte == 0
        assert progress.end_byte == 1024
        assert progress.downloaded_bytes == 512
        assert progress.status == "downloading"
        assert progress.retries == 0
        assert progress.error is None
        assert progress.percentage == 50.0

    def test_snapshot_immutability(self) -> None:
        """Test that ChunkProgress is immutable."""
        progress = ChunkProgress(
            chunk_id=1,
            start_byte=0,
            end_byte=1024,
            downloaded_bytes=512,
            status="downloading",
            retries=0,
            error=None,
            percentage=50.0,
        )
        with pytest.raises(FrozenInstanceError):
            progress.downloaded_bytes = 256

    def test_percentage_calculation(self) -> None:
        """Test percentage calculation for chunks."""
        progress = ChunkProgress(
            chunk_id=1,
            start_byte=100,
            end_byte=200,
            downloaded_bytes=50,
            status="downloading",
            retries=0,
            error=None,
            percentage=50.0,
        )
        assert progress.percentage == 50.0

    def test_zero_size_chunk(self) -> None:
        """Test handling of zero-size chunks."""
        progress = ChunkProgress(
            chunk_id=1,
            start_byte=0,
            end_byte=0,
            downloaded_bytes=0,
            status="completed",
            retries=0,
            error=None,
            percentage=0.0,
        )
        assert progress.percentage == 0.0


class TestProgressTracker:
    """Tests for ProgressTracker."""

    def test_independent_download_identities(self) -> None:
        """Test that downloads don't mix progress."""
        callbacks = ProgressCallbacks()
        tracker = ProgressTracker(callbacks)

        received = []

        def capture(progress: DownloadProgress) -> None:
            received.append(progress)

        callbacks._on_download_progress = capture

        tracker.update_download(
            download_id=1,
            url="https://example.com/file1.bin",
            filename="file1.bin",
            downloaded_bytes=100,
            total_bytes=200,
            status="downloading",
        )

        tracker.update_download(
            download_id=2,
            url="https://example.com/file2.bin",
            filename="file2.bin",
            downloaded_bytes=50,
            total_bytes=100,
            status="downloading",
        )

        assert len(received) == 2
        assert received[0].download_id == 1
        assert received[1].download_id == 2

    def test_interleaved_updates(self) -> None:
        """Test interleaved download and chunk updates."""
        callbacks = ProgressCallbacks()
        tracker = ProgressTracker(callbacks)

        download_progress = []
        chunk_progress = []

        def capture_download(progress: DownloadProgress) -> None:
            download_progress.append(progress)

        def capture_chunk(download_id: int, progress: ChunkProgress) -> None:
            chunk_progress.append((download_id, progress))

        callbacks._on_download_progress = capture_download
        callbacks._on_chunk_progress = capture_chunk

        tracker.update_download(
            download_id=1,
            url="https://example.com/file.bin",
            filename="file.bin",
            downloaded_bytes=100,
            total_bytes=1000,
            status="downloading",
        )

        tracker.update_chunk(
            download_id=1,
            chunk_id=1,
            start_byte=0,
            end_byte=500,
            downloaded_bytes=100,
            status="downloading",
            retries=0,
            error=None,
        )

        tracker.update_download(
            download_id=1,
            url="https://example.com/file.bin",
            filename="file.bin",
            downloaded_bytes=200,
            total_bytes=1000,
            status="downloading",
        )

        tracker.update_chunk(
            download_id=1,
            chunk_id=1,
            start_byte=0,
            end_byte=500,
            downloaded_bytes=200,
            status="completed",
            retries=0,
            error=None,
        )

        assert len(download_progress) == 2
        assert len(chunk_progress) == 2

    def test_speed_calculation(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Test speed calculation using time control."""
        callbacks = ProgressCallbacks()
        tracker = ProgressTracker(callbacks)

        received_progress = []

        def capture(progress: DownloadProgress) -> None:
            received_progress.append(progress)

        callbacks._on_download_progress = capture

        # Mock time to control speed calculation
        monkeypatch.setattr(time, "monotonic", lambda: 0.0)

        tracker.update_download(
            download_id=1,
            url="https://example.com/file.bin",
            filename="file.bin",
            downloaded_bytes=100,
            total_bytes=1000,
            status="downloading",
        )

        # Move time forward
        monkeypatch.setattr(time, "monotonic", lambda: 1.0)

        tracker.update_download(
            download_id=1,
            url="https://example.com/file.bin",
            filename="file.bin",
            downloaded_bytes=200,
            total_bytes=1000,
            status="downloading",
        )

        assert len(received_progress) == 2
        # The speed is the rate between two measurements, not an average since
        # the first one. The first update has nothing to compare with -> 0.
        assert received_progress[0].speed_bytes_per_sec == 0.0
        # Between t=0 and t=1 the download grew from 100 to 200 bytes:
        # (200 - 100) / 1 = 100 bytes/s.
        assert received_progress[1].speed_bytes_per_sec == 100.0

    def test_completion_callback(self) -> None:
        """Test completion callback dispatch."""
        completed_ids = []

        def on_complete(download_id: int) -> None:
            completed_ids.append(download_id)

        callbacks = ProgressCallbacks(on_download_complete=on_complete)
        tracker = ProgressTracker(callbacks)

        tracker.complete(1)
        tracker.complete(2)

        assert completed_ids == [1, 2]

    def test_error_callback(self) -> None:
        """Test error callback dispatch."""
        errors = []

        def on_error(download_id: int, error: str) -> None:
            errors.append((download_id, error))

        callbacks = ProgressCallbacks(on_download_error=on_error)
        tracker = ProgressTracker(callbacks)

        tracker.error(1, "Connection failed")
        tracker.error(2, "Timeout")

        assert errors == [(1, "Connection failed"), (2, "Timeout")]

    def test_callback_exceptions_not_propagated(self) -> None:
        """Test that callback exceptions don't propagate."""
        def failing_callback(progress: DownloadProgress) -> None:
            raise RuntimeError("Callback failed")

        callbacks = ProgressCallbacks(on_download_progress=failing_callback)
        tracker = ProgressTracker(callbacks)

        # Should not raise
        tracker.update_download(
            download_id=1,
            url="https://example.com/file.bin",
            filename="file.bin",
            downloaded_bytes=100,
            total_bytes=1000,
            status="downloading",
        )

    def test_invalid_progress_values(self) -> None:
        """Test validation of invalid progress values."""
        with pytest.raises(ValueError):
            DownloadProgress(
                download_id=1,
                url="https://example.com/file.bin",
                filename="file.bin",
                downloaded_bytes=-1,
                total_bytes=1000,
                status="downloading",
                percentage=0.0,
                speed_bytes_per_sec=0.0,
            )

        with pytest.raises(ValueError):
            DownloadProgress(
                download_id=1,
                url="https://example.com/file.bin",
                filename="file.bin",
                downloaded_bytes=101,
                total_bytes=100,
                status="downloading",
                percentage=0.0,
                speed_bytes_per_sec=0.0,
            )

        with pytest.raises(ValueError):
            ChunkProgress(
                chunk_id=1,
                start_byte=100,
                end_byte=50,
                downloaded_bytes=0,
                status="pending",
                retries=0,
                error=None,
                percentage=0.0,
            )

        with pytest.raises(ValueError):
            ChunkProgress(
                chunk_id=1,
                start_byte=0,
                end_byte=100,
                downloaded_bytes=200,
                status="downloading",
                retries=0,
                error=None,
                percentage=0.0,
            )


class TestProgressCallbacks:
    """Tests for ProgressCallbacks."""

    def test_none_callbacks(self) -> None:
        """Test ProgressCallbacks with no callbacks."""
        callbacks = ProgressCallbacks()
        # Should not raise
        callbacks.on_download_progress(
            DownloadProgress(
                download_id=1,
                url="https://example.com/file.bin",
                filename="file.bin",
                downloaded_bytes=100,
                total_bytes=1000,
                status="downloading",
                percentage=10.0,
                speed_bytes_per_sec=100.0,
            )
        )
        callbacks.on_download_complete(1)
        callbacks.on_download_error(1, "error")
        callbacks.on_chunk_progress(1, ChunkProgress(
            chunk_id=1,
            start_byte=0,
            end_byte=100,
            downloaded_bytes=50,
            status="downloading",
            retries=0,
            error=None,
            percentage=50.0,
        ))

    def test_callback_with_all_handlers(self) -> None:
        """Test ProgressCallbacks with all handlers."""
        events = []

        def on_download_progress(progress: DownloadProgress) -> None:
            events.append(("download_progress", progress.download_id))

        def on_download_complete(download_id: int) -> None:
            events.append(("download_complete", download_id))

        def on_download_error(download_id: int, error: str) -> None:
            events.append(("download_error", download_id, error))

        def on_chunk_progress(download_id: int, progress: ChunkProgress) -> None:
            events.append(("chunk_progress", download_id, progress.chunk_id))

        callbacks = ProgressCallbacks(
            on_download_progress=on_download_progress,
            on_download_complete=on_download_complete,
            on_download_error=on_download_error,
            on_chunk_progress=on_chunk_progress,
        )

        callbacks.on_download_progress(
            DownloadProgress(
                download_id=1,
                url="https://example.com/file.bin",
                filename="file.bin",
                downloaded_bytes=100,
                total_bytes=1000,
                status="downloading",
                percentage=10.0,
                speed_bytes_per_sec=100.0,
            )
        )
        callbacks.on_download_complete(1)
        callbacks.on_download_error(1, "test error")
        callbacks.on_chunk_progress(1, ChunkProgress(
            chunk_id=1,
            start_byte=0,
            end_byte=100,
            downloaded_bytes=50,
            status="downloading",
            retries=0,
            error=None,
            percentage=50.0,
        ))

        assert ("download_progress", 1) in events
        assert ("download_complete", 1) in events
        assert ("download_error", 1, "test error") in events
        assert ("chunk_progress", 1, 1) in events
