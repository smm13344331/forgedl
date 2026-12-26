"""Tests for Forge-DL data models."""

from pathlib import Path

import pytest

from forgedl.models import Chunk, ChunkStatus, Download, DownloadConfig, DownloadStatus

# Test Download model

def test_download_defaults() -> None:
    """Test Download with default values."""
    download = Download(
        id=1,
        url="https://example.com/file.zip",
        output_path=Path("file.zip"),
        total_bytes=None,
    )

    assert download.downloaded_bytes == 0
    assert download.total_downloaded_bytes == 0
    assert download.status == DownloadStatus.PENDING
    assert download.error is None
    assert download.etag is None
    assert download.last_modified is None
    assert download.chunks == []


def test_download_with_chunks() -> None:
    """Test Download with chunks."""
    download = Download(
        id=1,
        url="https://example.com/file.zip",
        output_path=Path("file.zip"),
        total_bytes=1000,
    )
    
    chunk1 = Chunk(id=1, download_id=1, start_byte=0, end_byte=500)
    chunk2 = Chunk(id=2, download_id=1, start_byte=500, end_byte=1000)
    
    download.add_chunk(chunk1)
    download.add_chunk(chunk2)
    
    assert len(download.chunks) == 2
    assert download.downloaded_bytes == 0


def test_download_progress_zero_total() -> None:
    """Test Download progress when total_bytes is 0."""
    download = Download(
        id=1,
        url="https://example.com/file.zip",
        output_path=Path("file.zip"),
        total_bytes=0,
    )
    
    assert download.progress == 0.0


def test_download_progress_with_chunks() -> None:
    """Test Download progress calculation with chunks."""
    download = Download(
        id=1,
        url="https://example.com/file.zip",
        output_path=Path("file.zip"),
        total_bytes=1000,
    )
    
    chunk1 = Chunk(id=1, download_id=1, start_byte=0, end_byte=500, downloaded_bytes=250)
    chunk2 = Chunk(id=2, download_id=1, start_byte=500, end_byte=1000, downloaded_bytes=500)
    
    download.add_chunk(chunk1)
    download.add_chunk(chunk2)
    
    assert download.downloaded_bytes == 750
    assert download.progress == 75.0


def test_download_chunk_ownership() -> None:
    """Test that chunks must belong to the download."""
    download = Download(
        id=1,
        url="https://example.com/file.zip",
        output_path=Path("file.zip"),
        total_bytes=1000,
    )
    
    chunk = Chunk(id=1, download_id=2, start_byte=0, end_byte=500)
    
    with pytest.raises(ValueError, match="Chunk download_id 2 does not match download id 1"):
        download.add_chunk(chunk)


def test_download_duplicate_chunk_id() -> None:
    """Test that duplicate chunk IDs are rejected."""
    download = Download(
        id=1,
        url="https://example.com/file.zip",
        output_path=Path("file.zip"),
        total_bytes=1000,
    )
    
    chunk1 = Chunk(id=1, download_id=1, start_byte=0, end_byte=500)
    chunk2 = Chunk(id=1, download_id=1, start_byte=500, end_byte=1000)
    
    download.add_chunk(chunk1)
    
    with pytest.raises(ValueError, match="Chunk with id 1 already exists"):
        download.add_chunk(chunk2)


def test_download_overlapping_chunks() -> None:
    """Test that overlapping chunk ranges are rejected."""
    download = Download(
        id=1,
        url="https://example.com/file.zip",
        output_path=Path("file.zip"),
        total_bytes=1000,
    )
    
    chunk1 = Chunk(id=1, download_id=1, start_byte=0, end_byte=600)
    chunk2 = Chunk(id=2, download_id=1, start_byte=500, end_byte=1000)
    
    download.add_chunk(chunk1)
    
    with pytest.raises(ValueError, match="Chunk ranges overlap with existing chunks"):
        download.add_chunk(chunk2)


def test_download_chunk_exceeds_file_size() -> None:
    """Test that chunk ranges exceeding file size are rejected."""
    download = Download(
        id=1,
        url="https://example.com/file.zip",
        output_path=Path("file.zip"),
        total_bytes=1000,
    )
    
    chunk = Chunk(id=1, download_id=1, start_byte=500, end_byte=1500)
    
    with pytest.raises(ValueError, match="Chunk end_byte 1500 exceeds file size 1000"):
        download.add_chunk(chunk)


def test_download_all_chunks_verified() -> None:
    """Test that all chunks verified returns True when all chunks are verified."""
    download = Download(
        id=1,
        url="https://example.com/file.zip",
        output_path=Path("file.zip"),
        total_bytes=1000,
    )
    
    chunk1 = Chunk(id=1, download_id=1, start_byte=0, end_byte=500, status=ChunkStatus.VERIFIED)
    chunk2 = Chunk(id=2, download_id=1, start_byte=500, end_byte=1000, status=ChunkStatus.VERIFIED)
    
    download.add_chunk(chunk1)
    download.add_chunk(chunk2)
    
    assert download.all_chunks_completed() is True
    assert download.all_chunks_verified() is True


def test_download_all_chunks_verified_with_cancelled() -> None:
    """Test that all chunks verified ignores cancelled chunks."""
    download = Download(
        id=1,
        url="https://example.com/file.zip",
        output_path=Path("file.zip"),
        total_bytes=1000,
    )
    
    chunk1 = Chunk(id=1, download_id=1, start_byte=0, end_byte=500, status=ChunkStatus.VERIFIED)
    chunk2 = Chunk(id=2, download_id=1, start_byte=500, end_byte=1000, status=ChunkStatus.CANCELLED)
    
    download.add_chunk(chunk1)
    download.add_chunk(chunk2)
    
    assert download.all_chunks_completed() is True


def test_download_all_chunks_verified_false() -> None:
    """Test that all chunks verified returns False when not all chunks are verified."""
    download = Download(
        id=1,
        url="https://example.com/file.zip",
        output_path=Path("file.zip"),
        total_bytes=1000,
    )
    
    chunk1 = Chunk(id=1, download_id=1, start_byte=0, end_byte=500, status=ChunkStatus.VERIFIED)
    chunk2 = Chunk(id=2, download_id=1, start_byte=500, end_byte=1000, status=ChunkStatus.COMPLETED)
    
    download.add_chunk(chunk1)
    download.add_chunk(chunk2)
    
    assert download.all_chunks_completed() is False


def test_download_transitions_valid() -> None:
    """Test valid Download status transitions."""
    download = Download(
        id=1,
        url="https://example.com/file.zip",
        output_path=Path("file.zip"),
        total_bytes=1000,
    )
    
    # PENDING -> DOWNLOADING
    assert download.can_transition_to(DownloadStatus.DOWNLOADING)
    download.transition(DownloadStatus.DOWNLOADING)
    assert download.status == DownloadStatus.DOWNLOADING
    
    # DOWNLOADING -> COMPLETED
    assert download.can_transition_to(DownloadStatus.COMPLETED)
    download.transition(DownloadStatus.COMPLETED)
    assert download.status == DownloadStatus.COMPLETED
    
    # COMPLETED -> VERIFYING
    assert download.can_transition_to(DownloadStatus.VERIFYING)
    download.transition(DownloadStatus.VERIFYING)
    assert download.status == DownloadStatus.VERIFYING
    
    # VERIFYING -> VERIFIED
    assert download.can_transition_to(DownloadStatus.VERIFIED)
    download.transition(DownloadStatus.VERIFIED)
    assert download.status == DownloadStatus.VERIFIED


def test_download_transitions_invalid() -> None:
    """Test invalid Download status transitions."""
    download = Download(
        id=1,
        url="https://example.com/file.zip",
        output_path=Path("file.zip"),
        total_bytes=1000,
    )
    
    # PENDING -> COMPLETED (invalid)
    assert not download.can_transition_to(DownloadStatus.COMPLETED)
    with pytest.raises(ValueError, match="Invalid transition from pending to completed"):
        download.transition(DownloadStatus.COMPLETED)
    
    # VERIFIED -> DOWNLOADING (invalid)
    download.transition(DownloadStatus.DOWNLOADING)
    download.transition(DownloadStatus.COMPLETED)
    download.transition(DownloadStatus.VERIFYING)
    download.transition(DownloadStatus.VERIFIED)
    
    assert not download.can_transition_to(DownloadStatus.DOWNLOADING)
    with pytest.raises(ValueError, match="Invalid transition from verified to downloading"):
        download.transition(DownloadStatus.DOWNLOADING)


def test_download_cancellation() -> None:
    """Test Download cancellation transitions."""
    download = Download(
        id=1,
        url="https://example.com/file.zip",
        output_path=Path("file.zip"),
        total_bytes=1000,
    )
    
    # PENDING -> CANCELLED
    assert download.can_transition_to(DownloadStatus.CANCELLED)
    download.transition(DownloadStatus.CANCELLED)
    assert download.status == DownloadStatus.CANCELLED
    
    # Cannot cancel already cancelled
    assert not download.can_transition_to(DownloadStatus.CANCELLED)


def test_download_retry_from_failed() -> None:
    """Test Download cannot directly retry from failed state."""
    download = Download(
        id=1,
        url="https://example.com/file.zip",
        output_path=Path("file.zip"),
        total_bytes=1000,
        status=DownloadStatus.FAILED,
    )
    
    # FAILED -> PENDING is not allowed for Downloads (only for Chunks)
    assert not download.can_transition_to(DownloadStatus.PENDING)


# Test Chunk model

def test_chunk_defaults() -> None:
    """Test Chunk with default values."""
    chunk = Chunk(id=1, download_id=1, start_byte=0, end_byte=100)

    assert chunk.downloaded_bytes == 0
    assert chunk.status == ChunkStatus.PENDING
    assert chunk.error is None
    assert chunk.retries == 0
    assert chunk.checksum is None


def test_chunk_invalid_start_byte() -> None:
    """Test Chunk with invalid start_byte."""
    with pytest.raises(ValueError, match="start_byte must be non-negative"):
        Chunk(id=1, download_id=1, start_byte=-1, end_byte=100)


def test_chunk_invalid_end_byte() -> None:
    """Test Chunk with invalid end_byte."""
    with pytest.raises(ValueError, match="end_byte must be greater than start_byte"):
        Chunk(id=1, download_id=1, start_byte=100, end_byte=100)


def test_chunk_invalid_downloaded_bytes() -> None:
    """Test Chunk with invalid downloaded_bytes."""
    with pytest.raises(ValueError, match="downloaded_bytes must be non-negative"):
        Chunk(id=1, download_id=1, start_byte=0, end_byte=100, downloaded_bytes=-1)


def test_chunk_downloaded_bytes_exceeds_chunk_size() -> None:
    """Test Chunk where downloaded_bytes exceeds chunk size."""
    with pytest.raises(ValueError, match="downloaded_bytes cannot exceed chunk size"):
        Chunk(id=1, download_id=1, start_byte=0, end_byte=100, downloaded_bytes=101)


def test_chunk_progress() -> None:
    """Test Chunk progress calculation."""
    chunk = Chunk(id=1, download_id=1, start_byte=0, end_byte=100, downloaded_bytes=50)

    assert chunk.chunk_size == 100
    assert chunk.progress == 50.0


def test_chunk_progress_zero_size() -> None:
    """Test Chunk progress with zero chunk size."""
    chunk = Chunk(id=1, download_id=1, start_byte=0, end_byte=0)

    assert chunk.chunk_size == 0
    assert chunk.progress == 0.0


def test_chunk_transitions_valid() -> None:
    """Test valid Chunk status transitions."""
    chunk = Chunk(id=1, download_id=1, start_byte=0, end_byte=100)
    
    # PENDING -> DOWNLOADING
    assert chunk.can_transition_to(ChunkStatus.DOWNLOADING)
    chunk.transition(ChunkStatus.DOWNLOADING)
    assert chunk.status == ChunkStatus.DOWNLOADING
    
    # DOWNLOADING -> COMPLETED
    assert chunk.can_transition_to(ChunkStatus.COMPLETED)
    chunk.transition(ChunkStatus.COMPLETED)
    assert chunk.status == ChunkStatus.COMPLETED
    
    # COMPLETED -> VERIFYING
    assert chunk.can_transition_to(ChunkStatus.VERIFYING)
    chunk.transition(ChunkStatus.VERIFYING)
    assert chunk.status == ChunkStatus.VERIFYING
    
    # VERIFYING -> VERIFIED
    assert chunk.can_transition_to(ChunkStatus.VERIFIED)
    chunk.transition(ChunkStatus.VERIFIED)
    assert chunk.status == ChunkStatus.VERIFIED


def test_chunk_transitions_invalid() -> None:
    """Test invalid Chunk status transitions."""
    chunk = Chunk(id=1, download_id=1, start_byte=0, end_byte=100)
    
    # PENDING -> COMPLETED (invalid)
    assert not chunk.can_transition_to(ChunkStatus.COMPLETED)
    with pytest.raises(ValueError, match="Invalid transition from pending to completed"):
        chunk.transition(ChunkStatus.COMPLETED)
    
    # VERIFIED -> DOWNLOADING (invalid)
    chunk.transition(ChunkStatus.DOWNLOADING)
    chunk.transition(ChunkStatus.COMPLETED)
    chunk.transition(ChunkStatus.VERIFYING)
    chunk.transition(ChunkStatus.VERIFIED)
    
    assert not chunk.can_transition_to(ChunkStatus.DOWNLOADING)
    with pytest.raises(ValueError, match="Invalid transition from verified to downloading"):
        chunk.transition(ChunkStatus.DOWNLOADING)


def test_chunk_cancellation() -> None:
    """Test Chunk cancellation transitions."""
    chunk = Chunk(id=1, download_id=1, start_byte=0, end_byte=100)
    
    # PENDING -> CANCELLED
    assert chunk.can_transition_to(ChunkStatus.CANCELLED)
    chunk.transition(ChunkStatus.CANCELLED)
    assert chunk.status == ChunkStatus.CANCELLED
    
    # Cannot cancel already cancelled
    assert not chunk.can_transition_to(ChunkStatus.CANCELLED)


def test_chunk_retry_from_failed() -> None:
    """Test Chunk retry from failed state."""
    chunk = Chunk(id=1, download_id=1, start_byte=0, end_byte=100, status=ChunkStatus.FAILED)
    
    # FAILED -> PENDING
    assert chunk.can_transition_to(ChunkStatus.PENDING)
    chunk.transition(ChunkStatus.PENDING)
    assert chunk.status == ChunkStatus.PENDING


# Test DownloadConfig

def test_download_config_defaults() -> None:
    """Test DownloadConfig with default values."""
    config = DownloadConfig()

    assert config.chunk_size == 4 * 1024 * 1024
    assert config.min_file_size == 1 * 1024 * 1024
    assert config.min_chunk_size == 1 * 1024 * 1024
    assert config.max_concurrent_files == 4
    assert config.max_concurrent_chunks_per_file == 4
    assert config.max_http_requests == 8
    assert config.timeout == 30
    assert config.retry_attempts == 3
    assert config.retry_backoff_base == 1.5
    assert config.retry_backoff_max == 30.0
    assert config.max_redirects == 5
    assert config.bandwidth_limit is None


def test_download_config_invalid_chunk_size() -> None:
    """Test DownloadConfig with invalid chunk_size."""
    with pytest.raises(ValueError, match="chunk_size must be positive"):
        DownloadConfig(chunk_size=0)


def test_download_config_invalid_min_file_size() -> None:
    """Test DownloadConfig with invalid min_file_size."""
    with pytest.raises(ValueError, match="min_file_size must be positive"):
        DownloadConfig(min_file_size=0)


def test_download_config_invalid_min_chunk_size() -> None:
    """Test DownloadConfig with invalid min_chunk_size."""
    with pytest.raises(ValueError, match="min_chunk_size must be positive"):
        DownloadConfig(min_chunk_size=0)


def test_download_config_chunk_size_less_than_min() -> None:
    """Test DownloadConfig where chunk_size is less than min_chunk_size."""
    with pytest.raises(ValueError, match="chunk_size must be >= min_chunk_size"):
        DownloadConfig(chunk_size=1024, min_chunk_size=2048)


def test_download_config_min_file_size_less_than_min_chunk_size() -> None:
    """Test DownloadConfig where min_file_size is less than min_chunk_size."""
    with pytest.raises(ValueError, match="min_file_size must be >= min_chunk_size"):
        DownloadConfig(min_file_size=1024, min_chunk_size=2048)


def test_download_config_invalid_bandwidth_limit() -> None:
    """Test DownloadConfig with invalid bandwidth_limit."""
    with pytest.raises(ValueError, match="bandwidth_limit must be positive or None"):
        DownloadConfig(bandwidth_limit=0)


def test_download_config_bandwidth_limit_none() -> None:
    """Test DownloadConfig with bandwidth_limit set to None."""
    config = DownloadConfig(bandwidth_limit=None)
    assert config.bandwidth_limit is None


def test_download_config_invalid_max_concurrent_files() -> None:
    """Test DownloadConfig with invalid max_concurrent_files."""
    with pytest.raises(ValueError, match="max_concurrent_files must be positive"):
        DownloadConfig(max_concurrent_files=0)


def test_download_config_invalid_max_concurrent_chunks_per_file() -> None:
    """Test DownloadConfig with invalid max_concurrent_chunks_per_file."""
    with pytest.raises(ValueError, match="max_concurrent_chunks_per_file must be positive"):
        DownloadConfig(max_concurrent_chunks_per_file=0)


def test_download_config_invalid_max_http_requests() -> None:
    """Test DownloadConfig with invalid max_http_requests."""
    with pytest.raises(ValueError, match="max_http_requests must be positive"):
        DownloadConfig(max_http_requests=0)


def test_download_config_invalid_timeout() -> None:
    """Test DownloadConfig with invalid timeout."""
    with pytest.raises(ValueError, match="timeout must be positive"):
        DownloadConfig(timeout=0)


def test_download_config_invalid_retry_attempts() -> None:
    """Test DownloadConfig with invalid retry_attempts."""
    with pytest.raises(ValueError, match="retry_attempts must be non-negative"):
        DownloadConfig(retry_attempts=-1)


def test_download_config_invalid_retry_backoff_base() -> None:
    """Test DownloadConfig with invalid retry_backoff_base."""
    with pytest.raises(ValueError, match="retry_backoff_base must be greater than 1.0"):
        DownloadConfig(retry_backoff_base=1.0)


def test_download_config_invalid_retry_backoff_max() -> None:
    """Test DownloadConfig with invalid retry_backoff_max."""
    with pytest.raises(ValueError, match="retry_backoff_max must be positive"):
        DownloadConfig(retry_backoff_max=0)


def test_download_config_invalid_max_redirects() -> None:
    """Test DownloadConfig with invalid max_redirects."""
    with pytest.raises(ValueError, match="max_redirects must be non-negative"):
        DownloadConfig(max_redirects=-1)


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
@pytest.mark.parametrize(
    "name",
    [
        "chunk_size",
        "min_file_size",
        "min_chunk_size",
        "max_concurrent_files",
        "max_concurrent_chunks_per_file",
        "max_http_requests",
        "timeout",
        "retry_attempts",
        "retry_backoff_base",
        "retry_backoff_max",
        "max_redirects",
        "bandwidth_limit",
        "progress_interval_ms",
    ],
)
def test_download_config_refuses_a_number_that_is_not_finite(name, value) -> None:
    """TOML has nan and inf, which no other check refuses (nan <= 0 is false)."""
    with pytest.raises(ValueError) as refused:
        DownloadConfig(**{name: value})
    assert str(refused.value) == f"{name} must be a finite number, not {value!r}"


def test_download_status_values() -> None:
    """Test DownloadStatus enumeration values."""
    assert DownloadStatus.PENDING.value == "pending"
    assert DownloadStatus.DOWNLOADING.value == "downloading"
    assert DownloadStatus.COMPLETED.value == "completed"
    assert DownloadStatus.FAILED.value == "failed"
    assert DownloadStatus.PAUSED.value == "paused"
    assert DownloadStatus.VERIFYING.value == "verifying"
    assert DownloadStatus.VERIFIED.value == "verified"


def test_chunk_status_values() -> None:
    """Test ChunkStatus enumeration values."""
    assert ChunkStatus.PENDING.value == "pending"
    assert ChunkStatus.DOWNLOADING.value == "downloading"
    assert ChunkStatus.COMPLETED.value == "completed"
    assert ChunkStatus.FAILED.value == "failed"
    assert ChunkStatus.CANCELLED.value == "cancelled"
    assert ChunkStatus.VERIFYING.value == "verifying"
    assert ChunkStatus.VERIFIED.value == "verified"
