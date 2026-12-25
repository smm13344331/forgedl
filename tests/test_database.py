
"""Tests for Forge-DL SQLite database."""

import logging
from pathlib import Path

import pytest

from forgedl.database import DownloadDatabase
from forgedl.models import Chunk, ChunkStatus, Download, DownloadStatus


def make_download(download_id: int = 1) -> Download:
    return Download(
        id=download_id,
        url="https://example.com/file.zip",
        output_path=Path("/tmp/file.zip"),
        total_bytes=1024,
        downloaded_bytes=512,
        status=DownloadStatus.DOWNLOADING,
        etag='"abc123"',
        last_modified="Wed, 01 Jan 2025 12:00:00 GMT",
        created_at=1000,
        updated_at=2000,
    )


def make_chunk(
    download_id: int,
    chunk_id: int,
    start_byte: int,
    end_byte: int,
    downloaded_bytes: int = 0,
    status: ChunkStatus = ChunkStatus.PENDING,
    retries: int = 0,
    checksum: str | None = None,
    error: str | None = None,
    temp_path: Path | None = None,
    etag: str | None = None,
    last_modified: str | None = None,
) -> Chunk:
    return Chunk(
        download_id=download_id,
        id=chunk_id,
        start_byte=start_byte,
        end_byte=end_byte,
        downloaded_bytes=downloaded_bytes,
        status=status,
        retries=retries,
        checksum=checksum,
        error=error,
        temp_path=temp_path,
        etag=etag,
        last_modified=last_modified,
    )


def test_database_creates_file_and_table(tmp_path: Path) -> None:
    db_path = tmp_path / "data" / "downloads.db"
    database = DownloadDatabase(db_path)

    database.connect()

    assert db_path.is_file()
    assert database.connection is not None

    database.close()


def test_add_and_get_download(tmp_path: Path) -> None:
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    download = make_download()
    database.add_download(download)

    retrieved = database.get_download(1)

    assert retrieved == download

    database.close()


def test_list_downloads(tmp_path: Path) -> None:
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    first = make_download(1)
    second = make_download(2)

    database.add_download(first)
    database.add_download(second)

    downloads = database.list_downloads()

    assert len(downloads) == 2
    assert {item.id for item in downloads} == {1, 2}

    database.close()


def test_update_download(tmp_path: Path) -> None:
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    download = make_download()
    database.add_download(download)

    download.downloaded_bytes = 1024
    download.status = DownloadStatus.COMPLETED
    download.updated_at = 3000

    database.update_download(download)

    retrieved = database.get_download(1)

    assert retrieved is not None
    assert retrieved.downloaded_bytes == 1024
    assert retrieved.status == DownloadStatus.COMPLETED
    assert retrieved.updated_at == 3000

    database.close()


def test_get_nonexistent_download_returns_none(tmp_path: Path) -> None:
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    assert database.get_download(999) is None

    database.close()


def test_update_nonexistent_download_raises_error(tmp_path: Path) -> None:
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    with pytest.raises(ValueError):
        database.update_download(make_download(999))

    database.close()


def test_database_persists_after_reconnection(tmp_path: Path) -> None:
    db_path = tmp_path / "downloads.db"

    first_connection = DownloadDatabase(db_path)
    first_connection.connect()
    first_connection.add_download(make_download())
    first_connection.close()

    second_connection = DownloadDatabase(db_path)
    second_connection.connect()

    retrieved = second_connection.get_download(1)

    assert retrieved is not None
    assert retrieved.url == "https://example.com/file.zip"
    assert retrieved.downloaded_bytes == 512

    second_connection.close()


def test_database_rejects_operations_when_disconnected(
    tmp_path: Path,
) -> None:
    database = DownloadDatabase(tmp_path / "downloads.db")

    with pytest.raises(RuntimeError, match="Database is not connected"):
        database.list_downloads()


def test_chunk_round_trip_persistence(tmp_path: Path) -> None:
    """Test that chunks persist and restore all fields correctly."""
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    download = make_download()
    chunk = make_chunk(
        download_id=download.id,
        chunk_id=1,
        start_byte=0,
        end_byte=512,
        downloaded_bytes=256,
        status=ChunkStatus.DOWNLOADING,
        retries=2,
        checksum="abc123",
        error=None,
        temp_path=Path("/tmp/temp_chunk_1"),
        etag='"xyz789"',
        last_modified="Wed, 01 Jan 2025 12:00:00 GMT",
    )
    download.chunks = [chunk]

    database.add_download(download)

    retrieved = database.get_download(download.id)

    assert retrieved is not None
    assert len(retrieved.chunks) == 1
    assert retrieved.chunks[0].id == 1
    assert retrieved.chunks[0].start_byte == 0
    assert retrieved.chunks[0].end_byte == 512
    assert retrieved.chunks[0].downloaded_bytes == 256
    assert retrieved.chunks[0].status == ChunkStatus.DOWNLOADING
    assert retrieved.chunks[0].retries == 2
    assert retrieved.chunks[0].checksum == "abc123"
    assert retrieved.chunks[0].error is None
    assert retrieved.chunks[0].temp_path == Path("/tmp/temp_chunk_1")
    assert retrieved.chunks[0].etag == '"xyz789"'
    assert retrieved.chunks[0].last_modified == "Wed, 01 Jan 2025 12:00:00 GMT"

    database.close()


def test_download_retrieval_restores_chunks(tmp_path: Path) -> None:
    """Test that get_download restores chunks for a download."""
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    download = make_download()
    chunk1 = make_chunk(download_id=download.id, chunk_id=1, start_byte=0, end_byte=512)
    chunk2 = make_chunk(download_id=download.id, chunk_id=2, start_byte=512, end_byte=1024)
    download.chunks = [chunk1, chunk2]

    database.add_download(download)

    retrieved = database.get_download(download.id)

    assert retrieved is not None
    assert len(retrieved.chunks) == 2
    assert retrieved.chunks[0].id == 1
    assert retrieved.chunks[1].id == 2

    database.close()


def test_list_downloads_restores_chunks(tmp_path: Path) -> None:
    """Test that list_downloads restores chunks for multiple downloads."""
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    download1 = make_download(1)
    download1.chunks = [
        make_chunk(download_id=1, chunk_id=1, start_byte=0, end_byte=512),
        make_chunk(download_id=1, chunk_id=2, start_byte=512, end_byte=1024),
    ]

    download2 = make_download(2)
    download2.chunks = [
        make_chunk(download_id=2, chunk_id=1, start_byte=0, end_byte=256),
    ]

    database.add_download(download1)
    database.add_download(download2)

    downloads = database.list_downloads()

    # list_downloads orders by updated_at DESC, id DESC
    # Both downloads have same updated_at, so ID 2 comes first
    downloads_by_id = {item.id: item for item in downloads}

    assert set(downloads_by_id) == {1, 2}
    assert len(downloads_by_id[1].chunks) == 2
    assert len(downloads_by_id[2].chunks) == 1

    # Verify chunk IDs
    assert {c.id for c in downloads_by_id[1].chunks} == {1, 2}
    assert downloads_by_id[2].chunks[0].id == 1

    database.close()


def test_adding_and_updating_chunks(tmp_path: Path) -> None:
    """Test adding and updating individual chunks."""
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    download = make_download()
    database.add_download(download)

    # Add a chunk using replace_chunks
    chunk = make_chunk(
        download_id=download.id,
        chunk_id=1,
        start_byte=0,
        end_byte=512,
        status=ChunkStatus.PENDING,
    )
    database.replace_chunks(download.id, [chunk])

    # Update the chunk
    updated_chunk = make_chunk(
        download_id=download.id,
        chunk_id=1,
        start_byte=0,
        end_byte=512,
        downloaded_bytes=512,
        status=ChunkStatus.COMPLETED,
    )
    database.update_chunk(updated_chunk)

    retrieved = database.get_download(download.id)
    assert retrieved is not None
    assert len(retrieved.chunks) == 1
    assert retrieved.chunks[0].downloaded_bytes == 512
    assert retrieved.chunks[0].status == ChunkStatus.COMPLETED

    database.close()


def test_atomic_chunk_replacement(tmp_path: Path) -> None:
    """Test atomic replacement of a download's chunk set."""
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    download = make_download()
    database.add_download(download)

    # Add initial chunks
    chunk1 = make_chunk(download_id=download.id, chunk_id=1, start_byte=0, end_byte=256)
    chunk2 = make_chunk(download_id=download.id, chunk_id=2, start_byte=256, end_byte=512)
    download.chunks = [chunk1, chunk2]
    database.update_download(download)

    retrieved = database.get_download(download.id)
    assert len(retrieved.chunks) == 2

    # Replace with new chunks
    new_chunks = [
        make_chunk(download_id=download.id, chunk_id=1, start_byte=0, end_byte=1024),
    ]
    database.replace_chunks(download.id, new_chunks)

    retrieved = database.get_download(download.id)
    assert len(retrieved.chunks) == 1
    assert retrieved.chunks[0].end_byte == 1024

    database.close()


def test_foreign_key_validation(tmp_path: Path) -> None:
    """Test that chunks must belong to their parent download."""
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    download = make_download()
    database.add_download(download)

    # Try to add a chunk with wrong download_id
    chunk = make_chunk(
        download_id=999,  # Non-existent download
        chunk_id=1,
        start_byte=0,
        end_byte=512,
    )

    # This should work when adding to a download with matching chunks
    download2 = make_download(2)
    download2.chunks = [chunk]

    with pytest.raises(ValueError, match="does not match download id"):
        database.add_download(download2)

    database.close()


def test_chunk_ownership_validation(tmp_path: Path) -> None:
    """Test that chunks must belong to the correct download."""
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    download = make_download()
    database.add_download(download)

    # Try to update a chunk with wrong download_id
    chunk = make_chunk(
        download_id=999,  # Non-existent download
        chunk_id=1,
        start_byte=0,
        end_byte=512,
    )

    with pytest.raises(ValueError, match="does not exist"):
        database.update_chunk(chunk)

    database.close()


def test_transaction_rollback_on_failure(tmp_path: Path) -> None:
    """Test that failed operations rollback cleanly."""
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    download = make_download()
    database.add_download(download)

    # Try to update with invalid chunk (wrong download_id)
    chunk = make_chunk(
        download_id=999,  # Non-existent download
        chunk_id=1,
        start_byte=0,
        end_byte=512,
    )
    download.chunks = [chunk]

    with pytest.raises(ValueError):
        database.update_download(download)

    # Verify the original download is unchanged
    retrieved = database.get_download(download.id)
    assert retrieved is not None
    assert len(retrieved.chunks) == 0

    database.close()


def test_migration_from_version_0(tmp_path: Path) -> None:
    """Test migration of an existing version-0 database."""
    import sqlite3

    db_path = tmp_path / "downloads.db"

    # Create a version-0 database manually
    conn = sqlite3.connect(db_path)
    conn.execute(
        """
        CREATE TABLE downloads (
            id INTEGER PRIMARY KEY,
            url TEXT NOT NULL,
            output_path TEXT NOT NULL,
            total_bytes INTEGER,
            downloaded_bytes INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL,
            error TEXT,
            etag TEXT,
            last_modified TEXT,
            created_at INTEGER NOT NULL,
            updated_at INTEGER NOT NULL
        )
        """
    )
    conn.execute(
        "INSERT INTO downloads (id, url, output_path, total_bytes, downloaded_bytes, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (1, "https://example.com/file.zip", "/tmp/file.zip", 1024, 512, "downloading", 1000, 2000),
    )
    conn.commit()
    conn.close()

    # Open with DownloadDatabase - should migrate
    database = DownloadDatabase(db_path)
    database.connect()

    # Verify migration happened
    assert database.connection is not None
    version = database.connection.execute("PRAGMA user_version").fetchone()[0]
    assert version == 1

    # Verify data is preserved
    download = database.get_download(1)
    assert download is not None
    assert download.url == "https://example.com/file.zip"
    assert download.total_bytes == 1024

    database.close()


def test_reject_unsupported_schema_version(tmp_path: Path) -> None:
    """Test that unsupported future schema versions are rejected."""
    import sqlite3

    db_path = tmp_path / "downloads.db"

    # Create a database with a future version
    conn = sqlite3.connect(db_path)
    conn.execute(
        """
        CREATE TABLE downloads (
            id INTEGER PRIMARY KEY,
            url TEXT NOT NULL,
            output_path TEXT NOT NULL,
            total_bytes INTEGER,
            downloaded_bytes INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL,
            error TEXT,
            etag TEXT,
            last_modified TEXT,
            created_at INTEGER NOT NULL,
            updated_at INTEGER NOT NULL
        )
        """
    )
    conn.execute("PRAGMA user_version = 999")
    conn.commit()
    conn.close()

    # Should raise an error
    database = DownloadDatabase(db_path)
    with pytest.raises(ValueError, match="Unsupported database schema version"):
        database.connect()


def test_crash_recovery(tmp_path: Path) -> None:
    """Test recovery of interrupted downloads and chunks."""
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    # Create a download in DOWNLOADING state with chunks in DOWNLOADING state
    download = make_download()
    download.status = DownloadStatus.DOWNLOADING
    download.chunks = [
        make_chunk(
            download_id=download.id,
            chunk_id=1,
            start_byte=0,
            end_byte=512,
            status=ChunkStatus.DOWNLOADING,
        ),
        make_chunk(
            download_id=download.id,
            chunk_id=2,
            start_byte=512,
            end_byte=1024,
            status=ChunkStatus.DOWNLOADING,
        ),
    ]
    database.add_download(download)

    # Create a download in VERIFYING state with chunks in VERIFYING state
    download2 = make_download(2)
    download2.status = DownloadStatus.VERIFYING
    download2.chunks = [
        make_chunk(
            download_id=2,
            chunk_id=1,
            start_byte=0,
            end_byte=512,
            status=ChunkStatus.VERIFYING,
        ),
    ]
    database.add_download(download2)

    # Create a completed download (should not be affected)
    download3 = make_download(3)
    download3.status = DownloadStatus.COMPLETED
    download3.chunks = [
        make_chunk(
            download_id=3,
            chunk_id=1,
            start_byte=0,
            end_byte=512,
            status=ChunkStatus.VERIFIED,
        ),
    ]
    database.add_download(download3)

    # Run recovery
    recovered = database.recover_interrupted_downloads()

    # Should recover 2 downloads (1 and 2)
    assert len(recovered) == 2

    # Check that recovered downloads are PAUSED
    recovered_ids = {d.id for d in recovered}
    assert 1 in recovered_ids
    assert 2 in recovered_ids
    assert 3 not in recovered_ids

    for d in recovered:
        assert d.status == DownloadStatus.PAUSED
        for chunk in d.chunks:
            assert chunk.status == ChunkStatus.PAUSED

    database.close()


def test_preserve_completed_states(tmp_path: Path) -> None:
    """Test that completed and verified states are preserved."""
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    # Create downloads in various completed states
    download1 = make_download(1)
    download1.status = DownloadStatus.COMPLETED
    download1.chunks = [
        make_chunk(download_id=1, chunk_id=1, start_byte=0, end_byte=512, status=ChunkStatus.COMPLETED),
    ]
    database.add_download(download1)

    download2 = make_download(2)
    download2.status = DownloadStatus.VERIFIED
    download2.chunks = [
        make_chunk(download_id=2, chunk_id=1, start_byte=0, end_byte=512, status=ChunkStatus.VERIFIED),
    ]
    database.add_download(download2)

    # Run recovery
    recovered = database.recover_interrupted_downloads()

    # Should not recover completed downloads
    assert len(recovered) == 0

    # Verify original states are preserved
    retrieved1 = database.get_download(1)
    assert retrieved1.status == DownloadStatus.COMPLETED
    assert retrieved1.chunks[0].status == ChunkStatus.COMPLETED

    retrieved2 = database.get_download(2)
    assert retrieved2.status == DownloadStatus.VERIFIED
    assert retrieved2.chunks[0].status == ChunkStatus.VERIFIED

    database.close()


def test_idempotent_recovery(tmp_path: Path) -> None:
    """Test that recovery is idempotent."""
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    download = make_download()
    download.status = DownloadStatus.DOWNLOADING
    database.add_download(download)

    # Run recovery twice
    recovered1 = database.recover_interrupted_downloads()
    recovered2 = database.recover_interrupted_downloads()

    # Should return empty on second call (already recovered)
    assert len(recovered1) == 1
    assert len(recovered2) == 0

    database.close()


def test_recovery_preserves_chunk_last_modified(tmp_path: Path) -> None:
    """Test that chunk last_modified (HTTP Last-Modified) is preserved during recovery."""
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    # Create a download in DOWNLOADING state with a chunk that has last_modified
    download = make_download()
    download.status = DownloadStatus.DOWNLOADING
    chunk = make_chunk(
        download_id=download.id,
        chunk_id=1,
        start_byte=0,
        end_byte=512,
        status=ChunkStatus.DOWNLOADING,
        last_modified="Wed, 01 Jan 2025 12:00:00 GMT",
    )
    download.chunks = [chunk]
    database.add_download(download)

    # Run recovery
    recovered = database.recover_interrupted_downloads()

    assert len(recovered) == 1
    # The chunk's last_modified should be preserved (not overwritten)
    assert recovered[0].chunks[0].last_modified == "Wed, 01 Jan 2025 12:00:00 GMT"

    database.close()


def test_recovery_skips_already_paused(tmp_path: Path) -> None:
    """Test that already-paused downloads are not included in recovery."""
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    # Create a download already in PAUSED state
    paused_download = make_download(1)
    paused_download.status = DownloadStatus.PAUSED
    database.add_download(paused_download)

    # Create a download in DOWNLOADING state
    downloading_download = make_download(2)
    downloading_download.status = DownloadStatus.DOWNLOADING
    database.add_download(downloading_download)

    # Run recovery
    recovered = database.recover_interrupted_downloads()

    # Should only recover the DOWNLOADING download, not the PAUSED one
    assert len(recovered) == 1
    assert recovered[0].id == 2

    # Verify the paused download was not affected
    retrieved_paused = database.get_download(1)
    assert retrieved_paused.status == DownloadStatus.PAUSED

    # Run recovery again - should return empty
    recovered2 = database.recover_interrupted_downloads()
    assert len(recovered2) == 0

    database.close()


def test_recovery_persistence(tmp_path: Path) -> None:
    """Test that recovery persists after closing and reopening."""
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    download = make_download()
    download.status = DownloadStatus.DOWNLOADING
    database.add_download(download)

    # Run recovery
    recovered = database.recover_interrupted_downloads()
    assert len(recovered) == 1

    database.close()

    # Reopen and verify recovery persisted
    database2 = DownloadDatabase(tmp_path / "downloads.db")
    database2.connect()

    recovered2 = database2.recover_interrupted_downloads()
    assert len(recovered2) == 0  # Already recovered

    retrieved = database2.get_download(download.id)
    assert retrieved.status == DownloadStatus.PAUSED

    database2.close()


def test_held_destinations_are_those_of_downloads_that_may_still_write(
    tmp_path: Path,
) -> None:
    # #41: a pending, downloading, verifying or paused download holds its
    # destination; one that ended holds none.
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()
    for download_id, status in enumerate(DownloadStatus, start=1):
        download = make_download(download_id)
        download.status = status
        download.output_path = Path(f"{status.value}.bin")
        database.add_download(download)

    held = database.held_destinations()

    holding = (
        DownloadStatus.PENDING,
        DownloadStatus.DOWNLOADING,
        DownloadStatus.VERIFYING,
        DownloadStatus.PAUSED,
    )
    assert held == [
        (download_id, Path(f"{status.value}.bin"), status)
        for download_id, status in enumerate(DownloadStatus, start=1)
        if status in holding
    ]
    database.close()


def test_delete_downloads(tmp_path: Path) -> None:
    """Test deleting download records removes both the download and chunks."""
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    # Create multiple downloads with chunks
    for i in range(1, 4):
        download = make_download(i)
        download.chunks = [
            make_chunk(download_id=i, chunk_id=1, start_byte=0, end_byte=256),
            make_chunk(download_id=i, chunk_id=2, start_byte=256, end_byte=512),
        ]
        database.add_download(download)

    # Verify all downloads exist
    downloads = database.list_downloads()
    assert len(downloads) == 3

    # Delete first two downloads
    deleted = database.delete_downloads([1, 2])
    assert deleted == 2

    # Verify only the third remains
    downloads = database.list_downloads()
    assert len(downloads) == 1
    assert downloads[0].id == 3

    # Verify chunks for deleted downloads are gone (ON DELETE CASCADE)
    conn = database.connection
    chunk_count = conn.execute(
        "SELECT COUNT(*) FROM chunks WHERE download_id IN (1, 2)"
    ).fetchone()[0]
    assert chunk_count == 0

    database.close()


def test_delete_downloads_empty_list(tmp_path: Path) -> None:
    """Test deleting an empty list of IDs returns 0."""
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    deleted = database.delete_downloads([])
    assert deleted == 0

    database.close()


def test_delete_downloads_nonexistent_ids(tmp_path: Path) -> None:
    """Test deleting non-existent IDs is handled gracefully."""
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    deleted = database.delete_downloads([999, 1000])
    assert deleted == 0

    database.close()


def test_delete_all_downloads_including_pending(tmp_path: Path) -> None:
    """Test deleting all downloads including pending, downloading, paused states."""
    database = DownloadDatabase(tmp_path / "downloads.db")
    database.connect()

    # Create downloads in various states
    statuses = [
        DownloadStatus.PENDING,
        DownloadStatus.DOWNLOADING,
        DownloadStatus.VERIFYING,
        DownloadStatus.VERIFIED,
        DownloadStatus.PAUSED,
        DownloadStatus.COMPLETED,
        DownloadStatus.FAILED,
        DownloadStatus.CANCELLED,
    ]

    for i, status in enumerate(statuses, 1):
        download = make_download(i)
        download.status = status
        database.add_download(download)

    # Verify all downloads exist
    downloads = database.list_downloads()
    assert len(downloads) == len(statuses)

    # Delete ALL download IDs
    all_ids = list(range(1, len(statuses) + 1))
    deleted = database.delete_downloads(all_ids)
    assert deleted == len(statuses)

    # Verify all downloads are gone
    downloads = database.list_downloads()
    assert len(downloads) == 0

    database.close()


class TestAnOverFullRecord:
    """#35: a row with more downloaded bytes than its total (a verify of a file
    larger than its download wrote one) broke the model's rule, so reading it
    failed, and with it every list: list, flush and the app failed for every
    download, not only that one."""

    @pytest.fixture
    def database(self, tmp_path: Path):
        """Downloads 1, 2 and 3 of 1,024 bytes; 2's row holds 1,030."""
        database = DownloadDatabase(tmp_path / "downloads.db")
        database.connect()
        for download_id in (1, 2, 3):
            database.add_download(make_download(download_id))
        database.connection.execute(
            "UPDATE downloads SET downloaded_bytes = 1030 WHERE id = 2"
        )
        database.connection.commit()
        yield database
        database.close()

    @staticmethod
    def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
        return [
            record.getMessage()
            for record in caplog.records
            if record.name == "forgedl.database" and record.levelno == logging.WARNING
        ]

    def test_the_list_returns_every_record_and_shows_it_capped(
        self, database: DownloadDatabase, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING, logger="forgedl.database"):
            downloads = database.list_downloads()

        assert sorted(d.id for d in downloads) == [1, 2, 3]
        capped = next(d for d in downloads if d.id == 2)
        assert (capped.downloaded_bytes, capped.total_bytes) == (1024, 1024)
        assert [d.downloaded_bytes for d in downloads if d.id != 2] == [512, 512]
        assert self._warnings(caplog) == [
            "Download 2: its record holds 1030 downloaded bytes, more than its "
            "total of 1024; it is read with 1024"
        ]

    def test_every_read_takes_it_and_logs_it_once(
        self, database: DownloadDatabase, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING, logger="forgedl.database"):
            database.list_downloads()
            assert database.get_download(2).downloaded_bytes == 1024
            recovered = database.recover_interrupted_downloads()
            database.list_downloads()

        assert sorted(d.id for d in recovered) == [1, 2, 3]
        assert len(self._warnings(caplog)) == 1

    def test_the_next_write_puts_the_row_right(self, database: DownloadDatabase) -> None:
        database.update_download(database.get_download(2))

        row = database.connection.execute(
            "SELECT downloaded_bytes, total_bytes FROM downloads WHERE id = 2"
        ).fetchone()
        assert (row["downloaded_bytes"], row["total_bytes"]) == (1024, 1024)
