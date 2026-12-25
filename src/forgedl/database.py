"""Database operations for Forge-DL."""

import logging
import sqlite3
from pathlib import Path

from .models import Chunk, ChunkStatus, Download, DownloadStatus

logger = logging.getLogger(__name__)

# The statuses of a download that may still write its file: it holds its
# destination, which no other download may then take (#41).
HOLDING_STATUSES = (
    DownloadStatus.PENDING,
    DownloadStatus.DOWNLOADING,
    DownloadStatus.VERIFYING,
    DownloadStatus.PAUSED,
)


class DownloadDatabase:
    """Manage persistent download records using SQLite."""

    SCHEMA_VERSION = 2

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.connection: sqlite3.Connection | None = None
        # The over-full rows already logged, as (id, downloaded, total): each
        # is logged once, not on every read that meets it.
        self._capped: set[tuple[int, int, int]] = set()

    def connect(self) -> None:
        """Connect to the database and create tables."""
        if self.connection is not None:
            return

        self.db_path.parent.mkdir(parents=True, exist_ok=True)

        self.connection = sqlite3.connect(
            self.db_path,
            timeout=30.0,
        )
        self.connection.row_factory = sqlite3.Row
        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("PRAGMA foreign_keys=ON")
        self._migrate_schema()

    def close(self) -> None:
        """Close the database connection."""
        if self.connection is not None:
            self.connection.close()
            self.connection = None

    def _get_connection(self) -> sqlite3.Connection:
        """Return the active database connection."""
        if self.connection is None:
            raise RuntimeError("Database is not connected")
        return self.connection

    def _migrate_schema(self) -> None:
        """Migrate database to current schema version."""
        connection = self._get_connection()

        # Check current schema version
        current_version = connection.execute(
            "PRAGMA user_version"
        ).fetchone()[0]

        if current_version > self.SCHEMA_VERSION:
            raise ValueError(
                f"Unsupported database schema version {current_version}. "
                f"Maximum supported version is {self.SCHEMA_VERSION}."
            )

        # Create downloads table if it doesn't exist (for new databases)
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS downloads (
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
                updated_at INTEGER NOT NULL,
                -- Verification fields
                actual_size INTEGER,
                verified_size INTEGER,
                sha256 TEXT,
                expected_sha256 TEXT,
                verified_at INTEGER,
                verification_error TEXT
            )
            """
        )

        # Create chunks table
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS chunks (
                download_id INTEGER NOT NULL,
                id INTEGER NOT NULL,
                start_byte INTEGER NOT NULL,
                end_byte INTEGER NOT NULL,
                downloaded_bytes INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL,
                retries INTEGER NOT NULL DEFAULT 0,
                checksum TEXT,
                error TEXT,
                temp_path TEXT,
                etag TEXT,
                last_modified TEXT,
                PRIMARY KEY (download_id, id),
                FOREIGN KEY (download_id) REFERENCES downloads(id) ON DELETE CASCADE
            )
            """
        )

        # Migrate from version 0 to version 1
        if current_version == 0:
            connection.execute("PRAGMA user_version = 1")

        # Migrate from version 1 to version 2 (add verification fields)
        if current_version == 1:
            # Add verification fields to downloads table (only if they don't exist)
            # Check if columns exist before adding
            cursor = connection.execute("PRAGMA table_info(downloads)")
            columns = [row[1] for row in cursor.fetchall()]

            if "actual_size" not in columns:
                connection.execute("ALTER TABLE downloads ADD COLUMN actual_size INTEGER")
            if "verified_size" not in columns:
                connection.execute("ALTER TABLE downloads ADD COLUMN verified_size INTEGER")
            if "sha256" not in columns:
                connection.execute("ALTER TABLE downloads ADD COLUMN sha256 TEXT")
            if "expected_sha256" not in columns:
                connection.execute("ALTER TABLE downloads ADD COLUMN expected_sha256 TEXT")
            if "verified_at" not in columns:
                connection.execute("ALTER TABLE downloads ADD COLUMN verified_at INTEGER")
            if "verification_error" not in columns:
                connection.execute("ALTER TABLE downloads ADD COLUMN verification_error TEXT")

            connection.execute("PRAGMA user_version = 2")

        connection.commit()

    @staticmethod
    def _row_to_chunk(row: sqlite3.Row) -> Chunk:
        """Convert a database row into a Chunk object."""
        return Chunk(
            download_id=row["download_id"],
            id=row["id"],
            start_byte=row["start_byte"],
            end_byte=row["end_byte"],
            downloaded_bytes=row["downloaded_bytes"],
            status=ChunkStatus(row["status"]),
            retries=row["retries"],
            checksum=row["checksum"],
            error=row["error"],
            temp_path=Path(row["temp_path"]) if row["temp_path"] else None,
            etag=row["etag"],
            last_modified=row["last_modified"],
        )

    @staticmethod
    def _chunk_to_row_values(chunk: Chunk) -> tuple:
        """Convert a Chunk object to row values for insertion."""
        return (
            chunk.download_id,
            chunk.id,
            chunk.start_byte,
            chunk.end_byte,
            chunk.downloaded_bytes,
            chunk.status.value,
            chunk.retries,
            chunk.checksum,
            chunk.error,
            str(chunk.temp_path) if chunk.temp_path else None,
            chunk.etag,
            chunk.last_modified,
        )

    def _row_to_download(
        self, row: sqlite3.Row, chunks: list[Chunk] | None = None
    ) -> Download:
        """Convert a database row into a Download object.

        A row with more downloaded bytes than its total breaks the model's
        rule, and loading it as it is fails every read that meets it: the
        list, the stream's snapshot, flush. It is read with its downloaded
        bytes capped at its total, with a warning logged once for it; the row
        is put right the next time the download is written.
        """
        downloaded_bytes = row["downloaded_bytes"]
        total_bytes = row["total_bytes"]
        if total_bytes is not None and downloaded_bytes > total_bytes:
            key = (row["id"], downloaded_bytes, total_bytes)
            if key not in self._capped:
                self._capped.add(key)
                logger.warning(
                    "Download %s: its record holds %s downloaded bytes, more "
                    "than its total of %s; it is read with %s",
                    row["id"],
                    downloaded_bytes,
                    total_bytes,
                    total_bytes,
                )
            downloaded_bytes = total_bytes
        return Download(
            id=row["id"],
            url=row["url"],
            output_path=Path(row["output_path"]),
            total_bytes=total_bytes,
            downloaded_bytes=downloaded_bytes,
            status=DownloadStatus(row["status"]),
            error=row["error"],
            etag=row["etag"],
            last_modified=row["last_modified"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            chunks=chunks if chunks is not None else [],
            # 0 is the size of a verified empty file, so it is kept (#77).
            actual_size=row["actual_size"] if "actual_size" in row.keys() else None,
            verified_size=row["verified_size"] if "verified_size" in row.keys() and row["verified_size"] else None,
            sha256=row["sha256"] if "sha256" in row.keys() else None,
            expected_sha256=row["expected_sha256"] if "expected_sha256" in row.keys() else None,
            verified_at=row["verified_at"] if "verified_at" in row.keys() and row["verified_at"] else None,
            verification_error=row["verification_error"] if "verification_error" in row.keys() else None,
        )

    def add_download(self, download: Download) -> int:
        """Insert a new download record with its chunks atomically."""
        connection = self._get_connection()

        try:
            connection.execute("BEGIN TRANSACTION")

            connection.execute(
                """
                INSERT INTO downloads (
                    id, url, output_path, total_bytes, downloaded_bytes,
                    status, error, etag, last_modified, created_at, updated_at,
                    actual_size, verified_size, sha256, expected_sha256, verified_at, verification_error
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    download.id,
                    download.url,
                    str(download.output_path),
                    download.total_bytes,
                    download.downloaded_bytes,
                    download.status.value,
                    download.error,
                    download.etag,
                    download.last_modified,
                    download.created_at,
                    download.updated_at,
                    download.actual_size,
                    download.verified_size,
                    download.sha256,
                    download.expected_sha256,
                    download.verified_at,
                    download.verification_error,
                ),
            )

            # Insert chunks if any
            for chunk in download.chunks:
                if chunk.download_id != download.id:
                    raise ValueError(
                        f"Chunk download_id {chunk.download_id} does not match "
                        f"download id {download.id}"
                    )
                connection.execute(
                    """
                    INSERT INTO chunks (
                        download_id, id, start_byte, end_byte, downloaded_bytes,
                        status, retries, checksum, error, temp_path, etag, last_modified
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    self._chunk_to_row_values(chunk),
                )

            connection.commit()
            return download.id
        except Exception:
            connection.rollback()
            raise

    def get_download(self, download_id: int) -> Download | None:
        """Retrieve a download by its ID with its chunks."""
        connection = self._get_connection()

        row = connection.execute(
            "SELECT * FROM downloads WHERE id = ?",
            (download_id,),
        ).fetchone()

        if row is None:
            return None

        # Get chunks for this download
        chunk_rows = connection.execute(
            "SELECT * FROM chunks WHERE download_id = ? ORDER BY id",
            (download_id,),
        ).fetchall()

        chunks = [self._row_to_chunk(chunk_row) for chunk_row in chunk_rows]

        return self._row_to_download(row, chunks)

    def list_downloads(self) -> list[Download]:
        """List downloads, newest updates first, with chunks restored."""
        connection = self._get_connection()

        rows = connection.execute(
            """
            SELECT * FROM downloads
            ORDER BY updated_at DESC, id DESC
            """
        ).fetchall()

        # Get all chunk IDs for these downloads in a single query
        download_ids = [row["id"] for row in rows]
        if not download_ids:
            return []

        # Build parameterized query for chunks
        placeholders = ",".join("?" * len(download_ids))
        chunk_rows = connection.execute(
            f"SELECT * FROM chunks WHERE download_id IN ({placeholders}) "
            "ORDER BY download_id, id",
            download_ids,
        ).fetchall()

        # Group chunks by download_id
        chunks_by_download: dict[int, list[Chunk]] = {}
        for chunk_row in chunk_rows:
            download_id = chunk_row["download_id"]
            if download_id not in chunks_by_download:
                chunks_by_download[download_id] = []
            chunks_by_download[download_id].append(self._row_to_chunk(chunk_row))

        # Build downloads with their chunks
        return [
            self._row_to_download(row, chunks_by_download.get(row["id"], []))
            for row in rows
        ]

    def find_resumable_download(
        self,
        url: str,
        output_path: Path,
    ) -> Download | None:
        """Return the newest unfinished download for a URL and destination.

        Completed downloads are never returned, so re-running a finished
        download still triggers the "file already exists" protection.
        """
        connection = self._get_connection()

        statuses = (
            DownloadStatus.PENDING.value,
            DownloadStatus.DOWNLOADING.value,
            DownloadStatus.VERIFYING.value,
            DownloadStatus.PAUSED.value,
            DownloadStatus.FAILED.value,
        )
        placeholders = ",".join("?" * len(statuses))

        row = connection.execute(
            f"""
            SELECT id FROM downloads
            WHERE url = ? AND output_path = ? AND status IN ({placeholders})
            ORDER BY id DESC
            LIMIT 1
            """,
            (url, str(output_path), *statuses),
        ).fetchone()

        if row is None:
            return None

        return self.get_download(row["id"])

    def held_destinations(self) -> list[tuple[int, Path, DownloadStatus]]:
        """The id, destination and status of each download that holds its
        destination (:data:`HOLDING_STATUSES`), lowest id first."""
        connection = self._get_connection()
        placeholders = ",".join("?" * len(HOLDING_STATUSES))

        rows = connection.execute(
            f"""
            SELECT id, output_path, status FROM downloads
            WHERE status IN ({placeholders})
            ORDER BY id
            """,
            [status.value for status in HOLDING_STATUSES],
        ).fetchall()

        return [
            (row["id"], Path(row["output_path"]), DownloadStatus(row["status"]))
            for row in rows
        ]

    def update_download(self, download: Download) -> None:
        """Update an existing download record and synchronize its chunks atomically."""
        connection = self._get_connection()

        try:
            connection.execute("BEGIN TRANSACTION")

            cursor = connection.execute(
                """
                UPDATE downloads
                SET
                    url = ?,
                    output_path = ?,
                    total_bytes = ?,
                    downloaded_bytes = ?,
                    status = ?,
                    error = ?,
                    etag = ?,
                    last_modified = ?,
                    created_at = ?,
                    updated_at = ?,
                    actual_size = ?,
                    verified_size = ?,
                    sha256 = ?,
                    expected_sha256 = ?,
                    verified_at = ?,
                    verification_error = ?
                WHERE id = ?
                """,
                (
                    download.url,
                    str(download.output_path),
                    download.total_bytes,
                    download.downloaded_bytes,
                    download.status.value,
                    download.error,
                    download.etag,
                    download.last_modified,
                    download.created_at,
                    download.updated_at,
                    download.actual_size,
                    download.verified_size,
                    download.sha256,
                    download.expected_sha256,
                    download.verified_at,
                    download.verification_error,
                    download.id,
                ),
            )

            if cursor.rowcount == 0:
                raise ValueError(f"Download ID {download.id} does not exist")

            # Delete existing chunks for this download
            connection.execute(
                "DELETE FROM chunks WHERE download_id = ?",
                (download.id,),
            )

            # Insert new chunks
            for chunk in download.chunks:
                if chunk.download_id != download.id:
                    raise ValueError(
                        f"Chunk download_id {chunk.download_id} does not match "
                        f"download id {download.id}"
                    )
                connection.execute(
                    """
                    INSERT INTO chunks (
                        download_id, id, start_byte, end_byte, downloaded_bytes,
                        status, retries, checksum, error, temp_path, etag, last_modified
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    self._chunk_to_row_values(chunk),
                )

            connection.commit()
        except Exception:
            connection.rollback()
            raise

    def delete_downloads(self, download_ids: list[int]) -> int:
        """Delete downloads and their chunk records; return the count removed."""
        connection = self._get_connection()
        ids = list(download_ids)
        deleted = 0

        try:
            connection.execute("BEGIN TRANSACTION")

            for start in range(0, len(ids), 500):
                batch = ids[start:start + 500]
                placeholders = ",".join("?" * len(batch))

                cursor = connection.execute(
                    f"DELETE FROM downloads WHERE id IN ({placeholders})",
                    batch,
                )
                deleted += cursor.rowcount

            connection.commit()
        except Exception:
            connection.rollback()
            raise

        return deleted

    def compact(self) -> tuple[int, int]:
        """Flush the write-ahead log and shrink the file.

        Returns the total on-disk size (database, WAL and shared-memory
        files) before and after.
        """
        connection = self._get_connection()

        def on_disk_size() -> int:
            total = 0
            for suffix in ("", "-wal", "-shm"):
                path = Path(str(self.db_path) + suffix)
                if path.exists():
                    total += path.stat().st_size
            return total

        connection.commit()
        before = on_disk_size()

        connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        connection.execute("VACUUM")
        connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")

        return before, on_disk_size()

    def get_chunks(self, download_id: int) -> list[Chunk]:
        """Retrieve all chunks for a specific download."""
        connection = self._get_connection()

        rows = connection.execute(
            "SELECT * FROM chunks WHERE download_id = ? ORDER BY id",
            (download_id,),
        ).fetchall()

        return [self._row_to_chunk(row) for row in rows]

    def replace_chunks(self, download_id: int, chunks: list[Chunk]) -> None:
        """Atomically replace a download's complete chunk set."""
        connection = self._get_connection()

        try:
            connection.execute("BEGIN TRANSACTION")

            # Verify download exists inside the transaction
            download_row = connection.execute(
                "SELECT id FROM downloads WHERE id = ?",
                (download_id,),
            ).fetchone()

            if download_row is None:
                raise ValueError(f"Download ID {download_id} does not exist")

            # Delete existing chunks
            connection.execute(
                "DELETE FROM chunks WHERE download_id = ?",
                (download_id,),
            )

            # Insert new chunks
            for chunk in chunks:
                if chunk.download_id != download_id:
                    raise ValueError(
                        f"Chunk download_id {chunk.download_id} does not match "
                        f"download id {download_id}"
                    )
                connection.execute(
                    """
                    INSERT INTO chunks (
                        download_id, id, start_byte, end_byte, downloaded_bytes,
                        status, retries, checksum, error, temp_path, etag, last_modified
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    self._chunk_to_row_values(chunk),
                )

            connection.commit()
        except Exception:
            connection.rollback()
            raise

    def update_chunk(self, chunk: Chunk) -> None:
        """Update an individual existing chunk."""
        connection = self._get_connection()

        # Verify the chunk's download exists
        download_row = connection.execute(
            "SELECT id FROM downloads WHERE id = ?",
            (chunk.download_id,),
        ).fetchone()

        if download_row is None:
            raise ValueError(
                f"Download ID {chunk.download_id} does not exist"
            )

        cursor = connection.execute(
            """
            UPDATE chunks
            SET
                start_byte = ?,
                end_byte = ?,
                downloaded_bytes = ?,
                status = ?,
                retries = ?,
                checksum = ?,
                error = ?,
                temp_path = ?,
                etag = ?,
                last_modified = ?
            WHERE download_id = ? AND id = ?
            """,
            (
                chunk.start_byte,
                chunk.end_byte,
                chunk.downloaded_bytes,
                chunk.status.value,
                chunk.retries,
                chunk.checksum,
                chunk.error,
                str(chunk.temp_path) if chunk.temp_path else None,
                chunk.etag,
                chunk.last_modified,
                chunk.download_id,
                chunk.id,
            ),
        )

        if cursor.rowcount == 0:
            raise ValueError(
                f"Chunk with id {chunk.id} does not exist for download "
                f"{chunk.download_id}"
            )

        connection.commit()

    def recover_interrupted_downloads(self) -> list[Download]:
        """Recover downloads left in DOWNLOADING or VERIFYING state.

        Converts downloads and their chunks left in DOWNLOADING or VERIFYING
        state to PAUSED. Returns the recovered download records with their
        chunk data.
        """
        connection = self._get_connection()

        try:
            connection.execute("BEGIN TRANSACTION")

            # First, select the IDs of downloads currently in DOWNLOADING or VERIFYING state
            download_rows = connection.execute(
                """
                SELECT id FROM downloads
                WHERE status IN (?, ?)
                """,
                (DownloadStatus.DOWNLOADING.value, DownloadStatus.VERIFYING.value),
            ).fetchall()

            download_ids = [row["id"] for row in download_rows]

            if not download_ids:
                connection.commit()
                return []

            # Update downloads in DOWNLOADING or VERIFYING state to PAUSED
            connection.execute(
                """
                UPDATE downloads
                SET status = ?, updated_at = ?
                WHERE id IN ({})
                """.format(",".join("?" * len(download_ids))),
                [DownloadStatus.PAUSED.value, int(connection.execute("SELECT strftime('%s', 'now')").fetchone()[0])] + download_ids,
            )

            # Update chunks in DOWNLOADING or VERIFYING state to PAUSED
            # Note: We only update status, NOT last_modified, to preserve HTTP Last-Modified validators
            connection.execute(
                """
                UPDATE chunks
                SET status = ?
                WHERE download_id IN ({}) AND status IN (?, ?)
                """.format(",".join("?" * len(download_ids))),
                [ChunkStatus.PAUSED.value] + download_ids + [ChunkStatus.DOWNLOADING.value, ChunkStatus.VERIFYING.value],
            )

            connection.commit()

            # Return only the downloads that were captured before the update
            placeholders = ",".join("?" * len(download_ids))
            rows = connection.execute(
                f"SELECT * FROM downloads WHERE id IN ({placeholders})",
                download_ids,
            ).fetchall()

            # Get chunks for recovered downloads
            if not download_ids:
                return []

            chunk_rows = connection.execute(
                f"SELECT * FROM chunks WHERE download_id IN ({placeholders}) "
            "ORDER BY download_id, id",
                download_ids,
            ).fetchall()

            chunks_by_download: dict[int, list[Chunk]] = {}
            for chunk_row in chunk_rows:
                download_id = chunk_row["download_id"]
                if download_id not in chunks_by_download:
                    chunks_by_download[download_id] = []
                chunks_by_download[download_id].append(self._row_to_chunk(chunk_row))

            return [
                self._row_to_download(row, chunks_by_download.get(row["id"], []))
                for row in rows
            ]
        except Exception:
            connection.rollback()
            raise
