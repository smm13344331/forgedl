"""Focused tests for the truthful verification contract.

These tests exercise the VERIFY_DOWNLOAD handler on ``DownloadService`` (the
sole owner of download state) using isolated temporary databases, destination
files, and runtime directories. They are appended and never modify the
existing test files.
"""

import asyncio
import errno
import hashlib
import os
import time
from pathlib import Path

import pytest

from forgedl.api import AsyncServiceAPI
from forgedl.database import DownloadDatabase
from forgedl.downloader import DownloadManager
from forgedl.interactive.app import CommandExecutor, InteractiveDashboard
from forgedl.interactive.app_state import AppState
from forgedl.interactive.command_interface import ParsedCommand
from forgedl.models import Download, DownloadConfig, DownloadStatus
from forgedl.service.download_handler import DownloadService
from forgedl.service.lifecycle import ServiceLifecycle
from forgedl.utils import format_time

# SHA-256 of the empty input, used as a clearly-wrong checksum in tests.
EMPTY_SHA = hashlib.sha256(b"").hexdigest()


@pytest.fixture
def svc(tmp_path: Path):
    """Build a DownloadService wired to a fresh database, manager, and lock."""
    runtime = tmp_path / "runtime"
    runtime.mkdir()
    lifecycle = ServiceLifecycle(str(runtime))
    database = DownloadDatabase(runtime / "downloads.db")
    database.connect()
    manager = DownloadManager(database=database)
    service = DownloadService(lifecycle=lifecycle)
    service.database = database
    service.download_manager = manager
    return service


def _sha(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _make_download(
    service: DownloadService,
    name: str,
    payload: bytes,
    status: DownloadStatus = DownloadStatus.FAILED,
    error: str | None = None,
    expected_sha256: str | None = None,
    create_file: bool = True,
    extra_output: Path | None = None,
    download_id: int = 1,
    total_bytes: int | None = -1,
) -> Download:
    """Create a destination file plus a download record.

    ``payload=None`` with ``create_file=False`` leaves the destination absent;
    an empty ``payload`` creates a zero-byte file. The original download failure
    reason is recorded in ``error`` so the caller can verify it is preserved
    separately from any verification result. ``total_bytes`` is the record's
    (None: unknown); by default it is the payload's size.
    """
    target = (extra_output or service.database.db_path.parent) / name
    if create_file:
        target.write_bytes(payload or b"")

    size = len(payload) if create_file else 0
    download = Download(
        id=download_id,
        url="https://example.com/test.bin",
        output_path=target,
        total_bytes=size if total_bytes == -1 else total_bytes,
        downloaded_bytes=size,
        status=status,
        error=error,
        expected_sha256=expected_sha256,
    )
    service.database.add_download(download)
    return download


# ---------------------------------------------------------------------------
# 1. Verification of a valid existing file belonging to a failed download.
# ---------------------------------------------------------------------------
def test_verify_existing_file_for_failed_download(svc):
    """A failed download whose file still exists on disk must be verified."""
    payload = b"complete-file-content-bytes"
    _make_download(
        svc,
        "failed_valid.bin",
        payload,
        status=DownloadStatus.FAILED,
        error="collision on part04",
    )

    result = svc.verify_download({"download_id": 1})

    assert result.get("error") is None
    assert result.get("verified") is True
    assert result["sha256"] == _sha(payload)
    assert result["actual_size"] == len(payload)
    assert result["expected_sha256"] is None
    assert result["existing_download_error"] == "collision on part04"

    # The download record is now VERIFIED; the original failure is preserved
    # separately in the response (the download itself was not retried).
    reloaded = svc.database.get_download(1)
    assert reloaded.status == DownloadStatus.VERIFIED
    assert reloaded.verified_at is not None
    assert reloaded.verification_error is None
    assert reloaded.actual_size == len(payload)
    assert reloaded.downloaded_bytes == len(payload)


# ---------------------------------------------------------------------------
# 2. Verification when the destination does not exist.
# ---------------------------------------------------------------------------
def test_verify_missing_destination(svc):
    """Verify reports a verification error but never marks the file verified."""
    _make_download(
        svc,
        "absent.bin",
        payload=b"",
        status=DownloadStatus.FAILED,
        error="collision on part04",
        create_file=False,
    )

    result = svc.verify_download({"download_id": 1})

    assert result.get("verified") is False
    assert "does not exist" in result["verification_error"].lower()
    assert result["existing_download_error"] == "collision on part04"
    assert result["download_id"] == 1

    # The failed download's original failure is preserved.
    reloaded = svc.database.get_download(1)
    assert reloaded.status == DownloadStatus.FAILED
    assert reloaded.verification_error is not None


# ---------------------------------------------------------------------------
# 3. Verification when the destination is empty.
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("total", [1000, None], ids=["known-total", "unknown-total"])
def test_verify_empty_destination(svc, total):
    """An empty file is not a valid partial; we must not treat it as verified:
    the server said the file has 1,000 bytes, or gave no size, and closed."""
    _make_download(
        svc, "empty.bin", payload=b"", status=DownloadStatus.FAILED, total_bytes=total
    )

    result = svc.verify_download({"download_id": 1})

    assert result.get("verified") is False
    assert result["verification_error"] == "Destination file is empty"
    reloaded = svc.database.get_download(1)
    assert reloaded.status == DownloadStatus.FAILED
    assert reloaded.actual_size is None


@pytest.mark.parametrize(
    ("status", "error"),
    [
        (DownloadStatus.COMPLETED, None),
        # The record an earlier verify failed as 'Destination file is empty'.
        (DownloadStatus.FAILED, "Destination file is empty"),
    ],
    ids=["completed", "failed-by-an-earlier-verify"],
)
def test_verify_an_empty_file_of_a_download_of_0_bytes(
    svc, monkeypatch, status, error
):
    """#77: a 200 with Content-Length 0 completes with an empty file, its total
    0 bytes, and verify failed it as 'Destination file is empty', exited 1 and
    marked it failed. That file is the download's, and passes; its recorded
    size, 0, is read back as 0, so a second verify writes nothing."""
    monkeypatch.setattr(time, "time", lambda: 1_767_000_000.0)
    download = _make_download(svc, "empty.bin", b"", status=status)
    download.verification_error = error
    svc.database.update_download(download)

    result = svc.verify_download({"download_id": 1})

    assert result["verified"] is True, result
    assert (result["sha256"], result["actual_size"]) == (EMPTY_SHA, 0)
    reloaded = svc.database.get_download(1)
    assert reloaded.status == DownloadStatus.VERIFIED
    assert (reloaded.sha256, reloaded.actual_size) == (EMPTY_SHA, 0)
    assert reloaded.verification_error is None

    writes = []
    svc.database.update_download = writes.append
    assert svc.verify_download({"download_id": 1})["verified"] is True
    assert writes == []


def test_an_empty_file_of_0_bytes_with_another_expected_sha256_fails(svc):
    """An expected SHA-256 is still checked for an empty file of 0 bytes."""
    _make_download(svc, "empty.bin", b"", status=DownloadStatus.COMPLETED)

    result = svc.verify_download({"download_id": 1, "expected_sha256": _sha(b"x")})

    assert result["verified"] is False
    assert result["checksum_mismatch"] is True
    assert result["verification_error"] == "SHA-256 checksum mismatch"
    assert svc.database.get_download(1).status == DownloadStatus.FAILED


def test_verify_a_destination_that_is_a_folder(svc):
    """#77: verify of a download refused as a folder said 'Cannot read
    destination file for verification: [Errno 21] Is a directory' and gave
    the folder's own size, 4,096 bytes, as the file's, where verify --all says
    'its destination is not a file'. It says so too, with no size."""
    folder = svc.database.db_path.parent / "a.bin"
    folder.mkdir()
    _make_download(
        svc,
        "a.bin",
        b"",
        error=f"Destination is a folder, not a file: {folder}",
        create_file=False,
        total_bytes=None,
    )

    result = svc.verify_download({"download_id": 1})

    assert result == {
        "verified": False,
        "verification_error": f"Destination is not a file: {folder}",
        "existing_download_error": f"Destination is a folder, not a file: {folder}",
        "download_id": 1,
    }
    reloaded = svc.database.get_download(1)
    assert reloaded.status == DownloadStatus.FAILED
    assert reloaded.verification_error == f"Destination is not a file: {folder}"
    assert reloaded.error == f"Destination is a folder, not a file: {folder}"
    assert reloaded.actual_size is None
    assert folder.is_dir()


def test_verify_all_names_a_completed_download_s_folder_as_not_a_file(svc):
    """A completed download whose destination became a folder is an error in
    verify --all, named as verify names it, never 'Is a directory'."""
    _make_download(svc, "a.bin", b"x" * 100, status=DownloadStatus.COMPLETED)
    folder = svc.database.db_path.parent / "a.bin"
    folder.unlink()
    folder.mkdir()

    outcome = svc.bulk_verify_downloads({})

    assert outcome["results"] == [
        {
            "download_id": 1,
            "verified": False,
            "error": f"Destination is not a file: {folder}",
        }
    ]
    assert outcome["summary"]["errors"] == 1


# ---------------------------------------------------------------------------
# 4. Verification with a known expected SHA-256 (match).
# ---------------------------------------------------------------------------
def test_verify_with_matching_expected_sha256(svc):
    """A correct expected checksum verifies successfully."""
    payload = b"matching-checksum-content"
    _make_download(
        svc,
        "matching.bin",
        payload,
        status=DownloadStatus.FAILED,
        expected_sha256=_sha(payload),
    )

    result = svc.verify_download({"download_id": 1})

    assert result.get("error") is None
    assert result.get("verified") is True
    assert result["sha256"] == _sha(payload)
    assert result["expected_sha256"] == _sha(payload)
    assert result["actual_size"] == len(payload)

    reloaded = svc.database.get_download(1)
    assert reloaded.status == DownloadStatus.VERIFIED
    assert reloaded.verification_error is None


# ---------------------------------------------------------------------------
# 5. Verification with an incorrect expected SHA-256 (mismatch).
# ---------------------------------------------------------------------------
def test_verify_with_wrong_expected_sha256(svc):
    """A wrong expected checksum fails verification and is persisted."""
    payload = b"tampered-content-bytes"
    _make_download(
        svc,
        "wrong.bin",
        payload,
        status=DownloadStatus.FAILED,
        expected_sha256="0" * 64,
    )

    result = svc.verify_download({"download_id": 1})

    assert result.get("verified") is False
    assert result.get("error") is None
    assert "checksum mismatch" in result["verification_error"].lower()
    assert result["sha256"] == _sha(payload)
    assert result["expected_sha256"] == "0" * 64

    # The verification failure is preserved separately from the original
    # download failure.
    reloaded = svc.database.get_download(1)
    assert reloaded.verification_error is not None
    assert "checksum mismatch" in reloaded.verification_error.lower()


# ---------------------------------------------------------------------------
# 6. Verification without an expected checksum.
# ---------------------------------------------------------------------------
def test_verify_without_expected_sha256(svc):
    """Without an expected checksum we only verify available integrity criteria."""
    payload = b"content-verified-against-availability-only"
    _make_download(
        svc,
        "no_expected.bin",
        payload,
        status=DownloadStatus.FAILED,
    )

    result = svc.verify_download({"download_id": 1})

    assert result.get("error") is None
    assert result.get("verified") is True
    # The result must clearly state the verification only checked the
    # available integrity criteria (readability + size), not a checksum.
    assert result["verification_note"].lower().startswith("no expected sha-256")
    assert result["sha256"] == _sha(payload)
    assert result["expected_sha256"] is None

    reloaded = svc.database.get_download(1)
    assert reloaded.status == DownloadStatus.VERIFIED
    # The note is in-memory only; the persisted failure field stays None.
    assert reloaded.verification_error is None
    # The stored expected_sha256 stays None (we did not invent one).
    assert reloaded.expected_sha256 is None


# ---------------------------------------------------------------------------
# 7. Invalid download IDs.
# ---------------------------------------------------------------------------
def test_verify_invalid_download_id(svc):
    result = svc.verify_download({"download_id": 99999})

    assert result.get("error") is not None
    assert result["error"]["code"] == 404
    assert "not found" in result["error"]["message"].lower()


def test_verify_missing_download_id(svc):
    result = svc.verify_download({})

    assert result.get("error") is not None
    assert result["error"]["code"] == 400


# ---------------------------------------------------------------------------
# 8. IPC request rejection and execution failure.
# ---------------------------------------------------------------------------
def test_verify_rejects_active_download(svc):
    """A download still in an in-progress state is rejected, not verified."""
    _make_download(
        svc,
        "active.bin",
        b"partial",
        status=DownloadStatus.DOWNLOADING,
    )

    result = svc.verify_download({"download_id": 1})

    assert result.get("error") is not None
    assert result["error"]["code"] == 400
    assert "downloading" in result["error"]["message"].lower()
    # The download must not be transitioned to VERIFIED while downloading.
    reloaded = svc.database.get_download(1)
    assert reloaded.status == DownloadStatus.DOWNLOADING


def test_verify_missing_download_manager(svc):
    service = svc
    service.download_manager = None
    _make_download(svc, "nomgr.bin", b"content")

    result = service.verify_download({"download_id": 1})

    assert result.get("error") is not None
    assert result["error"]["code"] == 500
    assert "download manager" in result["error"]["message"].lower()


def test_verify_malformed_expected_sha256(svc):
    _make_download(svc, "malformed.bin", b"content")

    result = svc.verify_download({"download_id": 1, "expected_sha256": "not-a-hash"})

    assert result.get("error") is not None
    assert result["error"]["code"] == 400
    assert "hex" in result["error"]["message"].lower()
    # The download must be untouched; not even expected_sha256 stored.
    reloaded = svc.database.get_download(1)
    assert reloaded.status == DownloadStatus.FAILED
    assert reloaded.expected_sha256 is None


def test_verify_unreadable_destination(svc):
    """Execution failure reading the file is surfaced, not swallowed."""
    _make_download(svc, "unreadable.bin", b"content")

    download = svc.database.get_download(1)
    download.output_path = Path("/proc/nonexistent-cannot-read")
    svc.database.update_download(download)

    result = svc.verify_download({"download_id": 1})

    assert result.get("verified") is False
    assert result["verification_error"] is not None
    assert "read" in result["verification_error"].lower()


def test_verify_rejects_non_downloads(svc):
    """Only downloads may be verified."""
    result = svc.verify_download({"download_id": 99999})

    assert result.get("error") is not None
    assert result["error"]["code"] == 404
    assert "not found" in result["error"]["message"].lower()


# ---------------------------------------------------------------------------
# 9. Correct persistence of verification state.
# ---------------------------------------------------------------------------
def test_verification_state_persisted(svc):
    payload = b"persisted-verification"
    _make_download(svc, "persist.bin", payload, status=DownloadStatus.FAILED)

    svc.verify_download({"download_id": 1})

    reloaded = svc.database.get_download(1)
    assert reloaded.status == DownloadStatus.VERIFIED
    assert reloaded.verified_at is not None
    assert reloaded.sha256 == _sha(payload)
    assert reloaded.actual_size == len(payload)
    assert reloaded.downloaded_bytes == len(payload)
    assert reloaded.error is None


def test_expected_sha256_persisted(svc):
    payload = b"content-with-persisted-expected"
    expected = _sha(payload)
    _make_download(svc, "persist_expected.bin", payload, expected_sha256=expected)

    svc.verify_download({"download_id": 1})

    reloaded = svc.database.get_download(1)
    assert reloaded.expected_sha256 == expected
    assert reloaded.status == DownloadStatus.VERIFIED


def test_download_failure_reason_preserved(svc):
    """Verification results must not clobber the original download failure."""
    payload = b"preserve-original-failure"
    _make_download(
        svc,
        "preserve.bin",
        payload,
        status=DownloadStatus.FAILED,
        error="original download collision",
    )

    svc.verify_download({"download_id": 1})

    reloaded = svc.database.get_download(1)
    # The download failed but the file was verified, so the original error
    # remains recorded separately from the verification result.
    assert reloaded.error == "original download collision"


# ---------------------------------------------------------------------------
# 10. Consistent list and info output after verification.
# ---------------------------------------------------------------------------
def test_list_and_info_consistent_after_verification(svc):
    payload = b"consistent-output"
    _make_download(svc, "consistent.bin", payload, status=DownloadStatus.FAILED)

    svc.verify_download({"download_id": 1})

    listing = svc.list_downloads({})
    info = svc.get_download({"download_id": 1})

    listed = next(d for d in listing["downloads"] if d["id"] == 1)
    detailed = info["download"]

    assert listed["status"] == "verified"
    assert detailed["status"] == "verified"
    assert listed["status"] == detailed["status"]
    assert listed["sha256"] == detailed["sha256"] == _sha(payload)
    assert listed["actual_size"] == detailed["actual_size"] == len(payload)
    # Verified downloads report their size, not zero bytes.
    assert listed["downloaded_bytes"] == len(payload)
    assert detailed["downloaded_bytes"] == len(payload)
    # Integrity field is populated.
    assert listed["verified_at"]
    assert detailed["verified_at"]


# ---------------------------------------------------------------------------
# 11. Repeated verification requests.
# ---------------------------------------------------------------------------
def test_repeated_verification_requests(svc):
    payload = b"repeatable-content"
    _make_download(svc, "repeat.bin", payload, status=DownloadStatus.FAILED)

    first = svc.verify_download({"download_id": 1})
    assert first.get("verified") is True
    first_verified_at = first["verified_at"]
    first_sha = first["sha256"]

    # Re-verifying an already verified file should succeed again and be
    # idempotent (the stored verified_at should not change).
    second = svc.verify_download({"download_id": 1})
    assert second.get("verified") is True
    assert second["verified_at"] == first_verified_at
    assert second["sha256"] == first_sha

    reloaded = svc.database.get_download(1)
    assert reloaded.status == DownloadStatus.VERIFIED
    assert reloaded.verified_at == first_verified_at


def test_a_repeat_pass_seconds_later_changes_nothing(svc, monkeypatch):
    """#69: verify 1, wait 2 s, verify 1, info 1: the second pass moved info's
    Updated and Verified at, though it found the file as the first did. The
    pass set its own time before it was compared with the record, so a repeat
    changed nothing only within the same second. Neither moves now, for
    verify --all either, and nothing is written."""
    clock = [1_767_000_000.0]
    monkeypatch.setattr(time, "time", lambda: clock[0])
    _make_download(svc, "repeat.bin", b"the same file", status=DownloadStatus.COMPLETED)
    first = svc.verify_download({"download_id": 1})
    recorded = svc.database.get_download(1)
    writes = []
    svc.database.update_download = writes.append

    clock[0] += 2
    second = svc.verify_download({"download_id": 1})
    clock[0] += 2
    bulk = svc.bulk_verify_downloads({})
    shown = svc.get_download({"download_id": 1})["download"]

    assert first["verified"] and second["verified"]
    assert bulk["summary"]["verified"] == 1
    assert second["verified_at"] == first["verified_at"] == 1_767_000_000
    assert (shown["verified_at"], shown["updated_at"]) == (
        recorded.verified_at,
        recorded.updated_at,
    )
    assert recorded.updated_at == 1_767_000_000
    assert writes == []


def _set_updated_at(svc, when: int) -> None:
    record = svc.database.get_download(1)
    record.updated_at = when
    svc.database.update_download(record)


def test_a_verify_that_changes_the_record_moves_its_updated_at(svc):
    """#69: download a file, verify it, change a byte, verify it again (now
    failed): ``info``'s Updated still showed the download's own time, though
    each verify changed the record. A verify that changes a verification value
    moves it; one that changes nothing leaves it."""
    payload = b"the file as it was downloaded"
    download = _make_download(
        svc, "moved.bin", payload, status=DownloadStatus.COMPLETED
    )
    path = download.output_path
    _set_updated_at(svc, 1000)
    started = int(time.time())

    passed = svc.verify_download({"download_id": 1})
    after_pass = svc.database.get_download(1).updated_at
    _set_updated_at(svc, 1000)
    path.write_bytes(b"X" + payload[1:])
    failed = svc.verify_download({"download_id": 1})
    after_fail = svc.database.get_download(1).updated_at
    _set_updated_at(svc, 1000)
    again = svc.verify_download({"download_id": 1})
    after_same_failure = svc.database.get_download(1)

    assert passed["verified"] is True and failed["verified"] is False
    assert again["verified"] is False
    assert after_pass >= started
    assert after_fail >= started
    assert after_same_failure.status == DownloadStatus.FAILED
    assert after_same_failure.updated_at == 1000


# ---------------------------------------------------------------------------
# 12. Existing destination files remain untouched.
# ---------------------------------------------------------------------------
def test_destination_file_untouched(svc):
    payload = b"pre-existing-content-bytes-not-touched"
    _make_download(svc, "untouched.bin", payload, status=DownloadStatus.FAILED)

    # Snapshot file bytes and mtime to prove we never write to the destination.
    target = svc.database.db_path.parent / "untouched.bin"
    before_bytes = target.read_bytes()
    before_stat = target.stat()

    svc.verify_download({"download_id": 1})

    after_bytes = target.read_bytes()
    after_stat = target.stat()

    # File content is identical (not overwritten/truncated/deleted).
    assert after_bytes == before_bytes == payload
    assert target.exists()
    # We must not have truncated the file to zero bytes.
    assert after_stat.st_size == before_stat.st_size
    assert after_stat.st_size == len(payload)


def test_destination_file_untouched_on_failure(svc):
    """A failing verification must not touch the existing file either."""
    payload = b"untouched-on-failure"
    _make_download(svc, "onfail.bin", payload, status=DownloadStatus.FAILED)

    target = svc.database.db_path.parent / "onfail.bin"
    before_bytes = target.read_bytes()
    before_stat = target.stat()

    # Wrong expected checksum fails verification.
    svc.verify_download(
        {"download_id": 1, "expected_sha256": "0" * 64}
    )

    after_bytes = target.read_bytes()
    after_stat = target.stat()

    assert after_bytes == before_bytes == payload
    assert after_stat.st_size == before_stat.st_size


def test_destination_file_untouched_on_empty(svc):
    """An empty destination must not be created or truncated by verification."""
    _make_download(svc, "empty_untouched.bin", b"", status=DownloadStatus.FAILED)

    target = svc.database.db_path.parent / "empty_untouched.bin"
    before_stat = target.stat()

    svc.verify_download({"download_id": 1})

    assert target.stat().st_size == before_stat.st_size == 0


def test_no_unintended_files_created(svc):
    """Verification must not create sibling files beyond infrastructure."""
    _make_download(svc, "no_siblings.bin", b"content", status=DownloadStatus.FAILED)

    parent = svc.database.db_path.parent
    before = {p.name for p in parent.iterdir()}

    svc.verify_download({"download_id": 1})

    after = {p.name for p in parent.iterdir()}
    # The only new file that may appear is the database coordination lock
    # (``forgedl-db.lock``) that the service creates when it writes state.
    # Every other directory entry must have already been present.
    allowed_new = {"forgedl-db.lock"}
    new_files = after - before
    assert new_files <= allowed_new


# ---------------------------------------------------------------------------
# 15. A file larger than its download (#35).
# ---------------------------------------------------------------------------
def test_verify_file_larger_than_its_record(svc):
    """#35: verify wrote the file's size as the bytes downloaded, above the
    total, and no record could be read back. It is a size mismatch now, and
    the record keeps its bytes."""
    payload = b"downloaded-content"
    download = _make_download(svc, "grown.bin", payload, status=DownloadStatus.COMPLETED)
    grown = payload + b"extra\n"
    download.output_path.write_bytes(grown)

    result = svc.verify_download({"download_id": 1})

    assert result["verified"] is False
    assert result["size_mismatch"] is True
    assert result["verification_error"] == (
        f"Size mismatch: expected {len(payload)} bytes, the file has {len(grown)}"
    )
    assert result["actual_size"] == len(grown)
    assert result["sha256"] == _sha(grown)

    row = svc.database.connection.execute(
        "SELECT downloaded_bytes, total_bytes FROM downloads WHERE id = 1"
    ).fetchone()
    assert (row["downloaded_bytes"], row["total_bytes"]) == (len(payload), len(payload))
    reloaded = svc.database.get_download(1)
    assert reloaded.status == DownloadStatus.FAILED
    assert reloaded.verification_error.startswith("Size mismatch")
    assert reloaded.verified_at is None

    # The service still reads every record: list, info and the stream.
    assert [d["id"] for d in svc.list_downloads({})["downloads"]] == [1]
    assert svc.get_download({"download_id": 1})["download"]["status"] == "failed"
    assert [d.id for d in svc.stream_snapshot().downloads] == [1]


def test_a_record_over_its_total_is_still_served(svc, caplog):
    """#35: a record an earlier verify left with more bytes than its total
    blocks no other: the service lists, shows and streams them all."""
    payload = b"downloaded-content"
    _make_download(svc, "grown.bin", payload, status=DownloadStatus.VERIFIED)
    svc.database.add_download(
        Download(
            id=2,
            url="https://example.com/other.bin",
            output_path=svc.database.db_path.parent / "other.bin",
            total_bytes=10,
            downloaded_bytes=10,
            status=DownloadStatus.COMPLETED,
        )
    )
    svc.database.connection.execute(
        "UPDATE downloads SET downloaded_bytes = ? WHERE id = 1", (len(payload) + 6,)
    )
    svc.database.connection.commit()

    with caplog.at_level("WARNING", logger="forgedl.database"):
        listed = svc.list_downloads({})["downloads"]
        history = svc.get_history({"statuses": ["verified", "completed"]})["downloads"]
        info = svc.get_download({"download_id": 1})["download"]
        snapshot = svc.stream_snapshot()

    assert sorted(d["id"] for d in listed) == [1, 2]
    assert sorted(d["id"] for d in history) == [1, 2]
    assert info["downloaded_bytes"] == info["total_bytes"] == len(payload)
    assert sorted(d.id for d in snapshot.downloads) == [1, 2]
    assert any("Download 1" in r.getMessage() for r in caplog.records)


@pytest.fixture
def grown_download(tmp_path: Path):
    """A completed download of 10,240 bytes whose file grew by 6, and a second
    one, in the service's database before the service starts; the service
    then runs and is stopped after the test."""
    from forgedl import api
    from forgedl.utils import get_database_path

    database = DownloadDatabase(get_database_path())
    database.connect()
    grown = tmp_path / "grown.bin"
    grown.write_bytes(b"x" * 10240 + b"extra\n")
    other = tmp_path / "other.bin"
    other.write_bytes(b"y" * 100)
    for download_id, path, size in ((1, grown, 10240), (2, other, 100)):
        database.add_download(
            Download(
                id=download_id,
                url=f"http://127.0.0.1:9/{path.name}",
                output_path=path,
                total_bytes=size,
                downloaded_bytes=size,
                status=DownloadStatus.COMPLETED,
            )
        )
    database.close()

    lifecycle = api.get_lifecycle()
    api.start_service(timeout=10.0, lifecycle=lifecycle)
    try:
        yield lifecycle
    finally:
        api.stop_service(lifecycle=lifecycle)


async def test_after_verify_of_a_larger_file_every_command_and_the_app_work(
    grown_download, monkeypatch
):
    """#35, the CLI against a running service: verify reports the mismatch and
    exits 1; list, info, the app's snapshot and flush then all still work and
    show the download, where before each failed for every download."""
    from rich.console import Console
    from typer.testing import CliRunner

    from forgedl import cli
    from forgedl.api import AsyncEventStream
    from forgedl.interactive.app_state import AppState
    from forgedl.interactive.producer import ServiceProducer

    monkeypatch.setattr(
        cli, "console", Console(width=300, force_terminal=False, color_system=None)
    )
    runner = CliRunner()

    verified = runner.invoke(cli.app, ["verify", "1"])
    assert verified.exit_code == 1, verified.output
    assert (
        "Download 1 verification failed: Size mismatch: expected 10240 bytes, "
        "the file has 10246"
    ) in verified.output

    listed = runner.invoke(cli.app, ["list"])
    assert listed.exit_code == 0, listed.output
    rows = [line for line in listed.output.splitlines() if ".bin" in line]
    assert len(rows) == 2
    assert "failed" in next(row for row in rows if "grown.bin" in row)

    info = runner.invoke(cli.app, ["info", "1"])
    assert info.exit_code == 0, info.output
    assert "Download ID: 1" in info.output
    assert "Status: failed" in info.output
    assert "Downloaded: 10,240 bytes" in info.output

    # The interactive app: it connects, and its snapshot holds both downloads.
    state = AppState()
    producer = ServiceProducer(
        state, grown_download, AsyncEventStream.at(grown_download.get_socket_path())
    )
    try:
        assert await producer.connect()
    finally:
        await producer.stop()
    assert state.snapshot.connection.service_connected
    assert state.snapshot.download(1).status == "failed"
    assert state.snapshot.download(2) is not None

    flushed = runner.invoke(cli.app, ["flush", "--yes"])
    assert flushed.exit_code == 0, flushed.output
    assert "Deleted 2 download records" in flushed.output


# ---------------------------------------------------------------------------
# 16. A truncated or changed file, and verify --all (#36).
# ---------------------------------------------------------------------------
def _stored(service: DownloadService, download_id: int = 1) -> tuple:
    """The record's bytes downloaded, size and SHA-256, as stored."""
    row = service.database.connection.execute(
        "SELECT downloaded_bytes, actual_size, sha256 FROM downloads WHERE id = ?",
        (download_id,),
    ).fetchone()
    return row["downloaded_bytes"], row["actual_size"], row["sha256"]


def test_verify_truncated_file(svc):
    """#36: a file smaller than its download passed, and list then showed it
    verified. It is a size mismatch, as a larger one is (#35)."""
    payload = b"x" * 10240
    download = _make_download(svc, "small.bin", payload, status=DownloadStatus.COMPLETED)
    download.output_path.write_bytes(payload[:5000])

    result = svc.verify_download({"download_id": 1})

    assert result["verified"] is False
    assert result["size_mismatch"] is True
    assert result["verification_error"] == (
        "Size mismatch: expected 10240 bytes, the file has 5000"
    )
    assert result["actual_size"] == 5000
    reloaded = svc.database.get_download(1)
    assert reloaded.status == DownloadStatus.FAILED
    assert reloaded.verified_at is None
    assert _stored(svc) == (10240, None, None)
    listed = svc.list_downloads({})["downloads"][0]
    assert (listed["status"], listed["verified_at"]) == ("failed", None)


def test_verify_same_size_changed_file(svc):
    """#36: with no expected SHA-256, a file changed since its last verify
    passed, and its SHA-256 replaced the stored one. It fails against the
    stored one, again after a second change, and passes once restored."""
    payload = b"original-content-of-the-file"
    download = _make_download(svc, "text.txt", payload, status=DownloadStatus.COMPLETED)
    assert svc.verify_download({"download_id": 1})["verified"] is True

    for changed in (b"X" + payload[1:], b"XY" + payload[2:]):
        download.output_path.write_bytes(changed)
        result = svc.verify_download({"download_id": 1})

        assert result["verified"] is False
        assert result["sha256_changed"] is True
        assert result["verification_error"] == "SHA-256 changed since the last verify"
        assert result["sha256"] == _sha(changed)
        assert result["stored_sha256"] == _sha(payload)
        assert "size_mismatch" not in result
        assert svc.database.get_download(1).status == DownloadStatus.FAILED
        assert _stored(svc) == (len(payload), len(payload), _sha(payload))

    download.output_path.write_bytes(payload)
    assert svc.verify_download({"download_id": 1})["verified"] is True
    reloaded = svc.database.get_download(1)
    assert (reloaded.status, reloaded.verification_error) == (
        DownloadStatus.VERIFIED,
        None,
    )


@pytest.mark.parametrize(
    ("change", "params"),
    [
        (lambda payload: payload[:-4], {}),
        (lambda payload: payload + b"more", {}),
        (lambda payload: b"Z" + payload[1:], {}),
        (lambda payload: payload, {"expected_sha256": EMPTY_SHA}),
    ],
    ids=["truncated", "larger", "changed", "expected-sha256"],
)
def test_a_failed_verify_keeps_the_stored_size_and_sha256(svc, change, params):
    """#36: a failed verify never writes the file on disk into the record."""
    payload = b"content-that-passed-its-first-verify"
    download = _make_download(svc, "kept.bin", payload, status=DownloadStatus.COMPLETED)
    assert svc.verify_download({"download_id": 1})["verified"] is True
    download.output_path.write_bytes(change(payload))

    result = svc.verify_download({"download_id": 1, **params})

    assert result["verified"] is False
    assert _stored(svc) == (len(payload), len(payload), _sha(payload))


def test_an_unchanged_file_passes_every_verify(svc):
    """#36: an unchanged file passes its first verify and each one after,
    against its size and the stored SHA-256, and with the expected one."""
    payload = b"unchanged-content"
    _make_download(svc, "same.bin", payload, status=DownloadStatus.COMPLETED)

    for params in ({}, {}, {"expected_sha256": _sha(payload)}):
        result = svc.verify_download({"download_id": 1, **params})
        assert result["verified"] is True, result
        assert result["sha256"] == _sha(payload)

    assert svc.database.get_download(1).status == DownloadStatus.VERIFIED
    assert _stored(svc) == (len(payload), len(payload), _sha(payload))


def test_an_expected_sha256_is_kept_after_its_verify_fails(svc):
    """#59: an expected SHA-256 given to a verify that failed, such as a
    mistyped one, is kept: a later verify without one compares the unchanged
    file with it, as verify --help says, until another is given."""
    payload = b"unchanged-file-checked-with-a-mistyped-sha256"
    _make_download(svc, "mistyped.bin", payload, status=DownloadStatus.COMPLETED)
    assert svc.verify_download({"download_id": 1})["verified"] is True

    mistyped = svc.verify_download({"download_id": 1, "expected_sha256": "0" * 64})
    plain = svc.verify_download({"download_id": 1})

    assert mistyped["verified"] is False
    assert plain["verified"] is False
    assert plain["verification_error"] == "SHA-256 checksum mismatch"
    assert plain["expected_sha256"] == "0" * 64

    corrected = svc.verify_download({"download_id": 1, "expected_sha256": _sha(payload)})
    assert corrected["verified"] is True
    assert svc.verify_download({"download_id": 1})["verified"] is True
    assert svc.database.get_download(1).expected_sha256 == _sha(payload)


def test_with_no_known_total_the_verified_size_is_the_reference(svc):
    """#36: a download whose server gave no size is checked against the size
    its last passing verify recorded."""
    payload = b"served-with-no-content-length"
    download = _make_download(svc, "nolength.bin", payload, status=DownloadStatus.COMPLETED)
    download.total_bytes = None
    svc.database.update_download(download)
    assert svc.verify_download({"download_id": 1})["verified"] is True
    download.output_path.write_bytes(payload[:10])

    result = svc.verify_download({"download_id": 1})

    assert result["size_mismatch"] is True
    assert result["verification_error"] == (
        f"Size mismatch: expected {len(payload)} bytes, the file has 10"
    )


def test_verify_all_applies_the_same_checks(svc):
    """#36: verify --all passed truncated and changed files too. Each fails
    as verify fails it, marked failed with why, and writes no size or SHA-256
    of the file; an unchanged one passes."""
    payload = b"y" * 100
    truncated = _make_download(
        svc, "truncated.bin", payload, status=DownloadStatus.COMPLETED, download_id=1
    )
    truncated.output_path.write_bytes(payload[:60])
    _make_download(
        svc, "unchanged.bin", payload, status=DownloadStatus.COMPLETED, download_id=2
    )
    changed = _make_download(
        svc, "changed.bin", payload, status=DownloadStatus.COMPLETED, download_id=3
    )
    assert svc.verify_download({"download_id": 3})["verified"] is True
    changed.output_path.write_bytes(b"z" + payload[1:])
    _make_download(
        svc,
        "wrong.bin",
        payload,
        status=DownloadStatus.COMPLETED,
        expected_sha256=EMPTY_SHA,
        download_id=4,
    )

    outcome = svc.bulk_verify_downloads({})

    results = {result["download_id"]: result for result in outcome["results"]}
    assert results[1]["verified"] is False
    assert results[1]["size_mismatch"] is True
    assert (results[1]["expected_size"], results[1]["size"]) == (100, 60)
    assert results[1]["error"] == "Size mismatch: expected 100 bytes, the file has 60"
    assert results[2]["verified"] is True
    assert results[3]["verified"] is False
    assert results[3]["sha256_changed"] is True
    assert results[3]["stored_sha256"] == _sha(payload)
    assert results[3]["error"] == "SHA-256 changed since the last verify"
    assert results[4]["verified"] is False
    assert results[4]["checksum_mismatch"] is True
    summary = outcome["summary"]
    assert (summary["verified"], summary["size_mismatches"]) == (1, 1)
    assert (summary["invalid_checksums"], summary["errors"]) == (2, 0)

    # A failure marks the download failed with why, as verify does, and writes
    # no size, SHA-256 or verified time of the file.
    for download_id in (1, 3, 4):
        failed = svc.database.get_download(download_id)
        assert failed.status == DownloadStatus.FAILED
        assert failed.verification_error == results[download_id]["error"]
    assert svc.database.get_download(1).verified_at is None
    assert _stored(svc, 1) == (100, None, None)
    assert _stored(svc, 3) == (100, 100, _sha(payload))
    assert _stored(svc, 4) == (100, None, None)
    passed = svc.database.get_download(2)
    assert (passed.status, passed.verification_error) == (DownloadStatus.VERIFIED, None)


@pytest.mark.parametrize(
    ("change", "error"),
    [
        (lambda payload: payload[:40], "Size mismatch: expected 100 bytes, the file has 40"),
        (lambda payload: b"z" + payload[1:], "SHA-256 changed since the last verify"),
    ],
    ids=["truncated", "changed"],
)
def test_verify_all_marks_a_verified_download_that_fails(svc, change, error):
    """#36: a verified download whose file was then truncated or changed stayed
    verified after verify --all failed it, so list and info showed it verified.
    It is marked failed with why, as verify marks it, and passes again once the
    file is restored."""
    payload = b"v" * 100
    download = _make_download(svc, "kept.bin", payload, status=DownloadStatus.COMPLETED)
    assert svc.verify_download({"download_id": 1})["verified"] is True
    verified_at = svc.database.get_download(1).verified_at
    download.output_path.write_bytes(change(payload))

    outcome = svc.bulk_verify_downloads({})

    assert outcome["results"][0]["verified"] is False
    failed = svc.database.get_download(1)
    assert (failed.status, failed.verification_error) == (DownloadStatus.FAILED, error)
    assert failed.verified_at == verified_at
    assert _stored(svc) == (100, 100, _sha(payload))
    listed = svc.list_downloads({})["downloads"][0]
    assert (listed["status"], listed["verification_error"]) == ("failed", error)

    download.output_path.write_bytes(payload)
    assert svc.bulk_verify_downloads({})["results"][0]["verified"] is True
    restored = svc.database.get_download(1)
    assert (restored.status, restored.verification_error) == (
        DownloadStatus.VERIFIED,
        None,
    )


def test_verify_all_skips_a_failed_or_cancelled_download_with_no_file(svc):
    """#59: verify --all reported a download that never had a file (a 404, a
    cancelled one) as a missing file, a failure. A failed or cancelled one with
    no file at its destination is skipped, says why and is left as it was; a
    completed one whose file is gone is still a missing file."""
    payload = b"k" * 100
    _make_download(
        svc, "kept.bin", payload, status=DownloadStatus.COMPLETED, download_id=1
    )
    _make_download(
        svc,
        "not-found.bin",
        b"",
        status=DownloadStatus.FAILED,
        error="HTTP 404",
        create_file=False,
        download_id=2,
    )
    _make_download(
        svc,
        "cancelled.bin",
        b"",
        status=DownloadStatus.CANCELLED,
        create_file=False,
        download_id=3,
    )
    _make_download(
        svc,
        "gone.bin",
        b"",
        status=DownloadStatus.COMPLETED,
        create_file=False,
        download_id=4,
    )

    outcome = svc.bulk_verify_downloads({})

    results = {result["download_id"]: result for result in outcome["results"]}
    assert results[1]["verified"] is True
    assert results[2] == {
        "download_id": 2,
        "verified": False,
        "status": "skipped",
        "reason": "the download failed and has no file",
    }
    assert results[3] == {
        "download_id": 3,
        "verified": False,
        "status": "skipped",
        "reason": "the download was cancelled and has no file",
    }
    assert results[4]["missing_file"] is True
    assert "status" not in results[4]
    summary = outcome["summary"]
    assert (summary["verified"], summary["skipped"], summary["missing_files"]) == (
        1,
        2,
        1,
    )
    assert summary["errors"] == 0

    for download_id, status, error in (
        (2, DownloadStatus.FAILED, "HTTP 404"),
        (3, DownloadStatus.CANCELLED, None),
    ):
        skipped = svc.database.get_download(download_id)
        assert (skipped.status, skipped.error) == (status, error)
        assert skipped.verification_error is None
        assert skipped.verified_at is None


def test_verify_all_skips_a_failed_download_whose_path_is_a_folder_or_empty(svc):
    """#77: verify --all still exited 1 over a failed download with no file of
    its own: a folder at its destination (refused as one) was an error,
    'Cannot read file: [Errno 21] Is a directory', and the empty file a server
    that closed before the first byte leaves was 'Destination file is empty'.
    Both are skipped, say why and are left as they were; a completed download
    whose file was emptied after is still an error."""
    folder = svc.database.db_path.parent / "folder.bin"
    folder.mkdir()
    _make_download(
        svc,
        "folder.bin",
        b"",
        error="Destination is a folder, not a file",
        create_file=False,
        download_id=1,
    )
    _make_download(
        svc,
        "empty.bin",
        b"",
        error="Connection closed",
        download_id=2,
        total_bytes=1000,
    )
    _make_download(
        svc,
        "cut.bin",
        b"",
        status=DownloadStatus.CANCELLED,
        download_id=3,
        total_bytes=None,
    )
    _make_download(
        svc,
        "done.bin",
        b"",
        status=DownloadStatus.COMPLETED,
        download_id=4,
        total_bytes=1000,
    )

    outcome = svc.bulk_verify_downloads({})

    results = {result["download_id"]: result for result in outcome["results"]}
    assert results[1] == {
        "download_id": 1,
        "verified": False,
        "status": "skipped",
        "reason": "the download failed and its destination is not a file",
    }
    assert results[2] == {
        "download_id": 2,
        "verified": False,
        "status": "skipped",
        "reason": "the download failed and its file is empty",
    }
    assert results[3]["reason"] == "the download was cancelled and its file is empty"
    assert results[4]["error"] == "Destination file is empty"
    assert "status" not in results[4]
    summary = outcome["summary"]
    assert (summary["skipped"], summary["errors"]) == (3, 1)

    for download_id, status in (
        (1, DownloadStatus.FAILED),
        (2, DownloadStatus.FAILED),
        (3, DownloadStatus.CANCELLED),
    ):
        skipped = svc.database.get_download(download_id)
        assert skipped.status == status
        assert skipped.verification_error is None
        assert skipped.verified_at is None


def test_verify_all_passes_an_empty_file_of_a_download_of_0_bytes(svc):
    """#77: verify --all listed a completed download of an empty file, its
    total 0 bytes, as 'Error — Destination file is empty' and exited 1, and
    skipped it as 'the download failed and its file is empty' once verify had
    failed it. Its file is the download's: both are checked, and pass."""
    _make_download(svc, "done.bin", b"", status=DownloadStatus.COMPLETED)
    failed = _make_download(svc, "failed.bin", b"", download_id=2)
    failed.verification_error = "Destination file is empty"
    svc.database.update_download(failed)

    outcome = svc.bulk_verify_downloads({})

    for result in outcome["results"]:
        assert result["verified"] is True, result
        assert (result["sha256"], result["size"]) == (EMPTY_SHA, 0)
    assert outcome["summary"]["verified"] == 2
    assert outcome["summary"]["skipped"] == outcome["summary"]["errors"] == 0
    for download_id in (1, 2):
        record = svc.database.get_download(download_id)
        assert record.status == DownloadStatus.VERIFIED
        assert record.verification_error is None


@pytest.fixture
def truncated_download(tmp_path: Path):
    """A completed download of 10,240 bytes whose file was cut to 5,000, and an
    unchanged one of 100, in the service's database before the service starts;
    the service then runs and is stopped after the test."""
    from forgedl import api
    from forgedl.utils import get_database_path

    database = DownloadDatabase(get_database_path())
    database.connect()
    small = tmp_path / "small.bin"
    small.write_bytes(b"x" * 5000)
    other = tmp_path / "other.bin"
    other.write_bytes(b"y" * 100)
    for download_id, path, size in ((1, small, 10240), (2, other, 100)):
        database.add_download(
            Download(
                id=download_id,
                url=f"http://127.0.0.1:9/{path.name}",
                output_path=path,
                total_bytes=size,
                downloaded_bytes=size,
                status=DownloadStatus.COMPLETED,
            )
        )
    database.close()

    lifecycle = api.get_lifecycle()
    api.start_service(timeout=10.0, lifecycle=lifecycle)
    try:
        yield lifecycle
    finally:
        api.stop_service(lifecycle=lifecycle)


def test_cli_verify_of_a_truncated_file_and_verify_all(
    truncated_download, tmp_path, monkeypatch
):
    """#36, the CLI against a running service: verify of a truncated file
    names the size mismatch and exits 1, list shows no check mark for it, an
    unchanged file passes with 0, and verify --all names the failure and
    exits 1. A verified file changed after is failed by verify --all, and list
    and info then show it failed."""
    from rich.console import Console
    from typer.testing import CliRunner

    from forgedl import cli

    monkeypatch.setattr(
        cli, "console", Console(width=300, force_terminal=False, color_system=None)
    )
    runner = CliRunner()

    verified = runner.invoke(cli.app, ["verify", "1"])
    assert verified.exit_code == 1, verified.output
    assert (
        "Download 1 verification failed: Size mismatch: expected 10240 bytes, "
        "the file has 5000"
    ) in verified.output

    listed = runner.invoke(cli.app, ["list"])
    assert listed.exit_code == 0, listed.output
    row = next(line for line in listed.output.splitlines() if "small.bin" in line)
    assert "failed" in row
    assert "✓" not in row

    passed = runner.invoke(cli.app, ["verify", "2"])
    assert passed.exit_code == 0, passed.output
    assert "Download 2 verified successfully." in passed.output

    every = runner.invoke(cli.app, ["verify", "--all", "--yes"])
    assert every.exit_code == 1, every.output
    lines = every.output.splitlines()
    assert "ID 1: Size mismatch — expected 10240 bytes, the file has 5000" in lines
    assert any(line.startswith("ID 2: Verified") for line in lines)

    # A verified download whose file then changed: verify --all fails it, and
    # list and info show it failed, never verified.
    other = tmp_path / "other.bin"
    other.write_bytes(b"z" + b"y" * 99)
    again = runner.invoke(cli.app, ["verify", "--all", "--yes"])
    assert again.exit_code == 1, again.output
    assert "ID 2: SHA-256 changed since the last verify" in again.output.splitlines()

    listed = runner.invoke(cli.app, ["list"])
    for name in ("small.bin", "other.bin"):
        row = next(line for line in listed.output.splitlines() if name in line)
        assert "failed" in row
        assert "✗" in row
        assert "✓" not in row

    for download_id, error in (
        (1, "Size mismatch: expected 10240 bytes, the file has 5000"),
        (2, "SHA-256 changed since the last verify"),
    ):
        shown = runner.invoke(cli.app, ["info", str(download_id)])
        assert shown.exit_code == 0, shown.output
        assert "Status: failed" in shown.output
        assert "  Status: FAILED" in shown.output
        assert f"  Verification error: {error}" in shown.output
        assert "VERIFIED" not in shown.output
        assert ("Last passed:" in shown.output) is (download_id == 2)


def test_cli_verify_all_with_a_download_that_got_404(tmp_path, monkeypatch):
    """#59, the CLI against a running service and a local server: after a
    download that got 404 and one that completed, verify --all skips the 404
    one, which has no file, and exits 0, since every file it checked passed.
    Once the completed one's file is gone, it names that missing file and
    exits 1."""
    from rich.console import Console
    from typer.testing import CliRunner

    from forgedl import api, cli

    from .browser_server import FileServer

    payload = b"g" * 4096
    server = FileServer({"/good.bin": payload}).start()
    try:
        api.start_service(timeout=15)
        monkeypatch.setattr(
            cli, "console", Console(width=300, force_terminal=False, color_system=None)
        )
        runner = CliRunner()
        service = api.ServiceAPI()
        good = tmp_path / "good.bin"
        missing = tmp_path / "missing.bin"
        for path, target in (("/good.bin", good), ("/missing.bin", missing)):
            added = runner.invoke(
                cli.app, ["download", server.url(path), "-o", str(target)]
            )
            assert added.exit_code == 0, added.output
        for download_id, status in ((1, "completed"), (2, "failed")):
            deadline = time.monotonic() + 20
            while service.info(download_id).status != status:
                assert time.monotonic() < deadline, service.info(download_id)
                time.sleep(0.05)
        assert not missing.exists()

        every = runner.invoke(cli.app, ["verify", "--all", "--yes"])
        assert every.exit_code == 0, every.output
        lines = every.output.splitlines()
        assert any(line.startswith("ID 1: Verified") for line in lines)
        assert "ID 2: Skipped — the download failed and has no file" in lines
        assert "Missing file —" not in every.output
        assert "  Missing files: 0" in lines
        assert "  Skipped (no file): 1" in lines
        assert service.info(2).status == "failed"

        good.unlink()
        gone = runner.invoke(cli.app, ["verify", "--all", "--yes"])
        assert gone.exit_code == 1, gone.output
        lines = gone.output.splitlines()
        assert "ID 1: Missing file — destination does not exist" in lines
        assert "ID 2: Skipped — the download failed and has no file" in lines
    finally:
        api.stop_service()
        server.stop()


# ---------------------------------------------------------------------------
# 17. The interactive app's verify and info say why a verify failed (#66).
# ---------------------------------------------------------------------------
class _AppProducer:
    """The app's producer, its requests answered by ``service``'s handlers."""

    def __init__(self, service: DownloadService) -> None:
        handlers = {
            "VERIFY_DOWNLOAD": service.verify_download,
            "GET_DOWNLOAD": service.get_download,
        }

        async def send(method: str, params: dict):
            return True, handlers[method](params), None

        self.api = AsyncServiceAPI(send)


async def _app_shows(service: DownloadService, text: str) -> list[str]:
    """The lines the app's output area shows for the command ``text``."""
    dashboard = InteractiveDashboard(app_state=AppState())
    command, *args = text.split()
    parsed = ParsedCommand(raw=text, command=command, args=args)
    executor = CommandExecutor(_AppProducer(service))
    dashboard._emit_feedback(await executor.execute(parsed, None))
    drawn = dashboard._render(dashboard.state.snapshot).plain.splitlines()
    return drawn[drawn.index("Output:") + 1 :]


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        (
            lambda path: path.write_bytes(b"x" * 5000),
            "Size mismatch: expected 10240 bytes, the file has 5000",
        ),
        (
            lambda path: path.write_bytes(b"y" * 10240),
            "SHA-256 changed since the last verify",
        ),
        (lambda path: path.unlink(), "Destination file does not exist: {path}"),
    ],
    ids=["truncated", "changed", "missing"],
)
async def test_the_app_says_why_a_verify_failed(svc, change, reason):
    """#66: the app's verify of a file that fails printed
    ``Error verify download #1: None`` and its info no verification; both
    now give the reason, as the CLI's verify and info do."""
    download = _make_download(
        svc, "kept.bin", b"x" * 10240, status=DownloadStatus.COMPLETED
    )
    assert svc.verify_download({"download_id": 1})["verified"] is True
    passed = format_time(svc.database.get_download(1).verified_at)
    change(download.output_path)
    reason = reason.format(path=download.output_path)

    verified = await _app_shows(svc, "verify 1")
    info = await _app_shows(svc, "info 1")

    assert verified[0] == f"Download #1 verification failed: {reason}"
    assert info[-4:] == [
        "  Verification:",
        "    Status: FAILED",
        f"    Verification error: {reason}",
        f"    Last passed: {passed}",
    ]
    assert not any("None" in line for line in verified + info)


async def test_the_app_gives_a_failed_file_s_size_and_sha256(svc):
    """#66: as the CLI's verify, the app gives the size and the SHA-256 of a
    file that failed, and the SHA-256 it was compared with."""
    payload = b"original-content-of-the-file"
    download = _make_download(svc, "text.txt", payload, status=DownloadStatus.COMPLETED)
    assert svc.verify_download({"download_id": 1})["verified"] is True
    changed = b"X" + payload[1:]
    download.output_path.write_bytes(changed)

    shown = await _app_shows(svc, "verify 1")

    assert shown == [
        "Download #1 verification failed: SHA-256 changed since the last verify",
        f"  Actual size: {len(changed)} bytes",
        f"  Calculated SHA-256: {_sha(changed)}",
        f"  Stored SHA-256:     {_sha(payload)}",
    ]


async def test_the_app_s_info_of_a_verified_and_an_unverified_download(svc):
    """#66: the app's info shows a download's verification as the CLI's does."""
    payload = b"verified-content"
    _make_download(svc, "good.bin", payload, status=DownloadStatus.COMPLETED)

    assert (await _app_shows(svc, "info 1"))[-1] == "  Verification: Not performed"

    assert await _app_shows(svc, "verify 1") == [
        f"Verified download #1: SHA-256={_sha(payload)}"
    ]
    verified_at = format_time(svc.database.get_download(1).verified_at)
    assert (await _app_shows(svc, "info 1"))[-5:] == [
        "  Verification:",
        "    Status: VERIFIED",
        f"    Verified at: {verified_at}",
        f"    SHA-256: {_sha(payload)}",
        f"    Actual size: {len(payload)} bytes",
    ]


# ---------------------------------------------------------------------------
# 18. info shows the expected SHA-256 a download keeps (#77).
# ---------------------------------------------------------------------------
@pytest.fixture
def cli_on(svc, monkeypatch):
    """The CLI, its requests answered by ``svc``'s handlers; returns a function
    that runs one command and gives its exit code and lines."""
    from rich.console import Console
    from typer.testing import CliRunner

    from forgedl import api, cli

    def send(method: str, params: dict):
        return True, getattr(svc, method.lower())(params), None

    monkeypatch.setattr(cli, "console", Console(width=300, color_system=None))
    monkeypatch.setattr(cli, "client", api.ServiceAPI(send))
    monkeypatch.setattr(api, "is_running", lambda *args: True)

    def run(*args: str) -> tuple[int, list[str]]:
        result = CliRunner().invoke(cli.app, list(args))
        return result.exit_code, result.output.splitlines()

    return run


def test_info_shows_the_expected_sha256_a_failed_verify_kept(svc, cli_on):
    """#77: verify --help says the download keeps an --expected-sha256 and a
    later verify compares with it, but after verify 1 -e 000...0 failed, info 1
    showed only 'Verification error: SHA-256 checksum mismatch', so a mistyped
    one was seen only by running verify again. info now shows it."""
    _make_download(svc, "kept.bin", b"k" * 100, status=DownloadStatus.COMPLETED)
    mistyped = "0" * 64

    code, verified = cli_on("verify", "1", "-e", mistyped)
    assert code == 1, verified
    assert verified[0] == (
        "✗ Download 1 verification failed: SHA-256 checksum mismatch"
    )

    code, info = cli_on("info", "1")
    assert code == 0, info
    assert info[info.index("Verification:") :] == [
        "Verification:",
        "  Status: FAILED",
        "  Verification error: SHA-256 checksum mismatch",
        f"  Expected SHA-256: {mistyped}",
    ]


def test_info_of_a_verified_download_of_0_bytes_gives_its_size(svc, cli_on):
    """#90: a download of 0 bytes (a 200 with Content-Length 0), then
    ``verify 1``, which says ``Size: 0 bytes``, then ``info 1``: its
    Verification had no ``Actual size`` line, as every other verified
    download has, since info took a size of 0 for none."""
    _make_download(svc, "empty.bin", b"", status=DownloadStatus.COMPLETED)

    code, verified = cli_on("verify", "1")
    assert code == 0, verified
    assert "  Size: 0 bytes" in verified

    code, info = cli_on("info", "1")
    assert code == 0, info
    verified_at = format_time(svc.database.get_download(1).verified_at)
    assert info[info.index("Verification:") :] == [
        "Verification:",
        "  Status: VERIFIED",
        f"  Verified at: {verified_at}",
        f"  SHA-256: {EMPTY_SHA}",
        "  Actual size: 0 bytes",
    ]


async def test_the_app_s_info_of_a_verified_download_of_0_bytes_gives_its_size(svc):
    """#90: the app's info, by the same code as the CLI's, had no ``Actual
    size`` line for a verified file of 0 bytes either."""
    _make_download(svc, "empty.bin", b"", status=DownloadStatus.COMPLETED)
    assert svc.verify_download({"download_id": 1})["verified"] is True

    assert (await _app_shows(svc, "info 1"))[-2:] == [
        f"    SHA-256: {EMPTY_SHA}",
        "    Actual size: 0 bytes",
    ]


def test_an_upper_case_expected_sha256_is_kept_and_a_bad_one_named_hexadecimal(
    svc, cli_on
):
    """#77: a bad -e was refused as 'must be 64 lowercase hex characters',
    though upper case is accepted and the help says hexadecimal."""
    payload = b"u" * 100
    _make_download(svc, "upper.bin", payload, status=DownloadStatus.COMPLETED)

    code, refused = cli_on("verify", "1", "-e", "xyz")
    assert code == 1, refused
    assert refused == [
        "Verification Error: Invalid expected SHA-256: must be 64 hexadecimal "
        "characters"
    ]

    code, verified = cli_on("verify", "1", "-e", _sha(payload).upper())
    assert code == 0, verified
    assert svc.database.get_download(1).expected_sha256 == _sha(payload)


async def test_the_app_s_info_shows_the_expected_sha256_a_failed_verify_kept(svc):
    """#77: the app's info shows the kept expected SHA-256 as the CLI's does."""
    _make_download(svc, "kept.bin", b"k" * 100, status=DownloadStatus.COMPLETED)
    mistyped = "0" * 64
    assert svc.verify_download({"download_id": 1, "expected_sha256": mistyped})[
        "verified"
    ] is False

    assert (await _app_shows(svc, "info 1"))[-4:] == [
        "  Verification:",
        "    Status: FAILED",
        "    Verification error: SHA-256 checksum mismatch",
        f"    Expected SHA-256: {mistyped}",
    ]


# ---------------------------------------------------------------------------
# 19. The issue's steps against the service's own downloads (#77).
# ---------------------------------------------------------------------------
@pytest.fixture
async def downloading(svc, monkeypatch):
    """``svc`` made and configured as the service's start makes it, so the
    CLI's downloads run in it; waits for them when the test ends."""
    from forgedl import api

    svc.config = DownloadConfig(retry_attempts=0)
    svc.download_manager = DownloadManager(
        progress_callback=svc._create_progress_callbacks(), database=svc.database
    )
    svc._configure_download_manager()
    monkeypatch.setattr(api, "get_lifecycle", lambda: None)
    monkeypatch.setattr(api, "ensure_service", lambda *args, **kwargs: True)
    yield svc
    await asyncio.gather(*svc.download_tasks.values(), return_exceptions=True)


async def _finished(service: DownloadService, download_id: int) -> Download:
    task = service.download_tasks.get(download_id)
    if task is not None:
        await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), 10)
    return service.database.get_download(download_id)


async def test_cli_verify_of_a_download_of_an_empty_file(
    downloading, cli_on, tmp_path
):
    """#77: download a 0-byte URL; forgedl verify 1. A 200 with Content-Length
    0 completes with a 0-byte file, but verify --all listed it as 'Error —
    Destination file is empty' and exited 1, verify 1 said the same, exited 1
    and marked it failed, and verify --all then skipped it. It passes both."""
    from .browser_server import FileServer

    server = FileServer({"/empty.bin": b""}).start()
    target = tmp_path / "empty.bin"
    try:
        code, added = cli_on("download", server.url("/empty.bin"), "-o", str(target))
        record = await _finished(downloading, 1)
    finally:
        server.stop()
    assert code == 0, added
    assert record.status == DownloadStatus.COMPLETED, record.error
    assert record.total_bytes == 0
    assert target.read_bytes() == b""

    verified_line = f"ID 1: Verified (SHA-256: {EMPTY_SHA}, Size: 0 bytes)"
    code, every = cli_on("verify", "--all", "--yes")
    assert code == 0, every
    assert verified_line in every
    assert "  Errors: 0" in every

    code, one = cli_on("verify", "1")
    assert code == 0, one
    assert one[:3] == [
        "✓ Download 1 verified successfully.",
        f"  SHA-256: {EMPTY_SHA}",
        "  Size: 0 bytes",
    ]
    assert downloading.database.get_download(1).status == DownloadStatus.VERIFIED

    code, again = cli_on("verify", "--all", "--yes")
    assert code == 0, again
    assert verified_line in again
    assert "  Skipped (no file): 0" in again


async def test_cli_download_of_an_empty_file_whose_server_answers_its_range_416(
    downloading, cli_on, tmp_path
):
    """#89: serve a 0-byte file whose Range answer is 416 (``bytes */0``);
    forgedl download URL; forgedl info 1. The range probe's 416 failed the
    download, 'Unexpected HTTP response: 416', Total Unknown. It completes,
    with a total of 0, and verifies."""
    from .browser_server import FileServer

    server = FileServer({"/empty.bin": b""}, refuse_empty_range=True).start()
    target = tmp_path / "empty.bin"
    try:
        code, added = cli_on("download", server.url("/empty.bin"), "-o", str(target))
        record = await _finished(downloading, 1)
        ranges = [
            seen.headers.get("Range")
            for seen in server.requests_for("/empty.bin")
            if seen.method == "GET"
        ]
    finally:
        server.stop()
    assert code == 0, added
    assert ranges == ["bytes=0-0", None]  # the probe's 416, then one stream
    assert record.status == DownloadStatus.COMPLETED, record.error
    assert target.read_bytes() == b""

    code, info = cli_on("info", "1")
    assert code == 0, info
    assert "Status: completed" in info
    assert "Total: 0 bytes" in info
    assert "Error: None" in info

    code, one = cli_on("verify", "1")
    assert code == 0, one
    assert one[0] == "✓ Download 1 verified successfully."


# ---------------------------------------------------------------------------
# 20. A retry downloads the file again, with no verify's result (#69).
# ---------------------------------------------------------------------------
RETRIED = bytes(i % 251 for i in range(64 * 1024))


def _row(lines: list[str], name: str) -> list[str]:
    """The cells of ``list``'s row for the file ``name``."""
    row = next(line for line in lines if name in line)
    return [cell.strip() for cell in row.split("│") if cell.strip()]


async def test_a_retry_drops_a_failed_verify_s_result(downloading, cli_on, tmp_path):
    """#69: verify a download (passes), delete its file, verify (fails:
    Destination file does not exist), retry (downloads it again, completed):
    list showed 'completed ✗' and info 'Verification: FAILED, Destination
    file does not exist' for a file that is there. The retried download is
    completed and not verified until a verify of its new file, which passes."""
    from .browser_server import FileServer

    server = FileServer({"/r.bin": RETRIED}).start()
    target = tmp_path / "r.bin"
    try:
        code, added = cli_on("download", server.url("/r.bin"), "-o", str(target))
        assert code == 0, added
        assert (await _finished(downloading, 1)).status == DownloadStatus.COMPLETED
        code, passed = cli_on("verify", "1")
        assert code == 0, passed
        target.unlink()
        code, failed = cli_on("verify", "1")
        assert code == 1, failed
        assert "Destination file does not exist" in failed[0]

        code, retried = cli_on("retry", "1")
        assert code == 0, retried
        record = await _finished(downloading, 1)
    finally:
        server.stop()

    assert record.status == DownloadStatus.COMPLETED, record.error
    assert target.read_bytes() == RETRIED
    assert record.verification_error is None
    assert record.verified_at is None
    assert record.sha256 is None

    code, listed = cli_on("list")
    assert code == 0, listed
    assert _row(listed, "r.bin")[1:3] == ["completed", "?"]
    code, info = cli_on("info", "1")
    assert code == 0, info
    assert info[-1] == "Verification: Not performed"
    assert not [line for line in info if "FAILED" in line or "VERIFIED" in line]

    code, again = cli_on("verify", "1")
    assert code == 0, again
    assert again[1] == f"  SHA-256: {_sha(RETRIED)}"


class _Idle:
    """Stands in for the downloader: a download runs until it is cancelled."""

    async def download(
        self, download, config, site=None, owns_partial_file=False
    ) -> None:
        await asyncio.Event().wait()


@pytest.mark.parametrize(
    ("method", "params"),
    [("retry_download", {"download_id": 1}), ("bulk_retry_downloads", {})],
    ids=["retry", "retry-all"],
)
async def test_retry_and_retry_all_drop_the_verify_s_result(svc, method, params):
    """#69: retry and retry --all clear a failed verify's error and the
    time and SHA-256 a passing verify recorded; the expected SHA-256 given to
    verify stays."""
    payload = b"v" * 100
    _make_download(svc, "v.bin", payload, status=DownloadStatus.COMPLETED)
    assert svc.verify_download({"download_id": 1})["verified"] is True
    wanted = _sha(b"x" * 100)
    failed = svc.verify_download({"download_id": 1, "expected_sha256": wanted})
    assert failed["verified"] is False
    (svc.database.db_path.parent / "v.bin").unlink()
    svc.download_manager = _Idle()

    getattr(svc, method)(params)
    task = svc.download_tasks[1]
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    record = svc.database.get_download(1)
    assert record.verification_error is None
    assert record.verified_at is None
    assert record.sha256 is None
    assert record.actual_size is None
    assert record.expected_sha256 == wanted


async def test_verify_after_a_retry_of_a_changed_file_checks_the_new_file(
    downloading, cli_on, tmp_path
):
    """#69: verify, damage, verify, change the served file, retry, verify. The
    retry downloaded the new file, but verify compared it with the old pass's
    SHA-256 and failed it ('SHA-256 changed since the last verify'). It now
    passes, and records the new file's SHA-256."""
    from .browser_server import FileServer

    changed = bytes(i % 241 for i in range(80 * 1024))
    server = FileServer({"/c.bin": RETRIED}).start()
    target = tmp_path / "c.bin"
    try:
        code, added = cli_on("download", server.url("/c.bin"), "-o", str(target))
        assert code == 0, added
        assert (await _finished(downloading, 1)).status == DownloadStatus.COMPLETED
        code, passed = cli_on("verify", "1")
        assert code == 0, passed
        target.write_bytes(b"d" * len(RETRIED))
        code, failed = cli_on("verify", "1")
        assert code == 1, failed
        assert failed[0].endswith("SHA-256 changed since the last verify")

        server.files["/c.bin"] = changed
        code, retried = cli_on("retry", "1")
        assert code == 0, retried
        record = await _finished(downloading, 1)
    finally:
        server.stop()
    assert record.status == DownloadStatus.COMPLETED, record.error
    assert target.read_bytes() == changed

    code, again = cli_on("verify", "1")
    assert code == 0, again
    assert again[1:3] == [f"  SHA-256: {_sha(changed)}", f"  Size: {len(changed):,} bytes"]
    assert downloading.database.get_download(1).sha256 == _sha(changed)


class _Writes:
    """Stands in for the downloader: writes ``payload`` as the download's file
    and records it completed, its size not known, as a download recorded
    before #40 kept it."""

    def __init__(self, database: DownloadDatabase, payload: bytes) -> None:
        self.database = database
        self.payload = payload

    async def download(
        self, download, config, site=None, owns_partial_file=False
    ) -> None:
        download.output_path.write_bytes(self.payload)
        download.downloaded_bytes = len(self.payload)
        download.status = DownloadStatus.COMPLETED
        self.database.update_download(download)


async def test_with_no_known_total_a_retry_drops_the_verified_size(svc):
    """#69: with no known total, verify compares the file's size with the one
    its last passing verify recorded. After a retry downloaded a file the
    server changed, verify failed it ('Size mismatch: expected 10240 bytes,
    the file has 20000') even with the new file's -e, so only flush and a new
    download cleared it. It now passes, with -e and without."""
    _make_download(
        svc, "n.bin", b"o" * 10240, status=DownloadStatus.COMPLETED, total_bytes=None
    )
    assert svc.verify_download({"download_id": 1})["actual_size"] == 10240
    (svc.database.db_path.parent / "n.bin").write_bytes(b"d" * 10240)
    assert svc.verify_download({"download_id": 1})["verified"] is False
    # The server's validator, which lets the retry go on from the file there.
    record = svc.database.get_download(1)
    record.etag = '"v1"'
    svc.database.update_download(record)

    changed = b"n" * 20000
    svc.download_manager = _Writes(svc.database, changed)
    assert svc.retry_download({"download_id": 1}) == {"status": "scheduled"}
    record = await _finished(svc, 1)
    assert (record.status, record.total_bytes) == (DownloadStatus.COMPLETED, None)

    with_e = svc.verify_download({"download_id": 1, "expected_sha256": _sha(changed)})
    assert with_e["verified"] is True, with_e
    assert with_e["actual_size"] == 20000
    assert svc.verify_download({"download_id": 1})["verified"] is True


# ---------------------------------------------------------------------------
# 21. A paused download is not verified (#69).
# ---------------------------------------------------------------------------
PAUSED_REFUSAL = (
    "Cannot verify download in paused state; verify the on-disk file once the "
    "download is finished or failed"
)


def test_verify_refuses_a_paused_download(svc):
    """#69: verify of a paused download failed it ('Destination file does not
    exist': its bytes are in its chunk files), and resume then refused it. It
    is refused, as a pending or downloading one, and left as it was."""
    _make_download(svc, "p.bin", b"", status=DownloadStatus.PAUSED, create_file=False)
    before = svc.database.get_download(1)

    result = svc.verify_download({"download_id": 1})

    assert result == {"error": {"code": 400, "message": PAUSED_REFUSAL}}
    assert svc.database.get_download(1) == before
    assert before.refusal("resume") is None


async def test_cli_verify_of_a_paused_download_then_resume(
    downloading, cli_on, tmp_path
):
    """#69, the line's steps: download a slow file, pause it, verify it,
    resume it. verify exits 1 and changes nothing; resume goes on from the
    kept bytes and completes the file."""
    from .browser_server import FileServer

    payload = bytes(i % 239 for i in range(256 * 1024))
    server = FileServer({"/slow.bin": payload}, rate=64 * 1024).start()
    target = tmp_path / "slow.bin"
    try:
        code, added = cli_on("download", server.url("/slow.bin"), "-o", str(target))
        assert code == 0, added
        for _ in range(500):
            if any(
                r.method == "GET" and r.headers.get("Range") != "bytes=0-0"
                for r in server.requests_for("/slow.bin")
            ):
                break
            await asyncio.sleep(0.02)
        task = downloading.download_tasks[1]
        code, paused = cli_on("pause", "1")
        assert code == 0, paused
        await asyncio.gather(task, return_exceptions=True)

        code, verified = cli_on("verify", "1")
        assert code == 1, verified
        assert verified == [f"Verification Error: {PAUSED_REFUSAL}"]
        record = downloading.database.get_download(1)
        assert record.status == DownloadStatus.PAUSED
        assert record.verification_error is None

        code, resumed = cli_on("resume", "1")
        assert code == 0, resumed
        record = await _finished(downloading, 1)
    finally:
        server.stop()
    assert record.status == DownloadStatus.COMPLETED, record.error
    assert target.read_bytes() == payload


# ---------------------------------------------------------------------------
# 22. A failed verify replaces an earlier pass in list and info (#65).
# ---------------------------------------------------------------------------
PASSED = b"p" * 100
WRONG_SHA = "0" * 64


def _listed(cli_on) -> list[str]:
    """The status and integrity ``list`` shows for the download of ``f.bin``."""
    code, lines = cli_on("list")
    assert code == 0, lines
    return _row(lines, "f.bin")[1:3]


def _info(cli_on) -> tuple[list[str], list[str]]:
    """``info 1``'s lines: those above its verification, and its verification."""
    code, lines = cli_on("info", "1")
    assert code == 0, lines
    start = next(i for i, line in enumerate(lines) if line.startswith("Verification"))
    return lines[:start], lines[start:]


def _passed(svc, cli_on) -> tuple[Download, str]:
    """A completed download of ``PASSED`` that ``verify`` passed, shown ``✓`` in
    ``list``, and the time of that pass as ``info`` shows it."""
    download = _make_download(svc, "f.bin", PASSED, status=DownloadStatus.COMPLETED)
    code, lines = cli_on("verify", "1")
    assert code == 0, lines
    assert _listed(cli_on) == ["verified", "✓"]
    return download, format_time(svc.database.get_download(1).verified_at)


def _shows_failed(
    cli_on, reason: str, last_passed: str | None, expected: str | None = None
) -> None:
    """``list`` shows the download ``failed`` and ``✗``, never ``✓``; ``info``
    that its verification failed and why, never ``VERIFIED``, ``Not
    performed`` or an earlier pass's SHA-256 and size."""
    assert _listed(cli_on) == ["failed", "✗"]
    head, verification = _info(cli_on)
    assert "Status: failed" in head
    assert verification == [
        "Verification:",
        "  Status: FAILED",
        f"  Verification error: {reason}",
        *([f"  Expected SHA-256: {expected}"] if expected else []),
        *([f"  Last passed: {last_passed}"] if last_passed else []),
    ]
    shown = "\n".join(head + verification)
    assert "VERIFIED" not in shown
    assert _sha(PASSED) not in shown


@pytest.mark.parametrize(
    ("change", "args", "reason", "expected"),
    [
        (None, ("-e", WRONG_SHA), "SHA-256 checksum mismatch", WRONG_SHA),
        (
            PASSED + b"more",
            (),
            "Size mismatch: expected 100 bytes, the file has 104",
            None,
        ),
        (PASSED[:60], (), "Size mismatch: expected 100 bytes, the file has 60", None),
        (b"q" + PASSED[1:], (), "SHA-256 changed since the last verify", None),
    ],
    ids=["checksum", "size-larger", "size-smaller", "changed"],
)
def test_a_failed_verify_after_a_pass_shows_no_pass(
    svc, cli_on, change, args, reason, expected
):
    """#65: after a verify passed, one that failed (a wrong --expected-sha256,
    a grown or cut file, a changed one) left the download ``failed ✓`` in
    list, and info showed ``Status: VERIFIED`` with that pass's time, SHA-256
    and size above the error. list shows ✗, and info the failure, its reason
    and when a verify last passed, never that pass as the file's."""
    download, last_passed = _passed(svc, cli_on)
    if change is not None:
        download.output_path.write_bytes(change)

    code, lines = cli_on("verify", "1", *args)

    assert code == 1, lines
    assert lines[0] == f"✗ Download 1 verification failed: {reason}"
    _shows_failed(cli_on, reason, last_passed, expected)


@pytest.mark.parametrize(
    ("change", "command", "reason", "expected"),
    [
        (
            lambda path: None,
            ("verify", "1", "-e", WRONG_SHA),
            "SHA-256 checksum mismatch",
            WRONG_SHA,
        ),
        (
            lambda path: path.write_bytes(PASSED[:60]),
            ("verify", "1"),
            "Size mismatch: expected 100 bytes, the file has 60",
            None,
        ),
        (
            lambda path: path.unlink(),
            ("verify", "1"),
            "Destination file does not exist: {path}",
            None,
        ),
        (
            lambda path: path.unlink(),
            ("verify", "--all", "--yes"),
            "Destination file does not exist: {path}",
            None,
        ),
    ],
    ids=["checksum", "size", "missing", "verify-all-missing"],
)
def test_a_failed_verify_with_no_pass_before_says_why(
    svc, cli_on, change, command, reason, expected
):
    """#65: info of a download whose first verify failed showed
    ``Verification: Not performed``, the reason stored but shown nowhere, and
    list ``-``; verify --all of a completed download whose file is gone stored
    nothing at all. info shows the failure and its reason, and list ✗."""
    download = _make_download(svc, "f.bin", PASSED, status=DownloadStatus.COMPLETED)
    change(download.output_path)

    code, lines = cli_on(*command)

    assert code == 1, lines
    _shows_failed(cli_on, reason.format(path=download.output_path), None, expected)


def _deleted(path: Path, svc, monkeypatch) -> str:
    path.unlink()
    return f"Destination file does not exist: {path}"


def _emptied(path: Path, svc, monkeypatch) -> str:
    path.write_bytes(b"")
    return "Destination file is empty"


def _made_a_folder(path: Path, svc, monkeypatch) -> str:
    path.unlink()
    path.mkdir()
    return f"Destination is not a file: {path}"


def _made_unreadable(path: Path, svc, monkeypatch) -> str:
    error = OSError(errno.EIO, "Input/output error")

    def read(destination: Path, size: int) -> str:
        raise error

    monkeypatch.setattr(svc, "_sha256_stream", read)
    return f"Cannot read destination file for verification: {error}"


def _made_inaccessible(path: Path, svc, monkeypatch) -> str:
    error = PermissionError(errno.EACCES, "Permission denied", str(path))
    exists = Path.exists

    def guarded(self: Path, *args, **kwargs) -> bool:
        if self == path:
            raise error
        return exists(self, *args, **kwargs)

    monkeypatch.setattr(Path, "exists", guarded)
    return f"Cannot access destination file: {error}"


def _cut(path: Path, svc, monkeypatch) -> str:
    path.write_bytes(PASSED[:60])
    return "Size mismatch: expected 100 bytes, the file has 60"


def _changed(path: Path, svc, monkeypatch) -> str:
    path.write_bytes(b"q" + PASSED[1:])
    return "SHA-256 changed since the last verify"


@pytest.mark.parametrize(
    "break_file",
    [
        _deleted,
        _emptied,
        _made_a_folder,
        _made_unreadable,
        _made_inaccessible,
        _cut,
        _changed,
    ],
    ids=["missing", "empty", "folder", "unreadable", "inaccessible", "cut", "changed"],
)
def test_verify_all_records_a_failure_after_a_pass(svc, cli_on, monkeypatch, break_file):
    """#65: verify --all named a verified download whose file was then
    deleted, emptied, made a folder, unreadable or inaccessible as failed, but
    wrote nothing, so list kept ``verified ✓`` and info ``Status: VERIFIED``
    with the pass's SHA-256 and size. It records each failure as verify does,
    with verify's reason: list shows ✗ and info the failure. A later
    verify --all checks it again, and never skips it as a failed download."""
    download, last_passed = _passed(svc, cli_on)
    reason = break_file(download.output_path, svc, monkeypatch)

    code, lines = cli_on("verify", "--all", "--yes")

    assert code == 1, lines
    assert not any(line.startswith("ID 1: Verified") for line in lines), lines
    record = svc.database.get_download(1)
    assert (record.status, record.verification_error) == (DownloadStatus.FAILED, reason)
    assert _stored(svc) == (100, 100, _sha(PASSED))
    _shows_failed(cli_on, reason, last_passed)

    # verify records the very same failure.
    def recorded() -> tuple:
        r = svc.database.get_download(1)
        return (r.status, r.verification_error, r.verified_at, r.sha256, r.actual_size)

    before = recorded()
    assert svc.verify_download({"download_id": 1})["verification_error"] == reason
    assert recorded() == before

    code, again = cli_on("verify", "--all", "--yes")
    assert code == 1, again
    assert not any("ID 1: Skipped" in line for line in again), again
    assert recorded() == before


@pytest.mark.parametrize(
    "command",
    [("verify", "1"), ("verify", "--all", "--yes")],
    ids=["after-verify", "after-verify-all"],
)
def test_verify_all_that_passes_clears_an_earlier_failure(svc, cli_on, command):
    """#65: verify --all that passed made the download verified but kept an
    earlier verification error, so info showed ``Status: VERIFIED`` above
    ``Verification error: ...``. After verify or verify --all failed a deleted
    file, verify --all of the file put back clears it: list shows ✓ and info
    VERIFIED, with the file's SHA-256 and size and no error."""
    download, _ = _passed(svc, cli_on)
    download.output_path.unlink()
    code, lines = cli_on(*command)
    assert code == 1, lines
    assert svc.database.get_download(1).verification_error is not None
    download.output_path.write_bytes(PASSED)

    code, lines = cli_on("verify", "--all", "--yes")

    assert code == 0, lines
    record = svc.database.get_download(1)
    assert (record.status, record.verification_error) == (DownloadStatus.VERIFIED, None)
    assert _listed(cli_on) == ["verified", "✓"]
    _, verification = _info(cli_on)
    assert verification == [
        "Verification:",
        "  Status: VERIFIED",
        f"  Verified at: {format_time(record.verified_at)}",
        f"  SHA-256: {_sha(PASSED)}",
        f"  Actual size: {len(PASSED)} bytes",
    ]


def test_verify_all_checks_again_a_failed_transfer_whose_file_passed(svc, cli_on):
    """#65: a download whose transfer failed but whose file a verify passed had
    a file of its own: once verify --all fails it as a missing file, the next
    verify --all checks it again, and does not skip it as failed with no file."""
    download = _make_download(svc, "f.bin", PASSED, error="collision on part04")
    code, lines = cli_on("verify", "1")
    assert code == 0, lines
    download.output_path.unlink()

    for _ in range(2):
        code, lines = cli_on("verify", "--all", "--yes")
        assert code == 1, lines
        assert "ID 1: Missing file — destination does not exist" in lines


def test_verify_all_still_skips_a_404_a_verify_failed(svc, cli_on):
    """#65 keeps #59: a download that got a 404 has no file of its own, and
    verify --all skips it, also after a verify of it failed as 'Destination
    file does not exist'."""
    _make_download(svc, "f.bin", b"", error="HTTP 404", create_file=False)
    code, lines = cli_on("verify", "1")
    assert code == 1, lines

    code, lines = cli_on("verify", "--all", "--yes")

    assert code == 0, lines
    assert "ID 1: Skipped — the download failed and has no file" in lines


# ---------------------------------------------------------------------------
# 23. The steps of #70: verify --all after verify passed two downloads' files.
# ---------------------------------------------------------------------------
SERVED = bytes(i % 239 for i in range(10_240))


def _row_of(lines: list[str], download_id: int) -> list[str]:
    """The cells of ``list``'s row for download ``download_id``."""
    rows = ([cell.strip() for cell in line.split("│") if cell.strip()] for line in lines)
    return next(cells for cells in rows if cells and cells[0] == str(download_id))


def _emptied_file(path: Path) -> tuple[str, str]:
    path.write_bytes(b"")
    reason = "Destination file is empty"
    return reason, f"ID 2: Error — {reason}"


def _unreadable_file(path: Path) -> tuple[str, str]:
    path.chmod(0)
    reason = (
        "Cannot read destination file for verification: "
        f"[Errno 13] Permission denied: '{path}'"
    )
    return reason, f"ID 2: Error — {reason}"


@pytest.mark.parametrize(
    "break_second",
    [
        pytest.param(_emptied_file, id="empty"),
        pytest.param(
            _unreadable_file,
            id="unreadable",
            marks=pytest.mark.skipif(os.geteuid() == 0, reason="root reads any file"),
        ),
    ],
)
async def test_the_steps_of_70_verify_all_fails_what_verify_passed(
    downloading, cli_on, tmp_path, break_second
):
    """#70: download file.bin and other.bin, verify 1 and verify 2 (both pass,
    list shows both ✓), delete file.bin, empty other.bin or take its read
    permission away, verify --all. It named both as failing and exited 1, but
    list kept both ``verified ✓`` and info 1 ``Status: VERIFIED``. Each is
    failed with verify's reason: list shows ✗, info FAILED and the reason."""
    from .browser_server import FileServer

    paths = [tmp_path / "file.bin", tmp_path / "other.bin"]
    server = FileServer({"/file.bin": SERVED, "/other.bin": SERVED[::-1]}).start()
    try:
        for download_id, path in enumerate(paths, 1):
            code, added = cli_on("download", server.url(f"/{path.name}"), "-o", str(path))
            assert code == 0, added
            record = await _finished(downloading, download_id)
            assert record.status == DownloadStatus.COMPLETED, record.error
    finally:
        server.stop()
    for download_id in (1, 2):
        code, lines = cli_on("verify", str(download_id))
        assert code == 0, lines
    code, listed = cli_on("list")
    assert [_row_of(listed, download_id)[1:3] for download_id in (1, 2)] == [
        ["verified", "✓"],
        ["verified", "✓"],
    ]
    passes = [downloading.database.get_download(i).verified_at for i in (1, 2)]

    paths[0].unlink()
    second, second_line = break_second(paths[1])
    reasons = [f"Destination file does not exist: {paths[0]}", second]
    try:
        code, lines = cli_on("verify", "--all", "--yes")
        assert code == 1, lines
        assert "ID 1: Missing file — destination does not exist" in lines
        assert second_line in lines

        code, listed = cli_on("list")
        assert code == 0, listed
        for download_id, reason, last_passed in zip(
            (1, 2), reasons, passes, strict=True
        ):
            record = downloading.database.get_download(download_id)
            assert (record.status, record.verification_error) == (
                DownloadStatus.FAILED,
                reason,
            )
            assert _row_of(listed, download_id)[1:3] == ["failed", "✗"]
            code, info = cli_on("info", str(download_id))
            assert code == 0, info
            assert "Status: failed" in info
            assert info[info.index("Verification:") :] == [
                "Verification:",
                "  Status: FAILED",
                f"  Verification error: {reason}",
                f"  Last passed: {format_time(last_passed)}",
            ]
            assert "VERIFIED" not in "\n".join(info)
    finally:
        paths[1].chmod(0o644)


# ---------------------------------------------------------------------------
# 24. A download that failed as another file was at its destination has no
#     file of its own (#76).
# ---------------------------------------------------------------------------
SMALL = b"s" * 10_240
MID = bytes(i % 233 for i in range(300_000))
SERVED_76 = {"/small.bin": SMALL, "/mid.bin": MID, "/a/same.bin": SMALL, "/b/same.bin": MID}


async def _same_url_twice(server, cli_on, service, folder: Path) -> tuple[int, bytes]:
    """small.bin downloaded to same.bin, then the same URL to it again."""
    for download_id in (1, 2):
        code, added = cli_on(
            "download", server.url("/small.bin"), "-o", str(folder / "same.bin")
        )
        assert code == 0, added
        await _finished(service, download_id)
    return 2, SMALL


async def _same_file_name(server, cli_on, service, folder: Path) -> tuple[int, bytes]:
    """/a/same.bin, then /b/same.bin, another file, both to the folder."""
    for download_id, path in ((1, "/a/same.bin"), (2, "/b/same.bin")):
        code, added = cli_on("download", server.url(path), "-o", str(folder))
        assert code == 0, added
        await _finished(service, download_id)
    return 2, MID


async def _put_by_hand(server, cli_on, service, folder: Path) -> tuple[int, bytes]:
    """mid.bin downloaded to same.bin, where a file was put by hand."""
    (folder / "same.bin").write_bytes(SMALL)
    code, added = cli_on("download", server.url("/mid.bin"), "-o", str(folder / "same.bin"))
    assert code == 0, added
    await _finished(service, 1)
    return 1, MID


def _record_76(service: DownloadService, download_id: int) -> tuple:
    """Every value of the record a verify or a refused retry could change."""
    r = service.database.get_download(download_id)
    return (
        r.status,
        r.error,
        r.verification_error,
        r.verified_at,
        r.sha256,
        r.expected_sha256,
        r.actual_size,
        r.downloaded_bytes,
        r.total_bytes,
        r.updated_at,
    )


@pytest.mark.parametrize(
    "retry", [("retry", "{id}"), ("retry", "--all", "--yes")], ids=["retry", "retry-all"]
)
@pytest.mark.parametrize(
    "found_another",
    [_same_url_twice, _same_file_name, _put_by_hand],
    ids=["same-url", "same-file-name", "by-hand"],
)
async def test_a_download_that_found_another_file_is_never_verified_with_it(
    downloading, cli_on, tmp_path, found_another, retry
):
    """#76: a download failed as ``File already exists`` when a file it did
    not write was at its destination (the same URL twice, two URLs with one
    file name, a file put there by hand). verify N and verify --all took that
    file as its own: the download was ``verified ✓`` with that file's size and
    SHA-256, and retry refused it as verified. verify N refuses it naming why,
    verify --all skips it, neither records anything, and it stays failed:
    retry gets the guard's refusal while the file is there, and downloads its
    own file once it is moved."""
    from .browser_server import FileServer

    target = tmp_path / "same.bin"
    server = FileServer(SERVED_76).start()
    try:
        download_id, own = await found_another(server, cli_on, downloading, tmp_path)
        failed = downloading.database.get_download(download_id)
        assert failed.status == DownloadStatus.FAILED
        assert failed.error == (
            f"File already exists and cannot be safely resumed: {target}"
        )
        assert target.read_bytes() == SMALL
        before = _record_76(downloading, download_id)

        def shows_it_failed_and_not_verified() -> None:
            assert _record_76(downloading, download_id) == before
            code, listed = cli_on("list")
            assert code == 0, listed
            assert _row_of(listed, download_id)[1:3] == ["failed", "-"]
            code, info = cli_on("info", str(download_id))
            assert code == 0, info
            assert "Status: failed" in info
            assert info[-1] == "Verification: Not performed"
            shown = "\n".join(info)
            assert "VERIFIED" not in shown
            assert "FAILED" not in shown
            assert _sha(SMALL) not in shown
            assert f"{len(SMALL):,}" not in shown

        for given in ((), ("-e", _sha(SMALL))):
            code, refused = cli_on("verify", str(download_id), *given)
            assert code == 1, refused
            assert refused == [
                f"Verification Error: Cannot verify download {download_id}: it "
                f"failed before writing a file of its own ({failed.error})",
                "Retry the download once the file at its destination is moved or "
                "deleted.",
            ]
            shows_it_failed_and_not_verified()

        code, every = cli_on("verify", "--all", "--yes")
        assert code == 0, every
        assert (
            f"ID {download_id}: Skipped — the download failed before writing a file "
            "of its own"
        ) in every
        assert "  Skipped (no file): 1" in every
        for counted in ("Missing files", "Inaccessible", "Errors", "Size mismatch"):
            assert f"  {counted}: 0" in every
        shows_it_failed_and_not_verified()

        code, refused = cli_on("retry", str(download_id))
        assert code == 1, refused
        assert refused[0] == (
            "Error: Cannot retry: destination file 'same.bin' exists and cannot be "
            "safely resumed. Delete or rename the file to retry."
        )
        assert "verified state" not in "\n".join(refused)
        code, skipped = cli_on("retry", "--all", "--yes")
        assert code == 0, skipped
        assert (
            f"ID {download_id}: Skipped — destination file exists and cannot be "
            "safely resumed"
        ) in skipped
        shows_it_failed_and_not_verified()

        target.rename(tmp_path / "moved.bin")
        code, retried = cli_on(*(arg.format(id=download_id) for arg in retry))
        assert code == 0, retried
        record = await _finished(downloading, download_id)
    finally:
        server.stop()

    assert record.status == DownloadStatus.COMPLETED, record.error
    assert target.read_bytes() == own
    code, passed = cli_on("verify", str(download_id))
    assert code == 0, passed
    assert passed[1] == f"  SHA-256: {_sha(own)}"


def test_a_failed_download_s_own_file_is_still_verified(svc, cli_on):
    """#76 keeps verify of a failed download's own file: one whose transfer
    failed after it wrote its file is verified by verify and by verify --all,
    as before. Only a ``File already exists and cannot be safely resumed``
    failure, which wrote no file, is refused."""
    _make_download(svc, "one.bin", PASSED, error="Download failed after 1 attempts")
    _make_download(
        svc,
        "two.bin",
        PASSED[::-1],
        error="Incomplete download: expected 100 bytes, received 100",
        download_id=2,
    )

    code, lines = cli_on("verify", "1")
    assert code == 0, lines
    assert lines[0] == "✓ Download 1 verified successfully."
    code, lines = cli_on("verify", "--all", "--yes")
    assert code == 0, lines
    assert f"ID 2: Verified (SHA-256: {_sha(PASSED[::-1])}, Size: 100 bytes)" in lines
    assert [svc.database.get_download(i).status for i in (1, 2)] == [
        DownloadStatus.VERIFIED,
        DownloadStatus.VERIFIED,
    ]
