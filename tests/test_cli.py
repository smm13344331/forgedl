"""Command-level tests for Forge-DL CLI IPC usage."""

import re
import time
from importlib import metadata
from pathlib import Path

import pytest
from rich.console import Console
from typer.testing import CliRunner

import forgedl.api as api
import forgedl.cli as cli

from .browser_server import FileServer


class TestDownloadIPC:
    """Tests for CLI download command using IPC."""

    @pytest.mark.parametrize(
        ("scenario", "expected_exit_code"),
        [
            ("success", 0),
            ("failed", 1),
        ],
    )
    def test_download_uses_ipc(
        self,
        scenario: str,
        expected_exit_code: int,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Verify download command uses IPC to the service."""

        # Mock send_ipc_request to simulate service response
        def mock_send_ipc_request(method: str, params: dict):
            if method == "ADD_DOWNLOAD":
                if scenario == "failed":
                    return False, None, "Simulated IPC failure"
                return True, {
                    "download_id": 1,
                    "status": "completed"
                }, None
            return False, None, "Unexpected method"

        # Mock the service.lifecycle module's ServiceLifecycle
        class MockLifecycle:
            def is_service_running(self):
                return True

            def start_detached_service(self):
                return True, None

        # Patch the send_ipc_request in the CLI module
        monkeypatch.setattr(api, "send_ipc_request", mock_send_ipc_request)

        # Also need to patch how ServiceLifecycle is called inside functions
        import forgedl.service.lifecycle as lifecycle_module
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(
            cli.app,
            ["download", "https://example.com/file.bin"],
        )

        assert result.exit_code == expected_exit_code, f"Output: {result.output}"

    def test_download_service_unavailable_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify CLI shows error when service is unavailable."""

        import forgedl.service.lifecycle as lifecycle_module

        class MockLifecycle:
            def is_service_running(self):
                return False

            def start_detached_service(self):
                return False, "Could not start service"

        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(
            cli.app,
            ["download", "https://example.com/file.bin"],
        )

        # Should fail because service is not available
        assert result.exit_code == 1, f"Output: {result.output}"

    def test_cli_does_not_instantiate_download_manager(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify CLI download does not use DownloadManager directly."""

        # Track if DownloadManager was instantiated
        download_manager_called = []

        original_init = cli.DownloadManager.__init__

        def track_init(self, *args, **kwargs):
            download_manager_called.append(True)
            return original_init(self, *args, **kwargs)

        monkeypatch.setattr(cli.DownloadManager, "__init__", track_init)

        # Mock everything
        import forgedl.service.lifecycle as lifecycle_module

        class MockLifecycle:
            def is_service_running(self):
                return True

        def mock_send_ipc(*args, **kwargs):
            return True, {"download_id": 1, "status": "completed"}, None

        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())
        monkeypatch.setattr(api, "send_ipc_request", mock_send_ipc)

        runner = CliRunner()
        result = runner.invoke(
            cli.app,
            ["download", "https://example.com/file.bin"],
        )

        # DownloadManager should NOT have been instantiated
        assert not download_manager_called, f"CLI should not instantiate DownloadManager directly. Output: {result.output}"


class TestListIPC:
    """Tests for CLI list command using IPC."""

    def test_list_uses_ipc(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify list command uses IPC."""

        def mock_send_ipc_request(method: str, params: dict):
            if method == "LIST_DOWNLOADS":
                return True, {"downloads": []}, None
            return False, None, "Unexpected method"

        import forgedl.service.lifecycle as lifecycle_module

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(api, "send_ipc_request", mock_send_ipc_request)
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["list"])

        assert result.exit_code == 0, f"Output: {result.output}"
        assert "No downloads found" in result.output

    def test_list_at_80_columns_keeps_each_file_name_whole(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """#90: two downloads without -o, then ``COLUMNS=80 forgedl list``.
        Every destination is an absolute path (#37), and the column cut each
        at its end, as ``/home/me/Downloads/ubun…``, so the file names were
        hidden. A destination too long for the column wraps after a ``/``:
        its file name is whole on its own line, and its lines give the whole
        path. A part longer than the column wraps too, and is cut nowhere."""
        import forgedl.service.lifecycle as lifecycle_module

        paths = [
            "/home/me/Downloads/ubuntu-24.04.iso",
            "/home/me/Downloads/archlinux-2026.12.01-x86_64.iso",
            "/home/me/a-folder-name-longer-than-the-column-is-wide/x.bin",
        ]
        records = [
            {"id": n, "url": f"https://example.com/{n}", "output_path": path,
             "status": "completed", "downloaded_bytes": 1_048_576,
             "total_bytes": 1_048_576}
            for n, path in enumerate(paths, start=1)
        ]

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(
            api, "send_ipc_request", lambda method, params: (True, {"downloads": records}, None)
        )
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())
        monkeypatch.setattr(cli, "console", Console(width=80, color_system=None))

        result = CliRunner().invoke(cli.app, ["list"])

        assert result.exit_code == 0, result.output
        assert "…" not in result.output
        rows: list[list[str]] = []  # each row's destination, line by line
        for line in result.output.splitlines():
            cells = line.split("│")
            if len(cells) != 8:
                continue
            if cells[1].strip():
                rows.append([])
            rows[-1].append(cells[6].strip())
        assert ["".join(lines) for lines in rows] == paths
        assert max(len(line) for line in result.output.splitlines()) <= 80
        for lines in rows:
            assert len(lines) > 1  # too long for the column
            assert all(line.endswith("/") for line in lines[:-1] if "/" in line)
        assert rows[0][-1] == "ubuntu-24.04.iso"
        assert rows[2][-1] == "x.bin"

    def test_list_service_unavailable(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify list shows error when service unavailable."""

        import forgedl.service.lifecycle as lifecycle_module

        class MockLifecycle:
            def is_service_running(self):
                return False

        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["list"])

        assert result.exit_code == 1, f"Output: {result.output}"
        assert "Service is not running" in result.output


class TestInfoIPC:
    """Tests for CLI info command using IPC."""

    def test_info_uses_ipc(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify info command uses IPC."""

        def mock_send_ipc_request(method: str, params: dict):
            if method == "GET_DOWNLOAD":
                return True, {
                    "download": {
                        "id": 1,
                        "url": "https://example.com/file.bin",
                        "output_path": "/path/to/file.bin",
                        "status": "completed",
                        "downloaded_bytes": 1000,
                        "total_bytes": 1000,
                        "error": None,
                        "created_at": 1234567890,
                        "updated_at": 1234567890,
                    }
                }, None
            return False, None, "Unexpected method"

        import forgedl.service.lifecycle as lifecycle_module

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(api, "send_ipc_request", mock_send_ipc_request)
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["info", "1"])

        assert result.exit_code == 0, f"Output: {result.output}"
        assert "Download ID: 1" in result.output

    def test_info_service_unavailable(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify info shows error when service unavailable."""

        import forgedl.service.lifecycle as lifecycle_module

        class MockLifecycle:
            def is_service_running(self):
                return False

        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["info", "1"])

        assert result.exit_code == 1, f"Output: {result.output}"
        assert "Service is not running" in result.output


class TestFlushIPC:
    """Tests for CLI flush command using IPC."""

    def test_flush_uses_ipc(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify flush command uses IPC."""

        def mock_send_ipc_request(method: str, params: dict):
            if method == "GET_HISTORY":
                return True, {"downloads": []}, None
            if method == "DELETE_HISTORY":
                return True, {"deleted": 5}, None
            return False, None, "Unexpected method"

        import forgedl.service.lifecycle as lifecycle_module

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(api, "send_ipc_request", mock_send_ipc_request)
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["flush", "--yes"])

        assert result.exit_code == 0, f"Output: {result.output}"
        assert "No downloads to delete" in result.output

    def test_flush_service_unavailable(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify flush shows error when service unavailable."""

        import forgedl.service.lifecycle as lifecycle_module

        class MockLifecycle:
            def is_service_running(self):
                return False

        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["flush", "--yes"])

        assert result.exit_code == 1, f"Output: {result.output}"
        assert "Service is not running" in result.output


class TestLifecycleCommandsIPC:
    """Tests for pause, resume, cancel, retry commands using IPC."""

    def test_pause_uses_ipc(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify pause command uses IPC."""

        def mock_send_ipc_request(method: str, params: dict):
            if method == "PAUSE_DOWNLOAD":
                return True, {"status": "paused"}, None
            return False, None, "Unexpected method"

        import forgedl.service.lifecycle as lifecycle_module

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(api, "send_ipc_request", mock_send_ipc_request)
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["pause", "1"])

        assert result.exit_code == 0, f"Output: {result.output}"
        assert "Paused download 1" in result.output


class TestFlushAllIPC:
    """Tests for CLI flush --all command."""

    def test_flush_all_sends_list_downloads(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify flush --all sends LIST_DOWNLOADS to get all downloads."""
        import forgedl.service.lifecycle as lifecycle_module

        ipc_calls = []

        def mock_send_ipc_request(method: str, params: dict):
            ipc_calls.append((method, params))
            if method == "LIST_DOWNLOADS":
                return True, {"downloads": [
                    {"id": 1, "status": "pending", "url": "https://example.com/a.bin", "output_path": "/a.bin", "downloaded_bytes": 0, "total_bytes": 100, "error": None, "created_at": 1, "updated_at": 1}
                ]}, None
            if method == "DELETE_HISTORY":
                return True, {"deleted": 1}, None
            return False, None, "Unexpected method"

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(api, "send_ipc_request", mock_send_ipc_request)
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["flush", "--all", "--yes"])

        assert result.exit_code == 0, f"Output: {result.output}"
        assert ("LIST_DOWNLOADS", {}) in ipc_calls, "Should call LIST_DOWNLOADS for --all"
        assert ("DELETE_HISTORY", {"download_ids": [1]}) in ipc_calls, "Should call DELETE_HISTORY with all IDs"

    def test_flush_all_shows_warning(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify flush --all shows warning about active downloads."""
        import forgedl.service.lifecycle as lifecycle_module

        class MockLifecycle:
            def is_service_running(self):
                return True

        def mock_send_ipc_request(method: str, params: dict):
            if method == "LIST_DOWNLOADS":
                return True, {"downloads": []}, None
            if method == "DELETE_HISTORY":
                return True, {"deleted": 0}, None
            return False, None, "Unexpected"

        monkeypatch.setattr(api, "send_ipc_request", mock_send_ipc_request)
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["flush", "--all"])

        assert result.exit_code == 0
        assert "WARNING" in result.output or "delete ALL" in result.output

    def test_flush_all_and_completed_conflict(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify --all and --completed are mutually exclusive."""
        import forgedl.service.lifecycle as lifecycle_module

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["flush", "--all", "--completed"])

        assert result.exit_code == 1
        assert "mutually exclusive" in result.output.lower()


class TestFlushDefaultBehavior:
    """Tests for default flush behavior (without --all)."""

    def test_flush_default_uses_get_history(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify default flush uses GET_HISTORY with status filter."""
        import forgedl.service.lifecycle as lifecycle_module

        ipc_calls = []

        def mock_send_ipc_request(method: str, params: dict):
            ipc_calls.append((method, params))
            if method == "GET_HISTORY":
                return True, {"downloads": []}, None
            if method == "DELETE_HISTORY":
                return True, {"deleted": 0}, None
            return False, None, "Unexpected"

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(api, "send_ipc_request", mock_send_ipc_request)
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["flush", "--yes"])

        assert result.exit_code == 0
        # Default should use GET_HISTORY, not LIST_DOWNLOADS
        method_calls = [call[0] for call in ipc_calls]
        assert "GET_HISTORY" in method_calls
        assert "LIST_DOWNLOADS" not in method_calls or ("GET_HISTORY" in method_calls)


def _running_service(monkeypatch: pytest.MonkeyPatch, send) -> None:
    """Make the CLI see a running service that answers with ``send``."""
    import forgedl.service.lifecycle as lifecycle_module

    class MockLifecycle:
        def is_service_running(self):
            return True

    monkeypatch.setattr(api, "send_ipc_request", send)
    monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())


class TestFlushAFailedRead:
    """#35: flush took a list it could not read for an empty one, printed
    "No downloads to delete." and exited 0."""

    @pytest.mark.parametrize(
        ("args", "message"),
        [
            (["flush", "--yes"], "Failed to retrieve download history"),
            (["flush", "--completed", "--yes"], "Failed to retrieve download history"),
            (["flush", "--all", "--yes"], "Failed to retrieve download list"),
        ],
    )
    def test_a_reply_with_no_list_is_an_error(
        self, monkeypatch: pytest.MonkeyPatch, args: list[str], message: str
    ) -> None:
        sent = []

        def send(method: str, params: dict):
            sent.append(method)
            return True, None, None

        _running_service(monkeypatch, send)
        result = CliRunner().invoke(cli.app, args)

        assert result.exit_code == 1, result.output
        assert f"Error: {message}" in result.output
        assert "No downloads to delete" not in result.output
        assert "DELETE_HISTORY" not in sent

    def test_no_reply_is_an_error(self, monkeypatch: pytest.MonkeyPatch) -> None:
        _running_service(monkeypatch, lambda method, params: (False, None, "it went"))
        result = CliRunner().invoke(cli.app, ["flush", "--yes"])

        assert result.exit_code == 1, result.output
        assert "Error: it went" in result.output
        assert "No downloads to delete" not in result.output


class TestVerifyALargerFile:
    """#35: a file larger than its download fails verify with exit code 1."""

    def test_a_size_mismatch_exits_1(self, monkeypatch: pytest.MonkeyPatch) -> None:
        reply = {
            "verified": False,
            "size_mismatch": True,
            "download_id": 1,
            "actual_size": 10246,
            "sha256": "ab" * 32,
            "expected_sha256": None,
            "verification_error": "Size mismatch: expected 10240 bytes, the file has 10246",
            "existing_download_error": None,
        }
        _running_service(monkeypatch, lambda method, params: (True, reply, None))
        result = CliRunner().invoke(cli.app, ["verify", "1"])

        assert result.exit_code == 1, result.output
        assert "verification failed: Size mismatch: expected 10240 bytes" in result.output
        assert "Actual size: 10,246 bytes" in result.output
        assert f"SHA-256: {'ab' * 32}" in result.output


def _verify_reply(**fields) -> dict:
    """A failed VERIFY_DOWNLOAD answer for download 1, with ``fields``."""
    return {
        "verified": False,
        "download_id": 1,
        "actual_size": 10240,
        "sha256": "ab" * 32,
        "expected_sha256": None,
        "existing_download_error": None,
        **fields,
    }


class TestAFailedVerificationExits1:
    """#36: a failed verification exited 0, unless the file was larger than
    its download; every one exits 1 now, and a passing one 0."""

    @pytest.fixture(autouse=True)
    def wide_console(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            cli, "console", Console(width=200, force_terminal=False, color_system=None)
        )

    def _verify(self, monkeypatch, reply: dict, *args: str):
        _running_service(monkeypatch, lambda method, params: (True, reply, None))
        return CliRunner().invoke(cli.app, ["verify", "1", *args])

    def test_an_expected_sha256_mismatch_exits_1(self, monkeypatch) -> None:
        reply = _verify_reply(
            checksum_mismatch=True,
            expected_sha256="cd" * 32,
            verification_error="SHA-256 checksum mismatch",
        )
        result = self._verify(monkeypatch, reply, "--expected-sha256", "cd" * 32)

        assert result.exit_code == 1, result.output
        assert "Download 1 verification failed: SHA-256 checksum mismatch" in result.output
        assert f"Calculated SHA-256: {'ab' * 32}" in result.output
        assert f"Expected SHA-256:   {'cd' * 32}" in result.output

    def test_a_truncated_file_exits_1(self, monkeypatch) -> None:
        reply = _verify_reply(
            size_mismatch=True,
            expected_size=10240,
            actual_size=5000,
            verification_error="Size mismatch: expected 10240 bytes, the file has 5000",
        )
        result = self._verify(monkeypatch, reply)

        assert result.exit_code == 1, result.output
        assert (
            "verification failed: Size mismatch: expected 10240 bytes, the file has 5000"
        ) in result.output
        assert "Actual size: 5,000 bytes" in result.output

    def test_a_sha256_changed_since_the_last_verify_exits_1(self, monkeypatch) -> None:
        reply = _verify_reply(
            sha256_changed=True,
            stored_sha256="ef" * 32,
            verification_error="SHA-256 changed since the last verify",
        )
        result = self._verify(monkeypatch, reply)

        assert result.exit_code == 1, result.output
        assert (
            "Download 1 verification failed: SHA-256 changed since the last verify"
        ) in result.output
        assert f"Calculated SHA-256: {'ab' * 32}" in result.output
        assert f"Stored SHA-256:     {'ef' * 32}" in result.output

    def test_a_missing_file_exits_1(self, monkeypatch) -> None:
        reply = {
            "verified": False,
            "download_id": 1,
            "verification_error": "Destination file does not exist: small.bin",
            "existing_download_error": None,
        }
        result = self._verify(monkeypatch, reply)

        assert result.exit_code == 1, result.output
        assert "verification failed: Destination file does not exist" in result.output

    def test_a_passing_verify_exits_0(self, monkeypatch) -> None:
        reply = {
            "verified": True,
            "download_id": 1,
            "status": "verified",
            "sha256": "ab" * 32,
            "actual_size": 10240,
            "verified_at": 1798135649,
        }
        result = self._verify(monkeypatch, reply)

        assert result.exit_code == 0, result.output
        assert "Download 1 verified successfully." in result.output


def test_verify_help_says_an_expected_sha256_is_kept() -> None:
    """#59: verify --help said a verify without --expected-sha256 compares the
    file with its last passing verify's SHA-256, but the download keeps one
    given to an earlier verify, even a failed one, and compares with it."""
    text = " ".join(_help(["verify"]).replace("│", " ").split())

    assert (
        "Use --expected-sha256 to give the SHA-256 the file must have. The download "
        "keeps it, even when that verify fails: a later verify without one compares "
        "the file with it, until another is given. With none given to this or an "
        "earlier verify, the file is compared with the SHA-256 of its last passing "
        "verify."
    ) in text
    assert "the download keeps it for later verifies." in text


def test_verify_help_says_a_failed_verify_is_checked_again() -> None:
    """#90: verify --help said --all skips 'a failed or cancelled one with no
    file', but one a verify failed after its transfer completed is checked
    again, its file still gone a missing file (#65). Only one whose transfer
    failed or was cancelled with no file of its own is skipped."""
    text = " ".join(_help(["verify"]).replace("│", " ").split())

    assert (
        "Verify every completed, verified, failed or cancelled download; one whose "
        "transfer failed or was cancelled with no file of its own is skipped, and "
        "one that failed a verify after its transfer completed is checked again."
    ) in text
    assert "a failed or cancelled one with no file is skipped" not in text


class TestVerifyAllNamesEachFailure:
    """#36: verify --all passed truncated and changed files and exited 0
    whatever failed. It names each failure and why, and exits 1 when one
    failed."""

    SUMMARY = {
        "verified": 1,
        "invalid_checksums": 2,
        "size_mismatches": 1,
        "missing_files": 1,
        "inaccessible": 0,
        "ineligible": 0,
        "errors": 0,
    }

    def _verify_all(self, monkeypatch, results: list[dict], summary: dict):
        monkeypatch.setattr(
            cli, "console", Console(width=200, force_terminal=False, color_system=None)
        )
        reply = {"results": results, "summary": summary}
        _running_service(monkeypatch, lambda method, params: (True, reply, None))
        return CliRunner().invoke(cli.app, ["verify", "--all", "--yes"])

    def test_one_failing_and_one_passing_exits_1(self, monkeypatch) -> None:
        results = [
            {
                "download_id": 1,
                "verified": False,
                "size_mismatch": True,
                "expected_size": 10240,
                "size": 5000,
                "sha256": "ab" * 32,
                "error": "Size mismatch: expected 10240 bytes, the file has 5000",
            },
            {"download_id": 2, "verified": True, "sha256": "cd" * 32, "size": 100},
            {
                "download_id": 3,
                "verified": False,
                "sha256_changed": True,
                "sha256": "ab" * 32,
                "stored_sha256": "ef" * 32,
                "size": 100,
                "error": "SHA-256 changed since the last verify",
            },
            {
                "download_id": 4,
                "verified": False,
                "checksum_mismatch": True,
                "sha256": "ab" * 32,
                "expected_sha256": "cd" * 32,
                "size": 100,
                "error": "SHA-256 checksum mismatch",
            },
            {"download_id": 5, "verified": False, "missing_file": True, "size": 0},
        ]
        result = self._verify_all(monkeypatch, results, self.SUMMARY)

        assert result.exit_code == 1, result.output
        lines = result.output.splitlines()
        assert "ID 1: Size mismatch — expected 10240 bytes, the file has 5000" in lines
        assert f"ID 2: Verified (SHA-256: {'cd' * 32}, Size: 100 bytes)" in lines
        assert "ID 3: SHA-256 changed since the last verify" in lines
        assert f"  Calculated: {'ab' * 32}" in lines
        assert f"  Stored:     {'ef' * 32}" in lines
        assert "ID 4: Checksum mismatch" in lines
        assert f"  Expected:   {'cd' * 32}" in lines
        assert "ID 5: Missing file — destination does not exist" in lines
        assert "  Size mismatch: 1" in lines
        assert "  Checksum mismatch: 2" in lines

    def test_all_passing_exits_0(self, monkeypatch) -> None:
        results = [
            {"download_id": 1, "verified": True, "sha256": "ab" * 32, "size": 10240},
            {"download_id": 2, "verified": True, "sha256": "cd" * 32, "size": 100},
        ]
        summary = {**self.SUMMARY, "verified": 2, "invalid_checksums": 0}
        summary.update(size_mismatches=0, missing_files=0)
        result = self._verify_all(monkeypatch, results, summary)

        assert result.exit_code == 0, result.output
        assert "  Verified: 2" in result.output.splitlines()

    def test_a_download_skipped_with_no_file_exits_0(self, monkeypatch) -> None:
        """#59: a failed or cancelled download with no file (a 404) made verify
        --all exit 1 as a missing file. It is named skipped, and no failure."""
        results = [
            {"download_id": 1, "verified": True, "sha256": "ab" * 32, "size": 10240},
            {
                "download_id": 2,
                "verified": False,
                "status": "skipped",
                "reason": "the download failed and has no file",
            },
        ]
        summary = {**self.SUMMARY, "invalid_checksums": 0, "skipped": 1}
        summary.update(size_mismatches=0, missing_files=0)
        result = self._verify_all(monkeypatch, results, summary)

        assert result.exit_code == 0, result.output
        lines = result.output.splitlines()
        assert "ID 2: Skipped — the download failed and has no file" in lines
        assert "Missing file —" not in result.output
        assert "  Missing files: 0" in lines
        assert "  Skipped (no file): 1" in lines

    def test_a_skipped_download_does_not_hide_a_failure(self, monkeypatch) -> None:
        results = [
            {
                "download_id": 1,
                "verified": False,
                "status": "skipped",
                "reason": "the download was cancelled and has no file",
            },
            {"download_id": 2, "verified": False, "missing_file": True, "size": 0},
        ]
        summary = {**self.SUMMARY, "verified": 0, "invalid_checksums": 0, "skipped": 1}
        summary.update(size_mismatches=0)
        result = self._verify_all(monkeypatch, results, summary)

        assert result.exit_code == 1, result.output
        lines = result.output.splitlines()
        assert "ID 1: Skipped — the download was cancelled and has no file" in lines
        assert "ID 2: Missing file — destination does not exist" in lines



class TestServiceStart:
    """Tests for forgedl service start command."""

    def test_service_start_when_not_running(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify service start starts the service when not running."""

        class MockLifecycle:
            _running = False

            def is_service_running(self):
                return self._running

            def start_detached_service(self, socket_timeout=5.0, log_level=None):
                self._running = True
                return True, None

        mock_lifecycle = MockLifecycle()
        monkeypatch.setattr(api, "get_lifecycle", lambda: mock_lifecycle)

        runner = CliRunner()
        result = runner.invoke(cli.app, ["service", "start"])

        assert result.exit_code == 0
        assert "started successfully" in result.output.lower() or "already running" in result.output.lower()

    def test_service_start_when_already_running(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify service start reports success when already running."""

        class MockLifecycle:
            def is_service_running(self):
                return True

            def start_detached_service(self, socket_timeout=5.0, log_level=None):
                return True, None

        mock_lifecycle = MockLifecycle()
        monkeypatch.setattr(api, "get_lifecycle", lambda: mock_lifecycle)

        runner = CliRunner()
        result = runner.invoke(cli.app, ["service", "start"])

        assert result.exit_code == 0
        assert "already running" in result.output.lower()

    @pytest.mark.parametrize(
        "value", ["-1", "0", "-0", "nan", "inf", "-inf", "1e999"]
    )
    def test_a_timeout_that_is_not_seconds_more_than_0_is_refused(
        self, monkeypatch: pytest.MonkeyPatch, value: str
    ) -> None:
        """#69: ``service start -t -1``, ``-t nan`` and ``-t 0`` started a
        service, gave up on it at once with 'Service failed to start within
        timeout' and exit 1, and stopped it. They are refused with exit 2
        before any start, as ``service stop`` refuses a negative or nan."""
        starts: list = []
        monkeypatch.setattr(
            api, "start_service", lambda *a, **k: starts.append(a) or True
        )

        result = CliRunner().invoke(cli.app, ["service", "start", "-t", value])

        # Typer colours its error box where the environment asks (CI does),
        # and wraps its lines.
        output = re.sub(r"\x1b\[[0-9;]*m", "", result.output)
        said = " ".join(re.sub(r"[│╭╮╰╯─]", " ", output).split())
        assert result.exit_code == 2, output
        assert "Invalid value for '--timeout'" in said
        assert "is not a number of seconds more than 0." in said
        assert starts == []

    def test_a_short_timeout_is_the_starts(self, monkeypatch: pytest.MonkeyPatch) -> None:
        starts: list = []
        monkeypatch.setattr(
            api, "start_service", lambda *a, **k: starts.append(a) or True
        )

        result = CliRunner().invoke(cli.app, ["service", "start", "-t", "0.5"])

        assert result.exit_code == 0, result.output
        assert starts == [(0.5,)]


class TestServiceStop:
    """Tests for forgedl service stop command."""

    def test_service_stop_when_running(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify service stop sends shutdown request."""

        class MockLifecycle:
            _running = True

            def is_service_running(self):
                return self._running

            def is_service_alive(self):
                return self._running

            def send_shutdown(self, timeout=5.0):
                self._running = False
                return True

        mock_lifecycle = MockLifecycle()
        monkeypatch.setattr(api, "get_lifecycle", lambda: mock_lifecycle)

        runner = CliRunner()
        result = runner.invoke(cli.app, ["service", "stop"])

        assert result.exit_code == 0
        assert "stopped" in result.output.lower()

    def test_service_stop_when_not_running(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify service stop handles stopped service gracefully."""

        class MockLifecycle:
            def is_service_running(self):
                return False

            def send_shutdown(self, timeout=5.0):
                return False

        mock_lifecycle = MockLifecycle()
        monkeypatch.setattr(api, "get_lifecycle", lambda: mock_lifecycle)

        runner = CliRunner()
        result = runner.invoke(cli.app, ["service", "stop"])

        assert result.exit_code == 0
        assert "not running" in result.output.lower()

    @pytest.mark.parametrize(
        ("args", "sent"),
        [([], 5.0), (["--timeout", "40"], 40.0), (["-t", "0"], 0.0)],
    )
    def test_service_stop_sends_its_timeout(
        self, monkeypatch: pytest.MonkeyPatch, args: list[str], sent: float
    ) -> None:
        """#39: --timeout is the service's own wait for its downloads."""

        class MockLifecycle:
            _running = True
            timeouts: list[float] = []

            def is_service_running(self):
                return self._running

            def is_service_alive(self):
                return self._running

            def send_shutdown(self, timeout=5.0):
                self.timeouts.append(timeout)
                self._running = False
                return True

        mock_lifecycle = MockLifecycle()
        monkeypatch.setattr(api, "get_lifecycle", lambda: mock_lifecycle)

        result = CliRunner().invoke(cli.app, ["service", "stop", *args])

        assert result.exit_code == 0, result.output
        assert mock_lifecycle.timeouts == [sent]

    def test_service_stop_refuses_a_negative_timeout(self) -> None:
        result = CliRunner().invoke(cli.app, ["service", "stop", "--timeout", "-1"])

        assert result.exit_code == 2, result.output

    @pytest.mark.parametrize("command", ["stop", "restart"])
    @pytest.mark.parametrize("value", ["inf", "-inf", "nan", "1e999"])
    def test_a_timeout_that_is_not_a_number_of_seconds_is_refused(
        self, monkeypatch: pytest.MonkeyPatch, command: str, value: str
    ) -> None:
        """#69: the service refuses a timeout that is not finite, so the CLI
        does first, before it sends anything, and says why."""
        sent: list = []
        monkeypatch.setattr(api, "is_running", lambda lifecycle=None: True)
        monkeypatch.setattr(api, "stop_service", lambda *a, **k: sent.append(a))

        result = CliRunner().invoke(
            cli.app, ["service", command, "--timeout", value]
        )

        # Typer colours its error box where the environment asks (CI does).
        output = re.sub(r"\x1b\[[0-9;]*m", "", result.output)
        assert result.exit_code == 2, output
        assert "Invalid value for '--timeout'" in output
        assert sent == []


class TestServiceRestart:
    """Tests for forgedl service restart command."""

    def test_service_restart_starts_when_stopped(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify restart starts a stopped service."""

        class MockLifecycle:
            _running = False

            def is_service_running(self):
                return self._running

            def start_detached_service(self, socket_timeout=5.0, log_level=None):
                self._running = True
                return True, None

        mock_lifecycle = MockLifecycle()
        monkeypatch.setattr(api, "get_lifecycle", lambda: mock_lifecycle)

        runner = CliRunner()
        result = runner.invoke(cli.app, ["service", "restart"])

        assert result.exit_code == 0
        assert "restarted" in result.output.lower()

    def test_service_restart_stops_and_starts(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify restart stops running service then starts new."""

        class MockLifecycle:
            _running = True

            def is_service_running(self):
                return self._running

            def is_service_alive(self):
                return self._running

            def send_shutdown(self, timeout=5.0):
                self._running = False
                return True

            def start_detached_service(self, socket_timeout=5.0, log_level=None):
                assert not self._running, "Service should be stopped before starting new instance"
                self._running = True
                return True, None

        mock_lifecycle = MockLifecycle()
        monkeypatch.setattr(api, "get_lifecycle", lambda: mock_lifecycle)

        runner = CliRunner()
        result = runner.invoke(cli.app, ["service", "restart"])

        assert result.exit_code == 0
        assert "restarted" in result.output.lower()

    @pytest.mark.parametrize(
        ("args", "sent", "start_wait"),
        [
            ([], 10.0, 10.0),
            (["-t", "3"], 3.0, api.START_TIMEOUT),
            (["-t", "0"], 0.0, api.START_TIMEOUT),
            (["-t", "30"], 30.0, 30.0),
        ],
    )
    def test_service_restart_sends_its_timeout(
        self,
        monkeypatch: pytest.MonkeyPatch,
        args: list[str],
        sent: float,
        start_wait: float,
    ) -> None:
        """#39: the stop's wait for downloads is the restart's --timeout. #69:
        the start waits that long too, and at least service start's default,
        so a short --timeout never fails a start that would have worked."""
        stops: list[tuple] = []
        starts: list[float] = []

        def stop(timeout, lifecycle=None, *, grace=api.STOP_GRACE):
            stops.append((timeout, grace))
            return True

        def start(timeout, lifecycle=None, *, log_level=None):
            starts.append(timeout)
            return True

        monkeypatch.setattr(api, "is_running", lambda lifecycle=None: True)
        monkeypatch.setattr(api, "stop_service", stop)
        monkeypatch.setattr(api, "start_service", start)

        result = CliRunner().invoke(cli.app, ["service", "restart", *args])

        assert result.exit_code == 0, result.output
        assert stops == [(sent, api.STOP_GRACE)]
        assert starts == [start_wait]


class TestServiceStatus:
    """Tests for forgedl service status command."""

    def test_service_status_stopped(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify status reports STOPPED when service is not running."""

        class MockLifecycle:
            socket_path = Path("/tmp/test.sock")

            def is_service_running(self):
                return False

        mock_lifecycle = MockLifecycle()
        monkeypatch.setattr(api, "get_lifecycle", lambda: mock_lifecycle)

        runner = CliRunner()
        result = runner.invoke(cli.app, ["service", "status"])

        assert result.exit_code == 0
        assert "STOPPED" in result.output.upper() or "not running" in result.output.lower()

    def test_service_status_running_with_ipc(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify status reports RUNNING with IPC health info."""

        def mock_send_ipc_request(method: str, params: dict):
            if method == "HEALTH":
                return True, {
                    "running": True,
                    "pid": 12345,
                    "lock_fd": True,
                    "active_downloads": 5,
                }, None
            return False, None, "Unexpected"

        class MockLifecycle:
            socket_path = Path("/tmp/test.sock")

            def is_service_running(self):
                return True

        mock_lifecycle = MockLifecycle()
        monkeypatch.setattr(api, "get_lifecycle", lambda: mock_lifecycle)
        monkeypatch.setattr(api, "send_ipc_request", mock_send_ipc_request)

        runner = CliRunner()
        result = runner.invoke(cli.app, ["service", "status"])

        assert result.exit_code == 0
        assert "RUNNING" in result.output.upper()
        assert "PID" in result.output
        assert "CLI version" in result.output  # Status now includes version

    @pytest.mark.parametrize(
        ("reply", "wait"),
        [
            ({"stopping": True, "stop_in": 27.2}, "  Waiting for them, up to 28 s more,"),
            ({}, "  Waiting for them, then pausing the rest"),
        ],
    )
    def test_a_stopping_service_says_so(
        self, monkeypatch: pytest.MonkeyPatch, reply: dict, wait: str
    ) -> None:
        """#69: a service whose stop waits for its downloads is STOPPING,
        not UNRESPONSIVE; one that does not say how long shows no seconds."""
        health = {"running": False, "pid": 4321, "lock_fd": True, "active_downloads": 2}

        class MockLifecycle:
            socket_path = Path("/tmp/test.sock")

            def is_service_running(self):
                return True

        monkeypatch.setattr(api, "get_lifecycle", MockLifecycle)
        monkeypatch.setattr(
            api,
            "send_ipc_request",
            lambda method, params: (True, {**health, **reply}, None),
        )

        result = CliRunner().invoke(cli.app, ["service", "status"])

        assert result.exit_code == 0, result.output
        lines = result.output.splitlines()
        assert lines[0] == "Service status: STOPPING"
        assert "  PID: 4321" in lines
        assert "  Active downloads: 2" in lines
        assert any(line.startswith(wait) for line in lines), result.output
        assert "  To pause them now: forgedl service stop -t 0" in lines
        assert "UNRESPONSIVE" not in result.output
        assert "IPC error" not in result.output
        assert "Socket exists" not in result.output


class TestIpcEventHandling:
    """Tests for IPC event handling during request/response."""

    def test_send_ipc_request_survives_the_protocol(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A status request does not fail on the protocol."""

        import forgedl.service.lifecycle as lifecycle_module

        class MockLifecycle:
            socket_path = Path("/tmp/test.sock")

            def is_service_running(self):
                return True

            def get_socket_path(self):
                return self.socket_path

        mock = MockLifecycle()
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: mock)

        runner = CliRunner()
        result = runner.invoke(cli.app, ["service", "status"])

        # The test just verifies the command doesn't crash with protocol errors
        # Full integration test is in test_service.py
        assert result.exit_code in (0, 1)  # Can fail if no service, but not due to protocol error


class TestDownloadWatch:
    """Tests for the download --watch flag."""

    def test_download_watch_flag_exists(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify the --watch flag is available on download command."""
        runner = CliRunner()
        result = runner.invoke(cli.app, ["download", "--help"])
        assert "--watch" in result.output.lower() or "-w" in result.output

    def test_download_without_watch_flag(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify download without --watch works normally."""

        import forgedl.service.lifecycle as lifecycle_module

        class MockLifecycle:
            _running = False

            def is_service_running(self):
                return self._running

            def start_detached_service(self):
                self._running = True
                return True, None

        def mock_send_ipc_request(method, params):
            return True, {"download_id": 1, "status": "pending"}, None

        monkeypatch.setattr(api, "send_ipc_request", mock_send_ipc_request)
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["download", "https://example.com/file.bin"])

        # Should succeed without --watch (simple submission)
        assert result.exit_code == 0
        assert "Submitted" in result.output or "submitted" in result.output.lower()


class TestWatchProgressHandler:
    """Tests for WatchProgressHandler class."""

    def test_watch_handler_initialization(self) -> None:
        """Verify WatchProgressHandler initializes correctly."""
        from pathlib import Path

        from forgedl.cli import WatchProgressHandler

        console = Console()
        handler = WatchProgressHandler(console, Path("/tmp/test.socket"))

        assert handler.download_tasks == {}
        assert handler.completed_downloads == set()
        assert handler.error_downloads == set()
        assert handler._running is False

    @staticmethod
    def _stream(*events) -> list[dict]:
        """A snapshot of download 1 (and 2), then ``events``, as the service
        sends them."""
        from forgedl.service.events import (
            DownloadState,
            EventType,
            Snapshot,
            StreamEvent,
        )

        first = DownloadState(1, "http://127.0.0.1:9/a", "/d/a.bin", "downloading",
                              total_bytes=100)
        second = DownloadState(2, "http://127.0.0.1:9/b", "/d/b.bin", "downloading",
                               total_bytes=100)
        messages = [StreamEvent(EventType.SNAPSHOT, 1, Snapshot((first, second))).to_wire()]
        for seq, (event_type, body) in enumerate(events, start=2):
            messages.append(StreamEvent(event_type, seq, body).to_wire())
        return messages

    def test_watch_handler_progress_and_completion(self) -> None:
        """Progress moves the bar; ``completed`` finishes it."""
        from dataclasses import replace
        from pathlib import Path

        from forgedl.cli import WatchProgressHandler
        from forgedl.service.events import DownloadChanged, EventType, Progress

        handler = WatchProgressHandler(Console(quiet=True), Path("/tmp/test.socket"))
        messages = self._stream(
            (EventType.PROGRESS, Progress(1, 40, 100, 40.0, 5.0, "downloading")),
        )
        for message in messages:
            handler.handle_message(message, {1})
        task = handler.progress.tasks[0]
        assert task.completed == 40
        assert task.total == 100

        from forgedl.service.events import StreamState

        done = StreamState()
        for message in messages:
            done.receive(message)
        record = replace(done.downloads[1], status="completed", downloaded_bytes=100)
        completed = {
            "v": 1, "seq": 3, "type": EventType.COMPLETED.value,
            "data": DownloadChanged(record).to_wire(),
        }
        handler.handle_message(completed, {1})
        assert handler.completed_downloads == {1}
        assert task.completed == 100
        assert 2 not in handler.download_tasks  # not watched

    def test_watch_handler_shows_the_service_speed(self) -> None:
        """#42: the bar's speed is the one the stream carries, from the first
        progress update with bytes; Rich's own estimate needs two updates and
        showed ``?`` there. A download with no speed shows ``?``."""
        from pathlib import Path

        from forgedl.cli import ServiceSpeedColumn, WatchProgressHandler
        from forgedl.service.events import EventType, Progress

        handler = WatchProgressHandler(Console(quiet=True), Path("/tmp/test.socket"))
        snapshot, progress = self._stream(
            (EventType.PROGRESS, Progress(1, 40, 100, 40.0, 5000.0, "downloading")),
        )
        [speed_column] = [
            c for c in handler.progress.columns if isinstance(c, ServiceSpeedColumn)
        ]

        handler.handle_message(snapshot, {1})
        task = handler.progress.tasks[0]
        assert speed_column.render(task).plain == "?"  # no bytes yet

        handler.handle_message(progress, {1})
        assert task.completed == 40
        assert speed_column.render(task).plain == "5.0 kB/s"

    def test_watch_handler_shows_a_stalled_download_with_no_speed(self) -> None:
        """#90: once a download has sent nothing for a second the service
        sends its bytes with no speed, and the bar shows ``0 bytes/s``. Rich's
        own estimate, from the bar's earlier updates, holds the last speed
        for as long as no byte arrives, so it does not stand in there. A
        completed download shows Rich's average."""
        from dataclasses import replace
        from pathlib import Path

        from forgedl.cli import ServiceSpeedColumn, WatchProgressHandler
        from forgedl.service.events import (
            DownloadChanged,
            EventType,
            Progress,
            StreamState,
        )

        handler = WatchProgressHandler(Console(quiet=True), Path("/tmp/test.socket"))
        messages = self._stream(
            (EventType.PROGRESS, Progress(1, 20, 100, 20.0, 4000.0, "downloading")),
            (EventType.PROGRESS, Progress(1, 40, 100, 40.0, 5000.0, "downloading")),
            (EventType.PROGRESS, Progress(1, 40, 100, 40.0, 0.0, "downloading")),
        )
        [speed_column] = [
            c for c in handler.progress.columns if isinstance(c, ServiceSpeedColumn)
        ]
        for message in messages[:3]:
            handler.handle_message(message, {1})
        task = handler.progress.tasks[0]
        assert speed_column.render(task).plain == "5.0 kB/s"

        handler.handle_message(messages[3], {1})  # stalled
        assert task.completed == 40
        assert task.speed  # Rich's estimate: the last speed, held
        assert speed_column.render(task).plain == "0 bytes/s"

        done = StreamState()
        for message in messages:
            done.receive(message)
        record = replace(done.downloads[1], status="completed", downloaded_bytes=100)
        handler.handle_message(
            {
                "v": 1, "seq": 5, "type": EventType.COMPLETED.value,
                "data": DownloadChanged(record).to_wire(),
            },
            {1},
        )
        assert handler.completed_downloads == {1}
        assert speed_column.render(task).plain not in ("?", "0 bytes/s")

    def test_a_lost_connection_says_which_downloads_are_paused(
        self, monkeypatch
    ) -> None:
        """#90: a service stop pauses the downloads it stops, and the stream's
        last word on them is ``paused``, before it closes the connection. The
        watch said they continue running in background; it names those paused
        and how to go on, and says the others run on."""
        from pathlib import Path

        import forgedl.cli as cli
        from forgedl.cli import WatchProgressHandler
        from forgedl.service.events import DownloadChanged, DownloadState, EventType

        handler = WatchProgressHandler(Console(quiet=True), Path("/tmp/test.socket"))
        paused = DownloadState(2, "http://127.0.0.1:9/b", "/d/b.bin", "paused",
                               total_bytes=100)
        for message in self._stream((EventType.PAUSED, DownloadChanged(paused))):
            handler.handle_message(message, None)
        assert handler.paused({1, 2}) == {2}
        assert handler.finished_downloads == set()

        console = Console(width=200, color_system=None, record=True)
        monkeypatch.setattr(cli, "console", console)
        cli._say_connection_lost({1, 2}, {1, 2})
        cli._say_connection_lost({2}, {1, 2})
        cli._say_connection_lost(set(), {1})
        resume = "forgedl resume <ID> continues one once a service runs again."
        assert console.export_text().splitlines() == [
            f"Lost the connection to the service. Paused, not running: ID 1, ID 2. {resume}",
            f"Lost the connection to the service. Paused, not running: ID 2. {resume} "
            "Still running in background: ID 1.",
            "Lost the connection to the service. Downloads continue running in "
            "background.",
        ]

    def test_watch_handler_error_tracking(self) -> None:
        """``error`` ends the bar as failed, with the error's text."""
        from pathlib import Path

        from forgedl.cli import WatchProgressHandler
        from forgedl.service.events import (
            DownloadChanged,
            DownloadState,
            EventType,
        )

        handler = WatchProgressHandler(Console(quiet=True), Path("/tmp/test.socket"))
        failed = DownloadState(2, "http://127.0.0.1:9/b", "/d/b.bin", "failed",
                               error="Connection failed")
        for message in self._stream((EventType.ERROR, DownloadChanged(failed))):
            handler.handle_message(message, None)

        assert handler.error_downloads == {2}
        task = handler.progress.tasks[handler.download_tasks[2]]
        assert "Connection failed" in task.description

    def test_watch_handler_ends_a_cancelled_download_as_cancelled(self) -> None:
        """#77: ``cancelled`` ends the bar as cancelled, in the grey of a
        cancelled download, not as a red failure."""
        from pathlib import Path

        from forgedl.cli import WatchProgressHandler
        from forgedl.service.events import (
            DownloadChanged,
            DownloadState,
            EventType,
        )

        handler = WatchProgressHandler(Console(quiet=True), Path("/tmp/test.socket"))
        cancelled = DownloadState(1, "http://127.0.0.1:9/a", "/d/a.bin", "cancelled",
                                  error="Cancelled by user")
        for message in self._stream((EventType.CANCELLED, DownloadChanged(cancelled))):
            handler.handle_message(message, {1})

        assert handler.cancelled_downloads == {1}
        assert handler.error_downloads == set()
        assert handler.finished_downloads == {1}
        task = handler.progress.tasks[handler.download_tasks[1]]
        assert task.description == "ID 1: [grey70]CANCELLED"

    def test_watch_handler_removed_download_ends(self) -> None:
        """A watched download whose record is removed is not waited for."""
        from pathlib import Path

        from forgedl.cli import WatchProgressHandler
        from forgedl.service.events import EventType, Removed

        handler = WatchProgressHandler(Console(quiet=True), Path("/tmp/test.socket"))
        for message in self._stream((EventType.REMOVED, Removed((1,)))):
            handler.handle_message(message, {1})
        assert handler.error_downloads == {1}

    def test_watch_handler_resubscribes_after_a_gap(self) -> None:
        """A skipped sequence number asks the service for a fresh snapshot."""
        from pathlib import Path

        from forgedl.cli import WatchProgressHandler
        from forgedl.service.events import EventType, Progress

        class Client:
            subscribes = 0

            def subscribe(self, timeout=5.0):
                Client.subscribes += 1

        handler = WatchProgressHandler(Console(quiet=True), Path("/tmp/test.socket"))
        handler._socket = Client()
        snapshot, progress = self._stream(
            (EventType.PROGRESS, Progress(1, 40, 100, 40.0, 5.0, "downloading")),
        )
        handler.handle_message(snapshot, {1})
        handler.handle_message(progress | {"seq": 5}, {1})  # 2 to 4 were lost
        assert Client.subscribes == 1
        assert handler.download_info[1]["downloaded_bytes"] == 0
        handler._socket = None

    def test_watch_handler_stop_is_idempotent(self) -> None:
        """Verify WatchProgressHandler.stop() can be called multiple times safely."""
        from pathlib import Path

        from forgedl.cli import WatchProgressHandler

        console = Console()
        handler = WatchProgressHandler(console, Path("/tmp/test.socket"))

        # Stop without starting - should be safe
        handler.stop()
        assert handler._running is False

        # Start and stop
        handler._running = True
        handler.stop()
        assert handler._running is False

        # Call stop again - should not raise
        handler.stop()
        assert handler._running is False

    def test_watch_handler_stop_without_raise_on_progress_error(self, caplog) -> None:
        """Verify WatchProgressHandler.stop() catches exceptions from progress.stop(),
        logs them with their traceback, and still disconnects."""
        from pathlib import Path

        from forgedl.cli import WatchProgressHandler

        console = Console()
        handler = WatchProgressHandler(console, Path("/tmp/test.socket"))
        handler._running = True

        # Mock progress.stop to raise an exception
        original_stop = handler.progress.stop
        handler.progress.stop = lambda: (_ for _ in ()).throw(RuntimeError("Progress stop error"))

        # stop() should catch the exception and still disconnect
        with caplog.at_level("WARNING", logger="forgedl.cli"):
            handler.stop()
        assert handler._running is False
        assert handler._socket is None
        [record] = caplog.records
        assert record.levelname == "WARNING"
        assert record.getMessage() == "Could not stop the progress display"
        assert str(record.exc_info[1]) == "Progress stop error"

        # Restore
        handler.progress.stop = original_stop


    def test_watch_handler_stop_multiple_times_safe(self) -> None:
        """Verify WatchProgressHandler.stop() can be called multiple times safely."""
        from pathlib import Path

        from forgedl.cli import WatchProgressHandler

        console = Console()
        handler = WatchProgressHandler(console, Path("/tmp/test.socket"))

        # Call stop multiple times - should not raise
        for _ in range(10):
            handler.stop()

        assert handler._running is False

    def test_watch_handler_stop_after_start_stop_cycle(self) -> None:
        """Verify WatchProgressHandler.stop() works after start/stop cycles."""
        from pathlib import Path

        from forgedl.cli import WatchProgressHandler

        console = Console()
        handler = WatchProgressHandler(console, Path("/tmp/test.socket"))

        # Multiple start/stop cycles
        for _ in range(3):
            handler._running = True
            handler.stop()
            assert handler._running is False

            handler._running = True
            handler.stop()
            assert handler._running is False


class TestBulkRetryIPC:
    """Tests for CLI retry --all command using IPC."""

    def test_retry_all_uses_bulk_retry(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify retry --all uses BULK_RETRY_DOWNLOADS."""
        import forgedl.service.lifecycle as lifecycle_module

        ipc_calls = []

        def mock_send_ipc_request(method: str, params: dict):
            ipc_calls.append((method, params))
            return True, {"results": [], "summary": {"eligible": 0, "submitted": 0, "skipped": 0, "failed": 0}}, None

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(api, "send_ipc_request", mock_send_ipc_request)
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["retry", "--all", "--yes"])

        assert result.exit_code == 0, f"Output: {result.output}"
        assert ("BULK_RETRY_DOWNLOADS", {}) in ipc_calls

    def test_retry_all_shows_summary(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify retry --all shows summary output."""
        import forgedl.service.lifecycle as lifecycle_module

        def mock_send_ipc_request(method: str, params: dict):
            return True, {
                "results": [
                    {"download_id": 1, "status": "submitted"},
                    {"download_id": 2, "status": "skipped", "reason": "already active"},
                ],
                "summary": {"eligible": 2, "submitted": 1, "skipped": 1, "failed": 0}
            }, None

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(api, "send_ipc_request", mock_send_ipc_request)
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["retry", "--all", "--yes"])

        assert result.exit_code == 0
        assert "Summary:" in result.output
        assert "Eligible:" in result.output
        assert "Submitted:" in result.output


class TestBulkResumeIPC:
    """Tests for CLI resume --all command using IPC."""

    def test_resume_all_uses_bulk_resume(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify resume --all uses BULK_RESUME_DOWNLOADS."""
        import forgedl.service.lifecycle as lifecycle_module

        ipc_calls = []

        def mock_send_ipc_request(method: str, params: dict):
            ipc_calls.append((method, params))
            return True, {"results": [], "summary": {"eligible": 0, "resumed": 0, "skipped": 0, "failed": 0}}, None

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(api, "send_ipc_request", mock_send_ipc_request)
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["resume", "--all", "--yes"])

        assert result.exit_code == 0, f"Output: {result.output}"
        assert ("BULK_RESUME_DOWNLOADS", {}) in ipc_calls

    def test_resume_all_shows_summary(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify resume --all shows summary output."""
        import forgedl.service.lifecycle as lifecycle_module

        def mock_send_ipc_request(method: str, params: dict):
            return True, {
                "results": [
                    {"download_id": 1, "status": "resumed"},
                    {"download_id": 2, "status": "skipped", "reason": "already active"},
                ],
                "summary": {"eligible": 2, "resumed": 1, "skipped": 1, "failed": 0}
            }, None

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(api, "send_ipc_request", mock_send_ipc_request)
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["resume", "--all", "--yes"])

        assert result.exit_code == 0
        assert "Summary:" in result.output
        assert "Resumed:" in result.output


class TestBulkVerifyIPC:
    """Tests for CLI verify --all command using IPC."""

    def test_verify_all_uses_bulk_verify(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify verify --all uses BULK_VERIFY_DOWNLOADS."""
        import forgedl.service.lifecycle as lifecycle_module

        ipc_calls = []

        def mock_send_ipc_request(method: str, params: dict):
            ipc_calls.append((method, params))
            return True, {"results": [], "summary": {"verified": 0, "invalid_checksums": 0, "missing_files": 0, "inaccessible": 0, "ineligible": 0, "errors": 0}}, None

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(api, "send_ipc_request", mock_send_ipc_request)
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["verify", "--all", "--yes"])

        assert result.exit_code == 0, f"Output: {result.output}"
        assert ("BULK_VERIFY_DOWNLOADS", {}) in ipc_calls

    def test_verify_all_shows_summary(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify verify --all shows summary output."""
        import forgedl.service.lifecycle as lifecycle_module

        def mock_send_ipc_request(method: str, params: dict):
            return True, {
                "results": [
                    {"download_id": 1, "verified": True, "sha256": "abc123", "size": 1000},
                ],
                "summary": {"verified": 1, "invalid_checksums": 0, "missing_files": 0, "inaccessible": 0, "ineligible": 0, "errors": 0}
            }, None

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(api, "send_ipc_request", mock_send_ipc_request)
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["verify", "--all", "--yes"])

        assert result.exit_code == 0
        assert "Verified:" in result.output


class TestBulkCommandNoIdNoAll:
    """Tests for errors when no ID and no --all."""

    def test_retry_requires_id_or_all(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify retry requires either download_id or --all."""
        import forgedl.service.lifecycle as lifecycle_module

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["retry"])

        assert result.exit_code == 1
        assert "either provide a download id or use --all" in result.output.lower()

    def test_resume_requires_id_or_all(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify resume requires either download_id or --all."""
        import forgedl.service.lifecycle as lifecycle_module

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["resume"])

        assert result.exit_code == 1
        assert "either provide a download id or use --all" in result.output.lower()

    def test_verify_requires_id_or_all(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify verify requires either download_id or --all."""
        import forgedl.service.lifecycle as lifecycle_module

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["verify"])

        assert result.exit_code == 1
        assert "either provide a download id or use --all" in result.output.lower()


class TestBulkPauseIPC:
    """Tests for CLI pause --all command using IPC."""

    def test_pause_all_uses_bulk_pause(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify pause --all uses BULK_PAUSE_DOWNLOADS."""
        import forgedl.service.lifecycle as lifecycle_module

        ipc_calls = []

        def mock_send_ipc_request(method: str, params: dict):
            ipc_calls.append((method, params))
            return True, {"results": [], "summary": {"eligible": 0, "paused": 0, "skipped": 0, "failed": 0}}, None

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(api, "send_ipc_request", mock_send_ipc_request)
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["pause", "--all", "--yes"])

        assert result.exit_code == 0
        assert ("BULK_PAUSE_DOWNLOADS", {}) in ipc_calls

    def test_pause_all_shows_summary(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify pause --all shows summary output."""
        import forgedl.service.lifecycle as lifecycle_module

        def mock_send_ipc_request(method: str, params: dict):
            return True, {
                "results": [
                    {"download_id": 1, "status": "paused"},
                    {"download_id": 2, "status": "skipped", "reason": "not active"},
                ],
                "summary": {"eligible": 2, "paused": 1, "skipped": 1, "failed": 0}
            }, None

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(api, "send_ipc_request", mock_send_ipc_request)
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

        runner = CliRunner()
        result = runner.invoke(cli.app, ["pause", "--all", "--yes"])

        assert result.exit_code == 0
        assert "Paused:" in result.output
        assert "Skipped:" in result.output


# A part Rich would read as a tag (#17).
TAGGED_URL = "https://example.com/[hd]/clip.mp4"
TAGGED_FILE = "[hd] clip.mp4"

COMMANDS = [
    [],
    ["download"],
    ["list"],
    ["info"],
    ["flush"],
    ["pause"],
    ["resume"],
    ["cancel"],
    ["retry"],
    ["verify"],
    ["service"],
    ["service", "start"],
    ["service", "stop"],
    ["service", "restart"],
    ["service", "status"],
]

# A colour or style code. Typer's help is in colour where it forces a terminal
# (on CI, GITHUB_ACTIONS), and a code can sit inside '--help' or '<bool>'.
STYLE_CODE = re.compile(r"\x1b\[[0-9;]*m")


def _help(args: list[str]) -> str:
    """The help of ``forgedl ARGS --help`` as plain text."""
    result = CliRunner().invoke(cli.app, [*args, "--help"])
    assert result.exit_code == 0, result.output
    return STYLE_CODE.sub("", result.output)


class TestPrintedAsWritten:
    """#17: the help and the hints print as written. Rich read a bracketed
    part as markup (the hint's broken closing tag printed '[]', a '[hd]' in a
    URL or a file name vanished), and Typer 0.29's Rich help put '<bool>'
    after every flag."""

    @pytest.fixture
    def wide(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A plain console wide enough that no line wraps."""
        monkeypatch.setattr(
            cli, "console", Console(width=200, force_terminal=False, color_system=None)
        )

    @pytest.fixture
    def service(self, monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, dict]]:
        """A running service that takes a download and lists it."""
        import forgedl.service.lifecycle as lifecycle_module

        calls: list[tuple[str, dict]] = []

        def send(method: str, params: dict):
            calls.append((method, params))
            if method == "ADD_DOWNLOAD":
                return True, {"download_id": 1, "status": "pending"}, None
            if method == "LIST_DOWNLOADS":
                record = {
                    "id": 1,
                    "url": TAGGED_URL,
                    "output_path": TAGGED_FILE,
                    "status": "downloading",
                    "downloaded_bytes": 10,
                    "total_bytes": 100,
                }
                return True, {"downloads": [record]}, None
            return False, None, "Unexpected method"

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(api, "send_ipc_request", send)
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())
        return calls

    @pytest.mark.parametrize("command", COMMANDS, ids=lambda c: " ".join(c) or "forgedl")
    def test_help_shows_no_bool_and_no_empty_tag(self, command: list[str]) -> None:
        text = _help(command)

        assert "--help" in text
        assert "<bool>" not in text
        assert "[]" not in text

    def test_a_flag_shows_no_type_and_an_option_keeps_its_own(self) -> None:
        text = _help(["download"])

        def row(option: str) -> str:
            # The options table's row, not the docstring's "Use --watch ...".
            return next(
                line for line in text.splitlines() if line.lstrip("│ ").startswith(option)
            )

        assert "-w" in row("--watch")
        assert "<" not in row("--watch")
        # Typer 0.29 writes the type '<path>'; the oldest Typer ForgeDL allows
        # (pyproject.toml, tested on CI, #18) writes it 'PATH'.
        assert re.search(r"<path>|\bPATH\b", row("--output"))

    def test_the_download_hint_prints_as_written(self, wide, service) -> None:
        result = CliRunner().invoke(cli.app, ["download", "https://example.com/a.bin"])

        assert result.exit_code == 0, result.output
        assert "forgedl resume <ID>, or forgedl cancel <ID>" in result.output
        assert "[]" not in result.output
        assert "<bool>" not in result.output

    def test_the_download_hint_styles_every_id_alike(self, service, monkeypatch) -> None:
        # #59: in colour, Rich's highlighter read the hint from the first '<' to
        # the last '>' as one XML tag and bolded '<ID' in one command, '>' in
        # another.
        monkeypatch.setattr(
            cli,
            "console",
            Console(width=200, force_terminal=True, color_system="standard", no_color=False),
        )

        result = CliRunner().invoke(cli.app, ["download", "https://example.com/a.bin"])

        assert result.exit_code == 0, result.output
        hint = [line for line in result.output.splitlines() if line.startswith("Use ")]
        assert len(hint) == 2
        for command in ("list", "info <ID>", "pause <ID>", "resume <ID>", "cancel <ID>"):
            assert f"\x1b[36mforgedl {command}\x1b[0m" in result.output
        for line in hint:
            assert set(STYLE_CODE.findall(line)) == {"\x1b[36m", "\x1b[0m"}, repr(line)

    def test_the_submitting_line_styles_only_its_count(self, service, monkeypatch) -> None:
        # #77: in colour, Rich's highlighter read 'download(s)' as a call and
        # showed 'download' in bold magenta and its '(' and ')' in bold.
        monkeypatch.setattr(
            cli,
            "console",
            Console(width=200, force_terminal=True, color_system="standard", no_color=False),
        )

        result = CliRunner().invoke(cli.app, ["download", "https://example.com/a.bin"])

        assert result.exit_code == 0, result.output
        line = next(
            line for line in result.output.splitlines() if line.startswith("Submitting ")
        )
        assert line == (
            "Submitting \x1b[36m1\x1b[0m download(s) to background service."
        ), repr(line)

    def test_a_tagged_url_and_file_print_as_written(
        self, wide, service, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        result = CliRunner().invoke(cli.app, ["download", TAGGED_URL, "-o", TAGGED_FILE])

        assert result.exit_code == 0, result.output
        sent = str(tmp_path / TAGGED_FILE)
        assert ("ADD_DOWNLOAD", {"url": TAGGED_URL, "output_path": sent}) in service
        submitted = next(
            line for line in result.output.splitlines() if line.startswith("Submitted ")
        )
        assert submitted == f"Submitted  ID 1: {TAGGED_URL}  →  {sent}"

    def test_list_shows_a_tagged_file_as_written(self, wide, service) -> None:
        result = CliRunner().invoke(cli.app, ["list"])

        assert result.exit_code == 0, result.output
        row = next(line for line in result.output.splitlines() if "downloading" in line)
        assert row.rstrip(" │").endswith(TAGGED_FILE)

    def test_a_tagged_error_prints_as_written(self, wide, service, monkeypatch) -> None:
        def refuse(method: str, params: dict):
            return True, {"error": {"code": 400, "message": "bad [hd] name"}}, None

        monkeypatch.setattr(api, "send_ipc_request", refuse)
        result = CliRunner().invoke(cli.app, ["download", TAGGED_URL, "-o", TAGGED_FILE])

        assert result.exit_code == 1, result.output
        assert f"Failed     {TAGGED_URL}: " in result.output
        assert "bad [hd] name" in result.output

    @pytest.mark.parametrize(
        ("error", "printed"),
        [
            (api.ShutdownFailed("x"), "Error: Failed to send shutdown request."),
            (api.StopTimeout("x"), "Error: Service did not stop within timeout."),
            (
                RuntimeError("socket [hd] gone"),
                "Error waiting for service termination: socket [hd] gone",
            ),
        ],
    )
    def test_service_stop_errors_print_as_written(
        self, wide, monkeypatch: pytest.MonkeyPatch, error: Exception, printed: str
    ) -> None:
        """A stray closing tag made Rich raise instead of printing the error,
        and markup=False printed the tags themselves."""

        def fail(*args, **kwargs):
            raise error

        monkeypatch.setattr(api, "stop_service", fail)
        result = CliRunner().invoke(cli.app, ["service", "stop"])

        assert result.exit_code == 1, result.output
        assert isinstance(result.exception, SystemExit), result.exception
        assert result.output.strip() == printed

    @pytest.mark.parametrize(
        ("error", "printed"),
        [
            (api.ShutdownFailed("x"), "Error: Failed to send shutdown request."),
            (api.StopTimeout("x"), "Error: Service did not stop within timeout."),
            (
                RuntimeError("socket [hd] gone"),
                "Error stopping service: socket [hd] gone",
            ),
        ],
    )
    def test_service_restart_stop_errors_print_as_written(
        self, wide, monkeypatch: pytest.MonkeyPatch, error: Exception, printed: str
    ) -> None:
        """#39: the restart's errors are styled text, never their markup."""

        def fail(*args, **kwargs):
            raise error

        monkeypatch.setattr(api, "is_running", lambda lifecycle=None: True)
        monkeypatch.setattr(api, "stop_service", fail)
        result = CliRunner().invoke(cli.app, ["service", "restart"])

        assert result.exit_code == 1, result.output
        assert isinstance(result.exception, SystemExit), result.exception
        assert result.output.splitlines() == ["Stopping existing service...", printed]

    def test_service_restart_start_error_prints_as_written(
        self, wide, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def fail(*args, **kwargs):
            raise api.ServiceStartFailed("log at /x/[hd].log")

        monkeypatch.setattr(api, "is_running", lambda lifecycle=None: False)
        monkeypatch.setattr(api, "start_service", fail)
        result = CliRunner().invoke(cli.app, ["service", "restart"])

        assert result.exit_code == 1, result.output
        assert result.output.splitlines() == [
            "Starting new service...",
            "Error: Failed to start service: log at /x/[hd].log",
            "Service is now stopped.",
        ]


# A file name ending in a backslash (#44).
BACKSLASH_FILE = "back\\"
BACKSLASH_URL = "https://example.com/back.bin"


class TestTrailingBackslash:
    r"""#44: a value ending in a backslash prints with one. rich.markup.escape
    doubles it for a tag that might follow, and with none after it Rich
    printed both: '-o back\' showed 'back\\'."""

    @pytest.fixture
    def plain(self, monkeypatch: pytest.MonkeyPatch) -> Console:
        """A plain console wide enough that no line wraps."""
        console = Console(width=200, force_terminal=False, color_system=None)
        monkeypatch.setattr(cli, "console", console)
        return console

    @pytest.fixture
    def service(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A running service holding one download to ``back\\``."""
        import forgedl.service.lifecycle as lifecycle_module

        record = {
            "id": 1,
            "url": BACKSLASH_URL,
            "output_path": BACKSLASH_FILE,
            "status": "downloading",
            "downloaded_bytes": 10,
            "total_bytes": 100,
            "error": None,
            "created_at": 1798135529,
            "updated_at": 1798135589,
        }

        def send(method: str, params: dict):
            if method == "ADD_DOWNLOAD":
                return True, {"download_id": 1, "status": "pending"}, None
            if method == "LIST_DOWNLOADS":
                return True, {"downloads": [record]}, None
            if method == "GET_DOWNLOAD":
                return True, {"download": record}, None
            return False, None, "Unexpected method"

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(api, "send_ipc_request", send)
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())

    @pytest.mark.parametrize(
        "value", ["back\\", "back\\\\", "\\", "x[hd]\\", "a\\[b]", "[hd] clip.mp4"]
    )
    def test_escape_prints_as_written(self, plain: Console, value: str) -> None:
        """At the end of its markup, before plain text, and in a style left
        open to the end, as the CLI puts a value."""
        escaped = cli._escape(value)
        with plain.capture() as printed:
            plain.print(f"[bold]Destination:[/] {escaped}")
            plain.print(f"[red]{escaped}: refused")
            plain.print(f"ID 1: [red]FAILED: {escaped}")

        assert printed.get().splitlines() == [
            f"Destination: {value}",
            f"{value}: refused",
            f"ID 1: FAILED: {value}",
        ]

    def test_the_submitted_line_shows_one_backslash(
        self, plain, service, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        result = CliRunner().invoke(cli.app, ["download", BACKSLASH_URL, "-o", "back\\"])

        assert result.exit_code == 0, result.output
        submitted = next(
            line for line in result.output.splitlines() if line.startswith("Submitted ")
        )
        assert submitted == f"Submitted  ID 1: {BACKSLASH_URL}  →  {tmp_path}/back\\"

    def test_info_shows_one_backslash(self, plain, service) -> None:
        result = CliRunner().invoke(cli.app, ["info", "1"])

        assert result.exit_code == 0, result.output
        assert "Destination: back\\" in result.output.splitlines()

    def test_list_shows_one_backslash(self, plain, service) -> None:
        result = CliRunner().invoke(cli.app, ["list"])

        assert result.exit_code == 0, result.output
        row = next(line for line in result.output.splitlines() if "downloading" in line)
        assert row.rstrip(" │").endswith(" back\\")

    def test_watch_bars_show_one_backslash(self) -> None:
        """A bar's file name, and a failed bar's error."""
        from forgedl.cli import WatchProgressHandler
        from forgedl.service.events import (
            DownloadChanged,
            DownloadState,
            EventType,
            Snapshot,
            StreamEvent,
        )

        running = DownloadState(1, BACKSLASH_URL, "/d/back\\", "downloading",
                                total_bytes=100)
        failed = DownloadState(2, BACKSLASH_URL, "/d/b.bin", "failed",
                               error="cannot write C:\\")
        handler = WatchProgressHandler(Console(quiet=True), Path("/tmp/test.socket"))
        for message in (
            StreamEvent(EventType.SNAPSHOT, 1, Snapshot((running,))).to_wire(),
            StreamEvent(EventType.ERROR, 2, DownloadChanged(failed)).to_wire(),
        ):
            handler.handle_message(message, None)

        description = handler.progress.columns[0]
        shown = [description.render(task).plain for task in handler.progress.tasks]
        assert shown == ["ID 1: back\\", "ID 2: FAILED: cannot write C:\\"]


class TestInfoTimes:
    """#44: info shows its times as a local date and time; Created and
    Updated were raw Unix seconds (Created: 1798135529)."""

    @pytest.fixture(autouse=True)
    def utc(self, monkeypatch: pytest.MonkeyPatch):
        """Local time is UTC, and the time zone is put back after."""
        monkeypatch.setenv("TZ", "UTC")
        time.tzset()
        yield
        monkeypatch.undo()
        time.tzset()

    @staticmethod
    def _info(monkeypatch: pytest.MonkeyPatch, **times) -> list[str]:
        """``forgedl info 1``'s lines, for a download with ``times``."""
        import forgedl.service.lifecycle as lifecycle_module

        record = {"id": 1, "url": "https://example.com/a.bin", "status": "completed",
                  "output_path": "a.bin", **times}

        def send(method: str, params: dict):
            if method == "GET_DOWNLOAD":
                return True, {"download": record}, None
            return False, None, "Unexpected method"

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(api, "send_ipc_request", send)
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())
        monkeypatch.setattr(
            cli, "console", Console(width=200, force_terminal=False, color_system=None)
        )
        result = CliRunner().invoke(cli.app, ["info", "1"])
        assert result.exit_code == 0, result.output
        return [line.strip() for line in result.output.splitlines()]

    def test_times_are_dates(self, monkeypatch: pytest.MonkeyPatch) -> None:
        lines = self._info(
            monkeypatch,
            created_at=1798135529,
            updated_at=1798135589,
            verified_at=1798135649,
        )

        assert "Created: 2026-12-24 18:05:29" in lines
        assert "Updated: 2026-12-24 18:06:29" in lines
        assert "Verified at: 2026-12-24 18:07:29" in lines

    def test_a_missing_time_is_unknown(self, monkeypatch: pytest.MonkeyPatch) -> None:
        lines = self._info(monkeypatch)

        assert "Created: Unknown" in lines
        assert "Updated: Unknown" in lines


class TestVersion:
    """#18: ``forgedl --version`` and ``service status`` print the installed
    package's version, whose one source is pyproject.toml."""

    def test_version_prints_the_installed_version(self) -> None:
        result = CliRunner().invoke(cli.app, ["--version"])

        assert result.exit_code == 0, result.output
        assert result.output == f"forgedl {metadata.version('forgedl')}\n"

    def test_version_runs_no_command_and_asks_no_service(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def no_service():
            raise AssertionError("--version looked for the service")

        monkeypatch.setattr(api, "client_version", lambda: "9.8.7")
        monkeypatch.setattr(api, "get_lifecycle", no_service)
        result = CliRunner().invoke(cli.app, ["--version", "list"])

        assert result.exit_code == 0, result.output
        assert result.output == "forgedl 9.8.7\n"

    def test_help_lists_version_as_a_flag(self) -> None:
        text = _help([])
        row = next(line for line in text.splitlines() if "--version" in line)

        assert "Print forgedl's version and exit." in row
        assert "<" not in row

    def test_service_status_prints_the_installed_version(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        class Stopped:
            socket_path = Path("/nonexistent/forgedl.sock")

            def is_service_running(self) -> bool:
                return False

        monkeypatch.setattr(api, "get_lifecycle", lambda: Stopped())
        result = CliRunner().invoke(cli.app, ["service", "status"])

        assert result.exit_code == 0, result.output
        assert f"CLI version: {metadata.version('forgedl')}" in result.output


SMALL = bytes(range(256)) * 16
MEDIUM = bytes(i % 251 for i in range(256 * 1024))


class TestDestinationFolder:
    """#37: a relative -o and the default file name are in the folder the
    command runs in, not the one the service started in, and the record holds
    the absolute path."""

    @pytest.fixture
    def wide(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A plain console wide enough that no path wraps."""
        monkeypatch.setattr(
            cli, "console", Console(width=400, force_terminal=False, color_system=None)
        )

    @pytest.fixture
    def sent(self, monkeypatch: pytest.MonkeyPatch) -> list[dict]:
        """A running service that takes every download: what each add sent."""
        import forgedl.service.lifecycle as lifecycle_module

        added: list[dict] = []

        def send(method: str, params: dict):
            if method == "ADD_DOWNLOAD":
                added.append(params)
                return True, {"download_id": len(added), "status": "pending"}, None
            return False, None, "Unexpected method"

        class MockLifecycle:
            def is_service_running(self):
                return True

        monkeypatch.setattr(api, "send_ipc_request", send)
        monkeypatch.setattr(lifecycle_module, "ServiceLifecycle", lambda: MockLifecycle())
        return added

    @pytest.mark.parametrize(
        ("options", "path"),
        [
            (["-o", "rel.bin"], "{here}/rel.bin"),
            (["-o", "sub/../rel.bin"], "{here}/sub/../rel.bin"),
            # Without -o, this folder: the service saves under the URL's
            # name in it, as with '-o .'.
            ([], "{here}"),
            (["-o", "/abs/x.bin"], "/abs/x.bin"),
            # A '~' the shell left as written (quoted, or after '=') is the
            # home folder, not a folder named '~' here.
            (["-o", "~/x.bin"], "{home}/x.bin"),
            (["--output=~/x.bin"], "{home}/x.bin"),
            # A '~name' that names no user is a name here, as the shell keeps
            # it: it neither stops the command nor goes to a home folder.
            (["-o", "~tmp.bin"], "{here}/~tmp.bin"),
        ],
        ids=[
            "relative",
            "dot-dot",
            "default",
            "absolute",
            "home",
            "home-after-equals",
            "tilde-name",
        ],
    )
    def test_download_sends_an_absolute_path(
        self,
        wide,
        sent,
        options: list[str],
        path: str,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        home = tmp_path / "home"
        monkeypatch.setenv("HOME", str(home))
        monkeypatch.chdir(tmp_path)
        result = CliRunner().invoke(
            cli.app, ["download", "https://example.com/d/a.bin", *options]
        )

        assert result.exit_code == 0, result.output
        expected = path.format(here=tmp_path, home=home)
        assert [params["output_path"] for params in sent] == [expected]
        assert f"→  {expected}" in result.output

    @pytest.mark.parametrize(
        "args",
        [["{url}"], ["{url}", "-o", "rel.bin"], ["-i", "{urls}"]],
        ids=["default", "relative", "from-a-file"],
    )
    def test_download_from_a_deleted_folder_says_so_once(
        self,
        wide,
        sent,
        args: list[str],
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """#90: ``mkdir /tmp/x; cd /tmp/x; rmdir /tmp/x; forgedl download URL``
        crashed with a traceback (``FileNotFoundError`` from ``os.getcwd``),
        exit 1, after it started the service. With no ``-o``, a relative one
        or ``-i``, it says in one ``Error:`` line that the folder is gone,
        starts no service and sends nothing."""
        (tmp_path / "urls.txt").write_text("https://example.com/b.bin\n")
        gone = tmp_path / "x"
        gone.mkdir()
        monkeypatch.chdir(gone)
        gone.rmdir()
        started: list[object] = []
        monkeypatch.setattr(api, "ensure_service", lambda *a, **k: started.append(a))
        url, urls = "https://example.com/d/a.bin", tmp_path / "urls.txt"

        result = CliRunner().invoke(
            cli.app, ["download", *(a.format(url=url, urls=urls) for a in args)]
        )

        assert result.exit_code == 1, result.output
        assert result.exception is None or isinstance(result.exception, SystemExit)
        assert result.output.splitlines() == [f"Error: {api.FOLDER_GONE}"]
        assert started == [] and sent == []

    def test_download_from_a_deleted_folder_to_an_absolute_path(
        self, wide, sent, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An absolute ``-o`` needs no folder to run in."""
        gone = tmp_path / "x"
        gone.mkdir()
        monkeypatch.chdir(gone)
        gone.rmdir()
        result = CliRunner().invoke(
            cli.app,
            ["download", "https://example.com/d/a.bin", "-o", str(tmp_path / "a.bin")],
        )

        assert result.exit_code == 0, result.output
        assert [params["output_path"] for params in sent] == [str(tmp_path / "a.bin")]

    def test_download_from_a_file_sends_this_folder_for_each(
        self, wide, sent, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        (tmp_path / "urls.txt").write_text(
            "https://example.com/a.bin\nhttps://example.com/d/b.iso\n"
        )
        result = CliRunner().invoke(cli.app, ["download", "-i", "urls.txt"])

        assert result.exit_code == 0, result.output
        assert [params["output_path"] for params in sent] == [
            str(tmp_path),
            str(tmp_path),
        ]

    @pytest.fixture
    def files(self):
        server = FileServer({"/small.bin": SMALL, "/med.bin": MEDIUM}).start()
        yield server
        server.stop()

    @staticmethod
    def _download(*args: str) -> int:
        """Run ``forgedl download ARGS`` here; the download's ID."""
        result = CliRunner().invoke(cli.app, ["download", *args])
        assert result.exit_code == 0, result.output
        return int(re.search(r"Submitted  ID (\d+):", result.output).group(1))

    @staticmethod
    def _wait_completed(*download_ids: int, timeout: float = 20.0) -> None:
        service = api.ServiceAPI()
        deadline = time.monotonic() + timeout
        for download_id in download_ids:
            while (info := service.info(download_id)).status != "completed":
                assert info.status != "failed", info.error
                assert time.monotonic() < deadline, f"{download_id}: {info.status}"
                time.sleep(0.05)

    def test_files_save_in_the_commands_folder_not_the_services(
        self, wide, files, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The issue's steps, on a real service: the first download starts it
        in one folder, the next two run in another."""
        started_in, here = tmp_path / "a", tmp_path / "b"
        started_in.mkdir()
        here.mkdir()

        monkeypatch.chdir(started_in)
        first = self._download(files.url("/small.bin"))
        self._wait_completed(first)

        monkeypatch.chdir(here)
        named = self._download(files.url("/med.bin"), "-o", "rel-med.bin")
        default = self._download(files.url("/small.bin"))
        self._wait_completed(named, default)

        assert (here / "rel-med.bin").read_bytes() == MEDIUM
        # The service's folder holds a small.bin, and it played no part.
        assert (here / "small.bin").read_bytes() == SMALL
        assert sorted(p.name for p in started_in.iterdir()) == ["small.bin"]

        for download_id, path in (
            (first, started_in / "small.bin"),
            (named, here / "rel-med.bin"),
            (default, here / "small.bin"),
        ):
            result = CliRunner().invoke(cli.app, ["info", str(download_id)])
            assert result.exit_code == 0, result.output
            assert f"Destination: {path}" in result.output.splitlines()
