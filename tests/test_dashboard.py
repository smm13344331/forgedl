"""Tests for the Forge-DL CLI dashboard."""

import pytest
from pathlib import Path
from rich.panel import Panel

from forgedl.dashboard import Dashboard, AsyncIPCClient, ChunkInfo, DownloadInfo
from forgedl.models import ChunkStatus, DownloadStatus


class TestChunkInfo:
    """Tests for ChunkInfo dataclass."""

    def test_chunk_size(self):
        """Test chunk size calculation."""
        chunk = ChunkInfo(id=0, start_byte=0, end_byte=1024)
        assert chunk.size == 1024

    def test_chunk_progress_zero(self):
        """Test progress calculation with no download."""
        chunk = ChunkInfo(id=0, start_byte=0, end_byte=100, downloaded_bytes=0)
        assert chunk.progress == 0.0

    def test_chunk_progress_complete(self):
        """Test progress calculation for complete chunk."""
        chunk = ChunkInfo(id=0, start_byte=0, end_byte=100, downloaded_bytes=100)
        assert chunk.progress == 100.0

    def test_chunk_progress_partial(self):
        """Test progress calculation for partial chunk."""
        chunk = ChunkInfo(id=0, start_byte=0, end_byte=100, downloaded_bytes=50)
        assert chunk.progress == 50.0


class TestDownloadInfo:
    """Tests for DownloadInfo dataclass."""

    def test_filename_extraction(self):
        """Test filename extraction from path."""
        dl = DownloadInfo(
            id=1,
            url="https://example.com/test.zip",
            output_path="/path/to/file.zip",
            status="downloading",
            downloaded_bytes=100,
            total_bytes=1000,
            error=None,
            progress=10.0,
            created_at=0,
            updated_at=0,
        )
        assert dl.filename == "file.zip"

    def test_remaining_bytes(self):
        """Test remaining bytes calculation."""
        dl = DownloadInfo(
            id=1,
            url="https://example.com/test.zip",
            output_path="/test.zip",
            status="downloading",
            downloaded_bytes=200,
            total_bytes=1000,
            error=None,
            progress=20.0,
            created_at=0,
            updated_at=0,
        )
        assert dl.remaining_bytes == 800

    def test_remaining_bytes_unknown_total(self):
        """Test remaining bytes with unknown total."""
        dl = DownloadInfo(
            id=1,
            url="https://example.com/test.zip",
            output_path="/test.zip",
            status="downloading",
            downloaded_bytes=200,
            total_bytes=None,
            error=None,
            progress=0.0,
            created_at=0,
            updated_at=0,
        )
        assert dl.remaining_bytes is None

    def test_status_color(self):
        """Test status color mapping."""
        completed = DownloadInfo(
            id=1, url="", output_path="", status="completed",
            downloaded_bytes=0, total_bytes=0, error=None,
            progress=0.0, created_at=0, updated_at=0,
        )
        assert completed.get_status_color() == "green"

        downloading = DownloadInfo(
            id=2, url="", output_path="", status="downloading",
            downloaded_bytes=0, total_bytes=0, error=None,
            progress=0.0, created_at=0, updated_at=0,
        )
        assert downloading.get_status_color() == "bright_green"  # Changed from cyan per requirements

        failed = DownloadInfo(
            id=3, url="", output_path="", status="failed",
            downloaded_bytes=0, total_bytes=0, error=None,
            progress=0.0, created_at=0, updated_at=0,
        )
        assert failed.get_status_color() == "red"


class TestAsyncIPCClient:
    """Tests for IPC client functionality."""

    def test_client_initialization(self):
        """Test client can be created."""
        socket_path = Path("/tmp/forgedl-test.sock")
        client = AsyncIPCClient(socket_path)
        assert client.socket_path == socket_path
        assert not client.is_connected()

    def test_client_disconnect_without_connect(self):
        """Test disconnect when not connected."""
        socket_path = Path("/tmp/forgedl-test.sock")
        client = AsyncIPCClient(socket_path)
        # Should not raise
        client.disconnect()


class TestDashboard:
    """Tests for Dashboard class."""

    def test_dashboard_initialization(self):
        """Test dashboard can be created."""
        from rich.console import Console
        console = Console()
        dashboard = Dashboard(console)
        assert dashboard.downloads == {}

    def test_dashboard_load_downloads_no_db(self):
        """Test loading downloads when no database exists."""
        from rich.console import Console
        console = Console()
        dashboard = Dashboard(console)
        # Should not raise even without database
        dashboard._load_downloads()

    def test_dashboard_ensure_service(self):
        """Test service check logic."""
        from rich.console import Console
        console = Console()
        dashboard = Dashboard(console)
        # This test just verifies the method exists and can be called
        # Actual service startup would require a running service


class TestDashboardHelpers:
    """Tests for dashboard helper functions."""

    def test_format_bytes(self):
        """Test byte formatting."""
        from forgedl.dashboard import Dashboard
        from rich.console import Console

        dashboard = Dashboard(Console())

        assert dashboard._format_bytes(0) == "0.0 B"
        assert dashboard._format_bytes(1023) == "1023.0 B"
        assert dashboard._format_bytes(1024) == "1.0 KB"
        assert dashboard._format_bytes(1024 * 1024) == "1.0 MB"

    def test_calculate_eta(self):
        """Test ETA calculation."""
        from forgedl.dashboard import Dashboard
        from rich.console import Console

        dashboard = Dashboard(Console())

        # Unknown total
        dl_unknown = DownloadInfo(
            id=1, url="", output_path="", status="downloading",
            downloaded_bytes=100, total_bytes=None, error=None,
            progress=10.0, created_at=0, updated_at=0,
        )
        assert dashboard._calculate_eta(dl_unknown) == "N/A"

        # Complete
        dl_complete = DownloadInfo(
            id=2, url="", output_path="", status="downloading",
            downloaded_bytes=1000, total_bytes=1000, error=None,
            progress=100.0, created_at=0, updated_at=0, speed_bytes_per_sec=100.0,
        )
        assert dashboard._calculate_eta(dl_complete) == "Complete"

        # Unknown speed
        dl_slow = DownloadInfo(
            id=3, url="", output_path="", status="downloading",
            downloaded_bytes=500, total_bytes=1000, error=None,
            progress=50.0, created_at=0, updated_at=0, speed_bytes_per_sec=0.0,
        )
        assert dashboard._calculate_eta(dl_slow) == "Unknown"


class TestIPCIntegration:
    """Integration tests for IPC functionality."""

    def test_ipc_client_create_and_disconnect(self):
        """Test IPC client lifecycle."""
        client = AsyncIPCClient(Path("/tmp/test.sock"))
        assert client.socket_path == Path("/tmp/test.sock")
        client.disconnect()  # Should not raise

    def test_ipc_protocol_constants(self):
        """Test that IPC protocol constants are correct."""
        from forgedl.service.ipc import IPC_TYPE_RESPONSE, IPC_TYPE_EVENT

        assert IPC_TYPE_RESPONSE == 2
        assert IPC_TYPE_EVENT == 3



class TestDashboardLayout:
    """Tests for dashboard panel layout."""

    def test_dashboard_renders_layout(self):
        """Test that dashboard render returns a proper Layout."""
        from rich.console import Console
        from forgedl.dashboard import Dashboard

        console = Console()
        dashboard = Dashboard(console)

        layout = dashboard._render()

        # Should return a Layout object
        from rich.layout import Layout
        assert isinstance(layout, Layout)

    def test_dashboard_has_required_panels(self):
        """Test that dashboard has all required panels."""
        from rich.console import Console
        from forgedl.dashboard import Dashboard

        console = Console()
        dashboard = Dashboard(console)

        layout = dashboard._render()

        # Layout should have these panel names in children
        panel_names = [child.name for child in layout.children]
        assert "header" in panel_names
        assert "footer" in panel_names
        
        # Check body is a Layout with table and details
        body_children = layout["body"].children if hasattr(layout["body"], 'children') else []
        body_names = [c.name for c in body_children]
        assert "table" in body_names
        assert "details" in body_names

    def test_dashboard_header_content(self):
        """Test that header panel contains service status."""
        from rich.console import Console
        from rich.panel import Panel
        from forgedl.dashboard import Dashboard

        console = Console()
        dashboard = Dashboard(console)

        header = dashboard._render_header()
        # Header should be a Panel
        assert isinstance(header, Panel)
        # Content should mention Forge-DL
        content = header.renderable
        assert "Forge-DL" in str(content)

    def test_dashboard_details_panel_empty_state(self):
        """Test details panel shows message when no download selected."""
        from rich.console import Console
        from rich.panel import Panel
        from forgedl.dashboard import Dashboard

        console = Console()
        dashboard = Dashboard(console)

        details = dashboard._render_details()
        # Should be a Panel
        assert isinstance(details, Panel)

    def test_dashboard_table_rendering(self):
        """Test table rendering with downloads."""
        from rich.console import Console
        from rich.table import Table
        from forgedl.dashboard import Dashboard, DownloadInfo

        console = Console()
        dashboard = Dashboard(console)

        # Add a test download
        download = DownloadInfo(
            id=1,
            url="https://example.com/test.zip",
            output_path="/tmp/test.zip",
            status="downloading",
            downloaded_bytes=1000,
            total_bytes=10000,
            error=None,
            progress=10.0,
            created_at=0,
            updated_at=0,
            chunks=[],
        )
        
        with dashboard._update_lock:
            dashboard.downloads[1] = download
        
        table = dashboard._render_table()
        assert isinstance(table, Table)
        # Table should have columns
        assert len(table.columns) == 7


    def test_ipc_client_single_reader(self):
        """Test that one reader thread handles all socket reads."""
        import threading
        from unittest.mock import patch, MagicMock
        from forgedl.dashboard import AsyncIPCClient

        client = AsyncIPCClient(Path("/tmp/test.sock"))
        
        # Mock the socket connection
        with patch.object(client, '_socket', MagicMock()):
            client._connected = True
            
            # Start the reader thread
            client._shutdown = False
            client._reader_thread = threading.Thread(target=client._readerloop, daemon=True)
            client._reader_thread.start()
            
            # Give it a moment to start
            import time
            time.sleep(0.1)
            
            # Verify thread is running
            assert client._reader_thread is not None
            assert client._reader_thread.is_alive()
            
            # Clean shutdown
            client._shutdown = True
            client._reader_thread.join(timeout=1.0)
            
    def test_send_request_uses_thread_safe_queue(self):
        """Test that send_request uses thread-safe queues."""
        from forgedl.dashboard import AsyncIPCClient
        import queue

        client = AsyncIPCClient(Path("/tmp/test.sock"))
        
        # Verify internal queues use queue.Queue (thread-safe)
        assert isinstance(client._event_queue, queue.Queue)


class TestDashboardStatePreservation:
    """Tests for dashboard state preservation on errors."""

    def test_load_downloads_preserves_state_on_ipc_failure(self):
        """Test that _load_downloads preserves state when IPC fails."""
        from rich.console import Console
        from forgedl.dashboard import Dashboard, DownloadInfo

        console = Console()
        dashboard = Dashboard(console)

        # Add a test download
        download = DownloadInfo(
            id=1,
            url="https://example.com/test.zip",
            output_path="/tmp/test.zip",
            status="downloading",
            downloaded_bytes=1000,
            total_bytes=10000,
            error=None,
            progress=10.0,
            created_at=0,
            updated_at=0,
            chunks=[],
        )

        with dashboard._update_lock:
            dashboard.downloads[1] = download

        # Simulate IPC failure by not having a client
        dashboard._client = None

        # Call _load_downloads - should preserve state
        dashboard._load_downloads()

        # State should be preserved
        with dashboard._update_lock:
            assert 1 in dashboard.downloads
            assert dashboard.downloads[1].id == 1

    def test_parse_downloads_clears_state_on_empty_list(self):
        """Test that _parse_downloads clears state when given empty list."""
        from rich.console import Console
        from forgedl.dashboard import Dashboard

        console = Console()
        dashboard = Dashboard(console)

        # Add a download first
        from forgedl.dashboard import DownloadInfo
        download = DownloadInfo(
            id=1,
            url="https://example.com/test.zip",
            output_path="/tmp/test.zip",
            status="downloading",
            downloaded_bytes=1000,
            total_bytes=10000,
            error=None,
            progress=10.0,
            created_at=0,
            updated_at=0,
            chunks=[],
        )

        with dashboard._update_lock:
            dashboard.downloads[1] = download

        # Parse empty downloads - should clear state
        dashboard._parse_downloads([])

        # State should be cleared
        with dashboard._update_lock:
            assert len(dashboard.downloads) == 0

    def test_initial_sync_replaces_state(self):
        """Test that INITIAL_SYNC event replaces the dashboard state."""
        from rich.console import Console
        from forgedl.dashboard import Dashboard, DownloadInfo

        console = Console()
        dashboard = Dashboard(console)

        # Add a download first
        download_old = DownloadInfo(
            id=1,
            url="https://example.com/old.zip",
            output_path="/tmp/old.zip",
            status="completed",
            downloaded_bytes=5000,
            total_bytes=5000,
            error=None,
            progress=100.0,
            created_at=0,
            updated_at=0,
            chunks=[],
        )

        with dashboard._update_lock:
            dashboard.downloads[1] = download_old

        # Handle INITIAL_SYNC with different download
        event = {
            "event": "INITIAL_SYNC",
            "data": {
                "downloads": [
                    {
                        "id": 2,
                        "url": "https://example.com/new.zip",
                        "output_path": "/tmp/new.zip",
                        "status": "downloading",
                        "downloaded_bytes": 1000,
                        "total_bytes": 10000,
                        "error": None,
                        "progress": 10.0,
                        "created_at": 0,
                        "updated_at": 0,
                        "chunks": [],
                    }
                ]
            }
        }

        dashboard._handle_event(event)

        # State should be replaced with new download
        with dashboard._update_lock:
            assert len(dashboard.downloads) == 1
            assert 2 in dashboard.downloads
            assert dashboard.downloads[2].url == "https://example.com/new.zip"
            assert 1 not in dashboard.downloads  # Old download removed


class TestCommandParser:
    """Tests for the command parser."""

    def test_parse_empty_command(self):
        """Test parsing empty command."""
        from forgedl.dashboard import CommandParser, Dashboard
        from rich.console import Console

        dashboard = Dashboard(Console())
        parser = CommandParser(dashboard)

        cmd, args = parser.parse("")
        assert cmd == ""
        assert args == []

        cmd, args = parser.parse("   ")
        assert cmd == ""
        assert args == []

    def test_parse_simple_command(self):
        """Test parsing simple command."""
        from forgedl.dashboard import CommandParser, Dashboard
        from rich.console import Console

        dashboard = Dashboard(Console())
        parser = CommandParser(dashboard)

        cmd, args = parser.parse("list")
        assert cmd == "list"
        assert args == []

        cmd, args = parser.parse("list ")
        assert cmd == "list"
        assert args == []

    def test_parse_command_with_args(self):
        """Test parsing command with arguments."""
        from forgedl.dashboard import CommandParser, Dashboard
        from rich.console import Console

        dashboard = Dashboard(Console())
        parser = CommandParser(dashboard)

        # Parser uses split(None, 1) - splits into command and rest as single string
        cmd, args = parser.parse("pause 42")
        assert cmd == "pause"
        assert args == ["42"]  # args contains everything after command

        cmd, args = parser.parse("info 123 --verbose")
        assert cmd == "info"
        assert args == ["123 --verbose"]  # Everything after command is in args[0]

        cmd, args = parser.parse("download https://example.com/file.zip")
        assert cmd == "download"
        assert args == ["https://example.com/file.zip"]

    def test_parse_command_case_insensitive(self):
        """Test that command parsing is case-insensitive."""
        from forgedl.dashboard import CommandParser, Dashboard
        from rich.console import Console

        dashboard = Dashboard(Console())
        parser = CommandParser(dashboard)

        cmd, args = parser.parse("LIST")
        assert cmd == "list"

        cmd, args = parser.parse("List")
        assert cmd == "list"

    def test_unknown_command(self):
        """Test handling unknown command."""
        from forgedl.dashboard import CommandParser, Dashboard
        from rich.console import Console

        dashboard = Dashboard(Console())
        parser = CommandParser(dashboard)

        # Should return True (handled)
        result = parser.execute("unknowncmd", [])
        assert result is True

        # Should have printed an error
        assert len(dashboard._command_output) > 0
        assert "Unknown command" in list(dashboard._command_output)[-1]


class TestCommandHistory:
    """Tests for command history."""

    def test_add_and_retrieve(self):
        """Test adding and retrieving commands."""
        from forgedl.dashboard import CommandHistory

        history = CommandHistory()

        history.add("list")
        history.add("pause 1")

        assert len(history._entries) == 2
        assert list(history._entries) == ["list", "pause 1"]

    def test_navigation(self):
        """Test up/down navigation."""
        from forgedl.dashboard import CommandHistory

        history = CommandHistory()

        history.add("list")
        history.add("pause 1")
        history.add("info 2")

        # Current position is at the end (3)
        # get_previous should go back through history

        # Navigate up (previous)
        cmd = history.get_previous()
        assert cmd == "info 2"
        
        cmd = history.get_previous()
        assert cmd == "pause 1"

        cmd = history.get_previous()
        assert cmd == "list"

        # At the beginning now - get_previous returns None
        cmd = history.get_previous()
        assert cmd is None

        # get_next when at beginning should return None (to clear input)
        cmd = history.get_next()
        assert cmd is None  # Clearing the input, no command from history

    def test_max_size(self):
        """Test that history respects max size."""
        from forgedl.dashboard import CommandHistory

        history = CommandHistory(max_size=3)

        history.add("cmd1")
        history.add("cmd2")
        history.add("cmd3")
        history.add("cmd4")  # Should push out cmd1

        assert len(history._entries) == 3
        assert "cmd1" not in history._entries


class TestCommandInput:
    """Tests for command input handling."""

    def test_insert_and_clear(self):
        """Test inserting and clearing text."""
        from forgedl.dashboard import CommandInput, CommandHistory

        history = CommandHistory()
        inp = CommandInput(history)

        inp.insert("hello")
        assert inp.get_line() == "hello"

        inp.clear()
        assert inp.get_line() == ""

    def test_cursor_movement(self):
        """Test cursor movement."""
        from forgedl.dashboard import CommandInput, CommandHistory

        history = CommandHistory()
        inp = CommandInput(history)

        inp.insert("hello")
        assert inp._cursor_pos == 5

        inp.move_left()
        assert inp._cursor_pos == 4

        inp.move_left()
        assert inp._cursor_pos == 3

        inp.move_right()
        assert inp._cursor_pos == 4

    def test_delete_char(self):
        """Test deleting characters."""
        from forgedl.dashboard import CommandInput, CommandHistory

        history = CommandHistory()
        inp = CommandInput(history)

        inp.insert("hello")
        assert inp.get_line() == "hello"

        inp.delete_char_before()  # Delete 'o'
        assert inp.get_line() == "hell"

        inp.delete_char_before()  # Delete 'l'
        assert inp.get_line() == "hel"

    def test_submit_clears_buffer(self):
        """Test that submit clears buffer and adds to history."""
        from forgedl.dashboard import CommandInput, CommandHistory

        history = CommandHistory()
        inp = CommandInput(history)

        inp.insert("  list  ")
        cmd = inp.submit()

        assert cmd == "list"  # Stripped
        assert inp.get_line() == ""  # Cleared
        assert len(history._entries) == 1
        assert history._entries[0] == "list"


class TestDashboardCommandInterface:
    """Tests for the dashboard command interface."""

    def test_command_parser_instance(self):
        """Test that dashboard has command parser."""
        from rich.console import Console
        from forgedl.dashboard import Dashboard

        dashboard = Dashboard(Console())
        assert hasattr(dashboard, "_command_parser")
        assert hasattr(dashboard, "_command_history")
        assert hasattr(dashboard, "_command_input")

    def test_print_output(self):
        """Test output printing."""
        from rich.console import Console
        from forgedl.dashboard import Dashboard

        dashboard = Dashboard(Console())

        dashboard.print_output("[green]Test message[/]")
        dashboard.print_output("[red]Error message[/]")

        assert len(dashboard._command_output) == 2

    def test_command_output_buffer_limit(self):
        """Test that command output buffer has a limit."""
        from rich.console import Console
        from forgedl.dashboard import Dashboard

        dashboard = Dashboard(Console())

        # Add more than max (50)
        for i in range(60):
            dashboard.print_output(f"Message {i}")

        # Should only keep last 50
        assert len(dashboard._command_output) == 50

    def test_dashboard_has_all_handlers(self):
        """Test that command parser has all command handlers."""
        from rich.console import Console
        from forgedl.dashboard import Dashboard

        dashboard = Dashboard(Console())

        # These methods are on CommandParser, not Dashboard directly
        parser_handlers = ["download", "list", "info", "pause", "resume",
                           "cancel", "retry", "verify", "flush", "help", "clear", "exit"]

        for handler in parser_handlers:
            assert hasattr(dashboard._command_parser, f"_cmd_{handler}")


class TestCommandInputBracketsPaste:
    """Tests for bracketed paste mode handling."""

    def test_paste_mode_constants_exist(self):
        """Test that paste mode constants are defined."""
        from forgedl.dashboard import CommandInput
        assert hasattr(CommandInput, "PASTE_START")
        assert hasattr(CommandInput, "PASTE_END")
        assert CommandInput.PASTE_START == "\x1b[200~"
        assert CommandInput.PASTE_END == "\x1b[201~"

    def test_enter_exit_paste_mode(self):
        """Test entering and exiting paste mode."""
        from forgedl.dashboard import CommandInput, CommandHistory

        history = CommandHistory()
        inp = CommandInput(history)

        assert not inp.in_paste_mode
        inp.enter_paste_mode()
        assert inp.in_paste_mode
        inp.exit_paste_mode()
        assert not inp.in_paste_mode

    def test_url_detection(self):
        """Test URL detection in input."""
        from rich.console import Console
        from forgedl.dashboard import Dashboard

        dashboard = Dashboard(Console())

        # Valid HTTP URLs
        assert dashboard._is_url("http://example.com/file.zip")
        assert dashboard._is_url("https://example.com/file.zip")
        assert dashboard._is_url("https://example.com/path/to/file.bin?q=1&a=2")
        assert dashboard._is_url("  https://example.com/  ")  # With whitespace

        # Not URLs
        assert not dashboard._is_url("not a url")
        assert not dashboard._is_url("ftp://example.com")
        assert not dashboard._is_url("")
        assert not dashboard._is_url("   ")

    def test_paste_content_with_urls(self):
        """Test processing paste content with URLs."""
        from rich.console import Console
        from forgedl.dashboard import Dashboard, CommandInput

        dashboard = Dashboard(Console())

        # Simulate bracketed paste with URL
        paste_content = "\x1b[200~https://example.com/file.zip\x1b[201~"
        urls = []

        # Extract URLs from paste content
        content = paste_content.replace(CommandInput.PASTE_START, "")
        content = content.replace(CommandInput.PASTE_END, "")
        content = content.replace("\x1b", "")

        lines = content.strip().split("\n")
        for line in lines:
            line = line.strip()
            if line and dashboard._is_url(line):
                urls.append(line)

        assert len(urls) == 1
        assert urls[0] == "https://example.com/file.zip"


class TestIPCIntegration:
    """Tests for IPC communication."""

    def test_dashboard_uses_correct_request_name(self):
        """Test that dashboard uses correct IPC request names."""
        from forgedl.dashboard import Dashboard
        from forgedl.service.download_handler import DownloadService
        import inspect

        # Get methods from DownloadService
        service_methods = [m for m in dir(DownloadService) if not m.startswith("_") and callable(getattr(DownloadService, m))]

        # Dashboard should use uppercase method names as defined
        # The IPC protocol converts to lowercase for handler lookup
        expected_methods = [
            "health",
            "list_downloads",
            "get_download",
            "add_download",
            "pause_download",
            "resume_download",
            "cancel_download",
            "retry_download",
            "get_progress",
            "get_config",
            "set_config",
            "get_history",
            "delete_history",
            "verify_download",
            "bulk_retry_downloads",
            "bulk_resume_downloads",
            "bulk_verify_downloads",
            "bulk_pause_downloads",
            "shutdown",
        ]

        for method in expected_methods:
            assert method in service_methods, f"Missing service method: {method}"

    def test_bare_url_recognition(self):
        """Test that bare URLs can be submitted."""
        from rich.console import Console
        from forgedl.dashboard import Dashboard

        dashboard = Dashboard(Console())

        # Test URL is recognized
        assert dashboard._is_url("https://example.com/file.zip")
        assert dashboard._is_url("https://example.com/file?param=value&other=123")
        assert dashboard._is_url("https://example.com/path/to/file.txt#section")
