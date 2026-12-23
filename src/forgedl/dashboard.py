"""Rich-based CLI download dashboard for Forge-DL.

This module provides the terminal dashboard for monitoring downloads
in real-time using Rich live rendering with a persistent command interface.
"""

from __future__ import annotations

import json
import os
import queue
import select
import signal
import socket
import struct
import sys
import time
import threading
from collections import deque
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Optional

from rich import box
from rich.console import Console
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text
from rich.style import Style
from rich.layout import Layout
from rich.columns import Columns

from .config import ConfigManager
from .theme import (
    COLORS,
    get_status_style,
    get_progress_bar_colors,
    SUCCESS_STYLE,
    WARNING_STYLE,
    ERROR_STYLE,
    PROMPT_STYLE,
    TITLE_STYLE,
    PRIMARY_TEXT,
    SECONDARY_TEXT,
    MUTED_TEXT,
)
from .database import DownloadDatabase
from .models import ChunkStatus, DownloadStatus
from .service.lifecycle import ServiceLifecycle
from .service.ipc import IPCProtocol, IPC_TYPE_REQUEST, IPC_TYPE_RESPONSE, IPC_TYPE_EVENT
from .service.telemetry import TelemetryClient, TELEMETRY_TYPE_SNAPSHOT

import socket as socket_module


# IPC constants
FRAME_HEADER_SIZE = 8


@dataclass
class ChunkInfo:
    """Chunk information for display."""

    id: int
    start_byte: int
    end_byte: int
    downloaded_bytes: int = 0
    status: str = "pending"
    retries: int = 0
    error: Optional[str] = None

    @property
    def size(self) -> int:
        return max(1, self.end_byte - self.start_byte)

    @property
    def progress(self) -> float:
        if self.size == 0:
            return 0.0
        return (self.downloaded_bytes / self.size) * 100.0


@dataclass
class DownloadInfo:
    """Download information for display."""

    id: int
    url: str
    output_path: str
    status: str
    downloaded_bytes: int
    total_bytes: Optional[int]
    error: Optional[str]
    progress: float
    created_at: float
    updated_at: float
    speed_bytes_per_sec: float = 0.0
    chunks: list[ChunkInfo] | None = None
    timestamp: float = 0.0

    def __post_init__(self):
        if self.chunks is None:
            self.chunks = []
        if self.timestamp == 0.0:
            self.timestamp = time.time()

    @property
    def filename(self) -> str:
        return Path(self.output_path).name

    @property
    def remaining_bytes(self) -> Optional[int]:
        if self.total_bytes is None:
            return None
        return max(0, self.total_bytes - self.downloaded_bytes)

    def get_status_color(self) -> str:
        """Get status color using semantic color mapping."""
        # Update colors to be more readable with high contrast
        # Per requirements: bright green for downloading, green for completed, 
        # yellow for paused, red for failed, etc.
        colors = {
            "completed": "green",
            "verified": "green",
            "downloading": "bright_green",  # Changed from cyan to bright_green
            "verifying": "blue",
            "paused": "yellow",
            "failed": "red",
            "cancelled": "grey70",  # Changed from yellow to grey
            "pending": "bright_blue",
            "queued": "magenta",
        }
        return colors.get(self.status, "bright_white")


class AsyncIPCClient:
    """Thread-safe IPC client with single-reader architecture."""

    def __init__(self, socket_path: Path):
        self.socket_path = socket_path
        self._socket: Optional[socket.socket] = None
        self._connected = False
        self._lock = threading.Lock()
        self._reader_thread: Optional[threading.Thread] = None
        self._shutdown = False
        # Thread-safe queues for single-reader dispatch
        self._response_queues: dict[str, queue.Queue] = {}
        self._event_queue: queue.Queue = queue.Queue()
        self._request_lock = threading.Lock()
        self._request_counter = 0

    def _generate_request_id(self) -> str:
        """Generate unique request ID with counter."""
        with self._request_lock:
            self._request_counter += 1
            return f"req-{self._request_counter}"

    def connect(self, timeout: float = 5.0) -> bool:
        """Connect to the service and start reader thread."""
        if not self.socket_path.exists():
            return False

        with self._lock:
            self._socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            self._socket.settimeout(timeout)

            try:
                self._socket.connect(str(self.socket_path))
                self._connected = True
                # Start the single reader thread
                self._shutdown = False
                self._reader_thread = threading.Thread(target=self._readerloop, daemon=True)
                self._reader_thread.start()
                return True
            except (ConnectionRefusedError, OSError, FileNotFoundError):
                self._connected = False
                return False

    def disconnect(self) -> None:
        """Stop the reader thread and close the socket."""
        self._shutdown = True
        if self._reader_thread:
            self._reader_thread.join(timeout=2.0)
        with self._lock:
            if self._socket:
                try:
                    self._socket.close()
                except OSError:
                    pass
                self._socket = None
            self._connected = False
        self._response_queues.clear()

    def is_connected(self) -> bool:
        return self._connected and self._socket is not None

    def _readerloop(self) -> None:
        """Single reader thread that reads all frames and dispatches them."""
        while not self._shutdown:
            with self._lock:
                if self._socket is None:
                    continue
                sock = self._socket

            try:
                # Read frame header
                header = self._read_exact(sock, FRAME_HEADER_SIZE, timeout=1.0)
                if header is None:
                    continue

                length = struct.unpack(">I", header[:4])[0]
                msg_type = struct.unpack("<I", header[4:8])[0]

                # Read payload
                payload = self._read_exact(sock, length, timeout=1.0)
                if payload is None:
                    continue

                if msg_type == IPC_TYPE_EVENT:
                    # Dispatch to event queue
                    try:
                        event = json.loads(payload.decode("utf-8"))
                        self._event_queue.put(event)
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        pass

                elif msg_type == IPC_TYPE_RESPONSE:
                    # Dispatch to request-specific queue
                    try:
                        response = json.loads(payload.decode("utf-8"))
                        request_id = response.get("id")
                        if request_id and request_id in self._response_queues:
                            self._response_queues[request_id].put(response)
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        pass

            except Exception:
                continue

    def _read_exact(self, sock: Optional[socket.socket], size: int, timeout: float = 5.0) -> Optional[bytes]:
        """Read exactly 'size' bytes from socket, handling partial reads."""
        if sock is None:
            return None

        data = b""
        sock.settimeout(timeout)
        while len(data) < size:
            try:
                chunk = sock.recv(size - len(data))
                if not chunk:
                    return None
                data += chunk
            except socket.timeout:
                return None if len(data) == 0 else None
            except OSError:
                return None
        return data

    def read_event(self, timeout: float = 1.0) -> Optional[dict]:
        """Read a single event frame from the queue (thread-safe)."""
        try:
            return self._event_queue.get(timeout=timeout)
        except queue.Empty:
            return None

    def send_request(self, method: str, params: dict, timeout: float = 30.0) -> tuple[Optional[dict], Optional[str]]:
        """Send a request and wait for response (thread-safe, single-reader)."""
        request_id = self._generate_request_id()

        # Create thread-safe response queue for this request
        response_queue = queue.Queue()
        self._response_queues[request_id] = response_queue

        try:
            with self._lock:
                if self._socket is None:
                    return None, "Not connected"

                # Build and send request frame
                request = {
                    "id": request_id,
                    "method": method,
                    "params": params,
                }
                payload = json.dumps(request).encode("utf-8")

                frame = (
                    struct.pack(">I", len(payload))
                    + struct.pack("<I", IPC_TYPE_REQUEST)
                    + payload
                )
                self._socket.sendall(frame)

            # Wait for response
            try:
                response = response_queue.get(timeout=timeout)
                # Extract result from response
                if isinstance(response, dict):
                    if "result" in response:
                        return response["result"], None
                    return response, None
                return response, None
            except queue.Empty:
                return None, "Request timeout"

        except (ConnectionRefusedError, OSError, socket.timeout) as e:
            return None, str(e)
        except Exception as e:
            return None, str(e)
        finally:
            # Clean up queue
            self._response_queues.pop(request_id, None)


# Telemetry message types
TELEMETRY_TYPE_SNAPSHOT = 1
TELEMETRY_FRAME_HEADER_SIZE = 8


class CommandParser:
    """Parses and dispatches dashboard commands."""

    def __init__(self, dashboard: "Dashboard"):
        self.dashboard = dashboard

    def parse(self, args: str) -> tuple[str, list[str]]:
        """Parse command string into command and arguments."""
        parts = args.strip().split(None, 1)
        if not parts:
            return "", []

        cmd = parts[0].lower()
        cmd_args = parts[1:] if len(parts) > 1 else []
        return cmd, cmd_args

    def execute(self, cmd: str, args: list[str]) -> bool:
        """Execute a parsed command. Returns True if command was handled."""
        handlers = {
            "download": self._cmd_download,
            "list": self._cmd_list,
            "info": self._cmd_info,
            "pause": self._cmd_pause,
            "resume": self._cmd_resume,
            "cancel": self._cmd_cancel,
            "retry": self._cmd_retry,
            "verify": self._cmd_verify,
            "flush": self._cmd_flush,
            "help": self._cmd_help,
            "clear": self._cmd_clear,
            "exit": self._cmd_exit,
            "quit": self._cmd_exit,
            "q": self._cmd_exit,
        }

        handler = handlers.get(cmd)
        if handler:
            return handler(args)

        if cmd:
            self.dashboard.print_output(f"[red]Unknown command: '{cmd}'[/]. Type 'help' for commands.")
        return True

    def _cmd_download(self, args: list[str]) -> bool:
        """Handle download command: download <URL> [-o OUTPUT] [-i FILE]"""
        if not args:
            self.dashboard.print_output("[red]Error: No URL provided.[/]")
            self.dashboard.print_output("Usage: download <URL> [-o OUTPUT] [-i URL_FILE]")
            return True

        url = args[0]
        output = None
        input_file = None

        remaining = args[1:]
        i = 0
        while i < len(remaining):
            if remaining[i] in ("-o", "--output") and i + 1 < len(remaining):
                output = Path(remaining[i + 1])
                i += 2
            elif remaining[i] in ("-i", "--input-file") and i + 1 < len(remaining):
                input_file = Path(remaining[i + 1])
                i += 2
            else:
                i += 1

        self.dashboard._handle_download(url, str(output) if output else None, str(input_file) if input_file else None)
        return True

    def _cmd_list(self, args: list[str]) -> bool:
        """Handle list command: list"""
        self.dashboard._handle_list()
        return True

    def _cmd_info(self, args: list[str]) -> bool:
        """Handle info command: info <ID>"""
        if not args:
            self.dashboard.print_output("[red]Error: No download ID provided.[/]")
            self.dashboard.print_output("Usage: info <ID>")
            return True

        try:
            download_id = int(args[0])
        except ValueError:
            self.dashboard.print_output(f"[red]Error: Invalid download ID '{args[0]}'[/]")
            return True

        self.dashboard._handle_info(download_id)
        return True

    def _cmd_pause(self, args: list[str]) -> bool:
        """Handle pause command: pause <ID>"""
        if not args:
            download_id = self.dashboard._get_selected_id()
            if download_id is None:
                self.dashboard.print_output("[red]Error: No download ID provided and none selected[/]")
                return True
        else:
            try:
                download_id = int(args[0])
            except ValueError:
                self.dashboard.print_output(f"[red]Error: Invalid download ID '{args[0]}'[/]")
                return True

        self.dashboard._handle_pause(download_id)
        return True

    def _cmd_resume(self, args: list[str]) -> bool:
        """Handle resume command: resume <ID>"""
        if not args:
            download_id = self.dashboard._get_selected_id()
            if download_id is None:
                self.dashboard.print_output("[red]Error: No download ID provided and none selected[/]")
                return True
        else:
            try:
                download_id = int(args[0])
            except ValueError:
                self.dashboard.print_output(f"[red]Error: Invalid download ID '{args[0]}'[/]")
                return True

        self.dashboard._handle_resume(download_id)
        return True

    def _cmd_cancel(self, args: list[str]) -> bool:
        """Handle cancel command: cancel <ID>"""
        if not args:
            self.dashboard.print_output("[red]Error: No download ID provided.[/]")
            self.dashboard.print_output("Usage: cancel <ID>")
            return True

        try:
            download_id = int(args[0])
        except ValueError:
            self.dashboard.print_output(f"[red]Error: Invalid download ID '{args[0]}'[/]")
            return True

        self.dashboard._handle_cancel(download_id)
        return True

    def _cmd_retry(self, args: list[str]) -> bool:
        """Handle retry command: retry <ID>"""
        if not args:
            self.dashboard.print_output("[red]Error: No download ID provided.[/]")
            self.dashboard.print_output("Usage: retry <ID>")
            return True

        try:
            download_id = int(args[0])
        except ValueError:
            self.dashboard.print_output(f"[red]Error: Invalid download ID '{args[0]}'[/]")
            return True

        self.dashboard._handle_retry(download_id)
        return True

    def _cmd_verify(self, args: list[str]) -> bool:
        """Handle verify command: verify <ID>"""
        if not args:
            download_id = self.dashboard._get_selected_id()
            if download_id is None:
                self.dashboard.print_output("[red]Error: No download ID provided and none selected[/]")
                return True
        else:
            try:
                download_id = int(args[0])
            except ValueError:
                self.dashboard.print_output(f"[red]Error: Invalid download ID '{args[0]}'[/]")
                return True

        self.dashboard._handle_verify(download_id)
        return True

    def _cmd_flush(self, args: list[str]) -> bool:
        """Handle flush command: flush [-c] [-a]"""
        completed = "-c" in args or "--completed" in args
        delete_all = "-a" in args or "--all" in args

        self.dashboard._handle_flush(completed=completed, delete_all=delete_all)
        return True

    def _cmd_help(self, args: list[str]) -> bool:
        """Handle help command: help [COMMAND]"""
        command = args[0] if args else None
        self.dashboard._show_help(command)
        return True

    def _cmd_clear(self, args: list[str]) -> bool:
        """Handle clear command."""
        self.dashboard._command_output.clear()
        self.dashboard.print_output("[dim]Output cleared.[/]")
        return True

    def _cmd_exit(self, args: list[str]) -> bool:
        """Handle exit/quit command."""
        self.dashboard._should_exit = True
        self.dashboard.print_output("[yellow]Exiting dashboard...[/]")
        return True


class CommandHistory:
    """Manages command history with up/down navigation."""

    def __init__(self, max_size: int = 100):
        self.max_size = max_size
        self._entries: deque = deque(maxlen=max_size)
        self._current_pos: int = -1  # -1 means at the end (input mode)

    def add(self, cmd: str) -> None:
        """Add a command to history."""
        if cmd.strip():
            self._entries.append(cmd)
            self._current_pos = len(self._entries)

    def get_previous(self) -> Optional[str]:
        """Get the previous command from history (for up arrow)."""
        if not self._entries:
            return None
        if self._current_pos <= 0:
            return None
        self._current_pos -= 1
        return self._entries[self._current_pos] if self._current_pos >= 0 else None

    def get_next(self) -> Optional[str]:
        """Get the next command from history (for down arrow)."""
        if not self._entries:
            return None
        
        # If we're past the end, return empty string to clear input
        if self._current_pos >= len(self._entries) - 1:
            self._current_pos = len(self._entries)
            return None
        
        # If we're in navigation mode, go forward
        if self._current_pos > 0 and self._current_pos < len(self._entries) - 1:
            self._current_pos += 1
            return self._entries[self._current_pos]
        
        # If we're at position 0 after previous returned None, go back to end
        if self._current_pos == 0:
            return None
        
        # If _current_pos is -1, we're at the end (input mode)
        if self._current_pos < 0 or self._current_pos >= len(self._entries):
            self._current_pos = len(self._entries)
            return None
        
        return None

    def reset_position(self) -> None:
        """Reset navigation position to end."""
        self._current_pos = len(self._entries)


class CommandInput:
    """Handles command input with history and editing."""

    # Bracketed paste escape sequences
    PASTE_START = "\x1b[200~"
    PASTE_END = "\x1b[201~"

    def __init__(self, history: CommandHistory):
        self.history = history
        self._buffer = ""
        self._cursor_pos = 0
        self._in_paste_mode = False

    def insert(self, text: str) -> None:
        """Insert text at cursor position."""
        # Handle newline characters - they should submit the command
        if "\n" in text or "\r" in text:
            # Split by newlines and process each line
            lines = text.replace("\r\n", "\n").replace("\r", "\n").split("\n")
            for i, line in enumerate(lines):
                if i == 0:
                    # First line goes into buffer
                    before = self._buffer[:self._cursor_pos]
                    after = self._buffer[self._cursor_pos:]
                    self._buffer = before + line + after
                    self._cursor_pos += len(line)
                else:
                    # Subsequent lines start new commands (submit current, then start new)
                    # But for paste mode, we accumulate all content first
                    before = self._buffer[:self._cursor_pos]
                    after = self._buffer[self._cursor_pos:]
                    self._buffer = before + "\n" + line + after
                    self._cursor_pos += 1 + len(line)
        else:
            before = self._buffer[:self._cursor_pos]
            after = self._buffer[self._cursor_pos:]
            self._buffer = before + text + after
            self._cursor_pos += len(text)

    def delete_char_before(self) -> None:
        """Delete character before cursor."""
        if self._cursor_pos > 0:
            self._buffer = self._buffer[:self._cursor_pos - 1] + self._buffer[self._cursor_pos:]
            self._cursor_pos -= 1

    def delete_char_after(self) -> None:
        """Delete character after cursor."""
        if self._cursor_pos < len(self._buffer):
            self._buffer = self._buffer[:self._cursor_pos] + self._buffer[self._cursor_pos + 1:]

    def move_left(self) -> None:
        """Move cursor left."""
        if self._cursor_pos > 0:
            self._cursor_pos -= 1

    def move_right(self) -> None:
        """Move cursor right."""
        if self._cursor_pos < len(self._buffer):
            self._cursor_pos += 1

    def move_to_start(self) -> None:
        """Move cursor to start."""
        self._cursor_pos = 0

    def move_to_end(self) -> None:
        """Move cursor to end."""
        self._cursor_pos = len(self._buffer)

    def get_line(self) -> str:
        """Get current line content."""
        return self._buffer

    def clear(self) -> None:
        """Clear the input buffer."""
        self._buffer = ""
        self._cursor_pos = 0
        self._in_paste_mode = False

    def enter_paste_mode(self) -> None:
        """Enter bracketed paste mode."""
        self._in_paste_mode = True

    def exit_paste_mode(self) -> None:
        """Exit bracketed paste mode."""
        self._in_paste_mode = False

    @property
    def in_paste_mode(self) -> bool:
        """Check if currently in paste mode."""
        return self._in_paste_mode

    def submit(self) -> str:
        """Submit current line and clear buffer."""
        cmd = self._buffer.strip()
        self._buffer = ""
        self._cursor_pos = 0
        self._in_paste_mode = False
        if cmd.strip():
            self.history.add(cmd)
        self.history.reset_position()
        return cmd


@dataclass
class CommandResult:
    """Result from command execution."""
    success: bool
    output: str
    error: Optional[str] = None
    data: Optional[dict] = None


class CommandExecutor:
    """Asynchronously executes commands via IPC.
    
    This component is responsible for:
    - Receiving validated commands
    - Submitting requests through the IPC client
    - Processing responses
    - Publishing command results
    - Handling timeouts and disconnections
    """
    
    def __init__(self, ipc_client: AsyncIPCClient):
        self._ipc_client = ipc_client
        self._result_queue: "queue.Queue[CommandResult]" = queue.Queue()
        self._running = False
        self._thread: Optional[threading.Thread] = None
    
    def start(self) -> None:
        """Start the executor (no background thread needed for simple execution)."""
        self._running = True
    
    def stop(self) -> None:
        """Stop the executor."""
        self._running = False
    
    def submit_download(self, url: str, output: Optional[str] = None) -> CommandResult:
        """Submit a download command via IPC."""
        if not self._ipc_client or not self._ipc_client.is_connected():
            return CommandResult(False, "", "Not connected to service")
        
        try:
            params = {"url": url}
            if output:
                params["output_path"] = output
            
            response, error = self._ipc_client.send_request("ADD_DOWNLOAD", params)
            
            if response and "download_id" in response:
                dl_id = response["download_id"]
                return CommandResult(True, f"Added download #{dl_id} for {url}", data=response)
            else:
                return CommandResult(False, "", error or "Unknown error")
        except Exception as e:
            return CommandResult(False, "", str(e))
    
    def submit_command(self, method: str, params: dict) -> CommandResult:
        """Submit a generic command via IPC."""
        if not self._ipc_client or not self._ipc_client.is_connected():
            return CommandResult(False, "", "Not connected to service")
        
        try:
            response, error = self._ipc_client.send_request(method, params)
            return CommandResult(True, "", error, response)
        except Exception as e:
            return CommandResult(False, "", str(e))


class CommandInputController:
    """Handles command input I/O, clipboard, and paste detection.
    
    This component is responsible exclusively for:
    - Reading terminal input
    - Clipboard and bracketed-paste handling
    - Command-line editing
    - Command history
    - Command validation and parsing
    
    It does NOT perform dashboard rendering or wait for refreshes.
    """
    
    PASTE_START = "\x1b[200~"
    PASTE_END = "\x1b[201~"
    
    def __init__(self, history: CommandHistory):
        self.history = history
        self._input = CommandInput(history)
        self._buffer = ""
    
    @property
    def in_paste_mode(self) -> bool:
        return self._input.in_paste_mode
    
    def enter_paste_mode(self) -> None:
        self._input.enter_paste_mode()
    
    def exit_paste_mode(self) -> None:
        self._input.exit_paste_mode()
    
    def insert_text(self, text: str) -> None:
        """Insert text into the command buffer."""
        self._input.insert(text)
    
    def get_current_line(self) -> str:
        """Get current command line content."""
        return self._input.get_line()
    
    def clear(self) -> None:
        """Clear the input buffer."""
        self._input.clear()
    
    def backspace(self) -> None:
        """Delete character before cursor."""
        self._input.delete_char_before()
    
    def left(self) -> None:
        """Move cursor left."""
        self._input.move_left()
    
    def right(self) -> None:
        """Move cursor right."""
        self._input.move_right()
    
    def submit(self) -> str:
        """Submit current line and return the command."""
        return self._input.submit()
    
    def process_paste(self, content: str) -> tuple[bool, str]:
        """Process bracketed paste content.
        
        Returns (was_url, processed_content).
        """
        # Strip paste delimiters
        content = content.replace(self.PASTE_START, "")
        content = content.replace(self.PASTE_END, "")
        content = content.replace("\x1b", "")
        
        # Handle escape sequence prefixes
        for prefix in ["[200", "[201"]:
            while content.startswith(prefix):
                content = content[len(prefix):]
        
        # Strip whitespace
        content = content.strip()
        
        # Check if it's a single URL
        if content.startswith(("http://", "https://")):
            return True, content.split()[0]  # Just the URL, no options
        
        return False, content
    
    @staticmethod
    def is_url(text: str) -> bool:
        """Check if text looks like a URL."""
        text = text.strip()
        return text.startswith(("http://", "https://"))


class Dashboard:
    """Main CLI dashboard for Forge-DL."""

    def __init__(self, console: Console):
        self.console = console
        self._lifecycle: Optional[ServiceLifecycle] = None
        self._ipc_client: Optional[AsyncIPCClient] = None
        self._telemetry_client: Optional[TelemetryClient] = None
        self._socket_path: Optional[Path] = None
        self._telemetry_socket_path: Optional[Path] = None
        self.downloads: dict[int, DownloadInfo] = {}
        self._selected_id: Optional[int] = None
        self._shutdown = False
        self._update_lock = threading.Lock()
        self._telemetry_connected = False
        self._should_exit = False

        # Command system
        self._command_history = CommandHistory()
        self._command_input = CommandInput(self._command_history)
        self._command_parser = CommandParser(self)

        # Output buffer for command results
        self._command_output: deque = deque(maxlen=50)

        # Key state tracking
        self._key_buffer = ""

    def _get_socket_path(self) -> Path:
        """Get the IPC socket path."""
        if self._socket_path is None:
            lifecycle = self._get_lifecycle()
            self._socket_path = lifecycle.get_socket_path()
        return self._socket_path

    def _get_telemetry_socket_path(self) -> Path:
        """Get the telemetry socket path."""
        if self._telemetry_socket_path is None:
            lifecycle = self._get_lifecycle()
            self._telemetry_socket_path = lifecycle.get_telemetry_socket_path()
        return self._telemetry_socket_path

    def _get_lifecycle(self) -> ServiceLifecycle:
        """Get or create the service lifecycle manager."""
        if self._lifecycle is None:
            self._lifecycle = ServiceLifecycle()
        return self._lifecycle

    def _ensure_service(self) -> bool:
        """Ensure the background service is running."""
        lifecycle = self._get_lifecycle()

        if not lifecycle.is_service_running():
            self.console.print("[cyan]Starting background service...[/]")
            success, error = lifecycle.start_detached_service()
            if not success:
                self.console.print(f"[red]Error:[/] {error}")
                return False

        return True

    def _connect_client(self) -> bool:
        """Connect the IPC client to the service."""
        socket_path = self._get_socket_path()
        self._ipc_client = AsyncIPCClient(socket_path)

        if not self._ipc_client.connect():
            return False

        return True

    def _connect_telemetry(self) -> bool:
        """Connect the telemetry client to the dedicated telemetry socket."""
        telemetry_path = self._get_telemetry_socket_path()
        self._telemetry_client = TelemetryClient(telemetry_path)

        if not self._telemetry_client.connect():
            self._telemetry_connected = False
            return False

        self._telemetry_connected = True
        return True

    def print_output(self, text: str) -> None:
        """Print output to command output buffer."""
        timestamp = datetime.now().strftime("%H:%M:%S")
        self._command_output.append(f"[{timestamp}] {text}")

    def _get_selected_id(self) -> Optional[int]:
        """Get the currently selected download ID."""
        with self._update_lock:
            if self.downloads:
                return self._selected_id
        return None

    def _handle_download(self, url: str, output: Optional[str] = None, input_file: Optional[str] = None) -> None:
        """Handle download command."""
        if input_file:
            try:
                from .cli import read_url_file
                urls = read_url_file(Path(input_file))
                for u in urls:
                    self._submit_download(u, output)
            except Exception as e:
                self.print_output(f"[red]Error reading URL file:[/] {e}")
            return

        self._submit_download(url, output)

    def _submit_download(self, url: str, output: Optional[str] = None) -> None:
        """Submit a download via IPC."""
        if not self._ipc_client or not self._ipc_client.is_connected():
            if not self._connect_client():
                self.print_output("[red]Error:[/] Could not connect to service")
                return

        try:
            params = {"url": url}
            if output:
                params["output_path"] = output

            response, error = self._ipc_client.send_request("ADD_DOWNLOAD", params)

            if response and "download_id" in response:
                dl_id = response["download_id"]
                status = response.get("status", "pending")
                self.print_output(f"[green]Added download #{dl_id} for {url}[/]")
                self._load_downloads()
            else:
                self.print_output(f"[red]Error:[/] {error or 'Unknown error'}")

        except Exception as e:
            self.print_output(f"[red]Error:[/] {e}")

    def _handle_list(self) -> None:
        """Handle list command."""
        try:
            response, error = self._ipc_client.send_request("LIST_DOWNLOADS", {})
            if response and "downloads" in response:
                downloads = response["downloads"]
                if not downloads:
                    self.print_output("[cyan]No downloads found.[/]")
                else:
                    self.print_output("[bold]Downloads:[/]")
                    for dl in downloads:
                        status = dl.get("status", "unknown")
                        dl_id = dl.get("id", "?")
                        filename = Path(dl.get("output_path", "")).name
                        downloaded = dl.get("downloaded_bytes", 0)
                        total = dl.get("total_bytes", "unknown")
                        self.print_output(f"  #{dl_id}: {filename:<30} [{status:<12}] {downloaded}/{total} bytes")
            else:
                self.print_output("[yellow]No downloads found.[/]")
        except Exception as e:
            self.print_output(f"[red]Error listing downloads:[/] {e}")

    def _handle_info(self, download_id: int) -> None:
        """Handle info command."""
        try:
            response, error = self._ipc_client.send_request(
                "GET_DOWNLOAD", {"download_id": download_id}
            )
            if response and "download" in response:
                dl = response["download"]
                self.print_output(f"[bold]Download #{download_id}:[/]")
                self.print_output(f"  URL: {dl.get('url', 'N/A')}")
                self.print_output(f"  Destination: {dl.get('output_path', 'N/A')}")
                self.print_output(f"  Status: {dl.get('status', 'N/A')}")
                self.print_output(f"  Downloaded: {dl.get('downloaded_bytes', 0):,} bytes")
                total = dl.get('total_bytes')
                if total:
                    self.print_output(f"  Total: {total:,} bytes")
                error_msg = dl.get('error')
                if error_msg:
                    self.print_output(f"  Error: {error_msg}")
                verified = dl.get('verified')
                if verified:
                    sha256 = dl.get('sha256')
                    self.print_output(f"  Verified: {sha256 or 'SHA-256 available'}")
            else:
                self.print_output(f"[red]Download #{download_id} not found.[/]")
        except Exception as e:
            self.print_output(f"[red]Error getting download info:[/] {e}")

    def _handle_pause(self, download_id: int) -> None:
        """Handle pause command."""
        try:
            response, error = self._ipc_client.send_request(
                "PAUSE_DOWNLOAD", {"download_id": download_id}
            )
            if response and response.get("status") == "paused":
                self.print_output(f"[green]Paused download #{download_id}[/]")
            else:
                err_msg = error or (response.get("error", {}).get("message") if response else "Unknown error")
                self.print_output(f"[red]Error pausing download #[download_id]:[/] {err_msg}")
        except Exception as e:
            self.print_output(f"[red]Error:[/] {e}")

    def _handle_resume(self, download_id: int) -> None:
        """Handle resume command."""
        try:
            response, error = self._ipc_client.send_request(
                "RESUME_DOWNLOAD", {"download_id": download_id}
            )
            if response and response.get("status") == "resumed":
                self.print_output(f"[green]Resumed download #{download_id}[/]")
            else:
                err_msg = error or (response.get("error", {}).get("message") if response else "Unknown error")
                self.print_output(f"[red]Error resuming download #[download_id]:[/] {err_msg}")
        except Exception as e:
            self.print_output(f"[red]Error:[/] {e}")

    def _handle_cancel(self, download_id: int) -> None:
        """Handle cancel command."""
        try:
            response, error = self._ipc_client.send_request(
                "CANCEL_DOWNLOAD", {"download_id": download_id}
            )
            if response and response.get("status") == "cancelled":
                self.print_output(f"[green]Cancelled download #{download_id}[/]")
            else:
                err_msg = error or (response.get("error", {}).get("message") if response else "Unknown error")
                self.print_output(f"[red]Error cancelling download #[download_id]:[/] {err_msg}")
        except Exception as e:
            self.print_output(f"[red]Error:[/] {e}")

    def _handle_retry(self, download_id: int) -> None:
        """Handle retry command."""
        try:
            response, error = self._ipc_client.send_request(
                "RETRY_DOWNLOAD", {"download_id": download_id}
            )
            if response and response.get("status") == "scheduled":
                self.print_output(f"[green]Scheduled retry for download #{download_id}[/]")
            else:
                err_msg = error or (response.get("error", {}).get("message") if response else "Unknown error")
                self.print_output(f"[red]Error retrying download #[download_id]:[/] {err_msg}")
        except Exception as e:
            self.print_output(f"[red]Error:[/] {e}")

    def _handle_verify(self, download_id: int) -> None:
        """Handle verify command."""
        try:
            response, error = self._ipc_client.send_request(
                "VERIFY_DOWNLOAD", {"download_id": download_id}
            )
            if response and response.get("verified"):
                sha256 = response.get("sha256", "unknown")
                self.print_output(f"[green]Verified download #{download_id}: SHA-256={sha256}[/]")
            elif response and response.get("verified") is False:
                self.print_output(f"[red]Verification failed for download #{download_id}[/]")
            else:
                err_msg = error or "Verification in progress or failed"
                self.print_output(f"[yellow]Verify #[download_id]:[/] {err_msg}")
        except Exception as e:
            self.print_output(f"[red]Error:[/] {e}")

    def _handle_flush(self, completed: bool = False, delete_all: bool = False) -> None:
        """Handle flush command."""
        try:
            params = {}
            if completed:
                params["completed"] = True
            if delete_all:
                params["delete_all"] = True

            # First list downloads to confirm
            response, error = self._ipc_client.send_request("LIST_DOWNLOADS", {})
            if response:
                downloads = response.get("downloads", [])
                if delete_all:
                    self.print_output(f"[yellow]Would delete {len(downloads)} download record(s)[/]")
                else:
                    completed_downloads = [d for d in downloads if d.get("status") == "completed"]
                    self.print_output(f"[yellow]Would delete {len(completed_downloads)} completed download record(s)[/]")
            else:
                self.print_output("[red]Could not list downloads for confirmation[/]")
        except Exception as e:
            self.print_output(f"[red]Error:[/] {e}")

    def _show_help(self, command: Optional[str] = None) -> None:
        """Show help for commands."""
        help_text = """
[bold]Forge-DL Dashboard Commands:[/]

[bold]General:[/]
  help [cmd]        Show this help or command-specific help
  list              List all downloads with status
  info <ID>         Show detailed info for download ID

[bold]Download Management:[/]
  download <URL>    Add a new download (add -o for output path)
  pause <ID>        Pause a download (ID from list or current selection)
  resume <ID>       Resume a paused download
  cancel <ID>       Cancel a download
  retry <ID>        Retry a failed/cancelled download
  verify <ID>       Verify a completed download

[bold]Administration:[/]
  flush [-c|-a]     Delete download records from database
                    -c, --completed   Only delete completed downloads
                    -a, --all         Delete all records

[bold]Navigation:[/]
  Tab               Complete command/URL
  Up/Down           Navigate command history
  Left/Right        Move cursor in command line
  Backspace         Delete character before cursor
  Ctrl+L            Clear command output panel
  Ctrl+C            Exit dashboard

[bold]Examples:[/]
  download https://example.com/file.zip
  download https://example.com/large.zip -o ./file.zip
  pause 1
  resume 1
  info 1
"""

        if command:
            cmd_handlers = {
                "download": "[bold]download URL[/] - Download a file\n\nAdd a URL to download. Can also specify output path with -o.",
                "list": "[bold]list[/] - List downloads\n\nShow all downloads with their status.",
                "info": "[bold]info ID[/] - Show download info\n\nDisplay detailed information about a specific download.",
                "pause": "[bold]pause ID[/] - Pause a download\n\nPause an active download.",
                "resume": "[bold]resume ID[/] - Resume a download\n\nResume a paused download.",
                "cancel": "[bold]cancel ID[/] - Cancel a download\n\nCancel a download.",
                "retry": "[bold]retry ID[/] - Retry a download\n\nRetry a failed or cancelled download.",
                "verify": "[bold]verify ID[/] - Verify a download\n\nVerify a completed download's integrity.",
                "flush": "[bold]flush[/] - Clean records\n\nDelete download records from database.",
            }
            self.print_output(cmd_handlers.get(command, help_text))
        else:
            self.print_output(help_text)

    def _parse_downloads(self, downloads_data: list[dict]) -> None:
        """Parse download data from IPC response (backward-compatible method)."""
        # Build new downloads dict first
        new_downloads: dict[int, DownloadInfo] = {}

        for dl_data in downloads_data:
            download_id = dl_data.get("id", 0)

            chunks = []
            for chunk_data in dl_data.get("chunks", []):
                chunks.append(ChunkInfo(
                    id=chunk_data.get("id", 0),
                    start_byte=chunk_data.get("start_byte", 0),
                    end_byte=chunk_data.get("end_byte", 0),
                    downloaded_bytes=chunk_data.get("downloaded_bytes", 0),
                    status=chunk_data.get("status", "pending"),
                    retries=chunk_data.get("retries", 0),
                    error=chunk_data.get("error"),
                ))

            new_downloads[download_id] = DownloadInfo(
                id=download_id,
                url=dl_data.get("url", ""),
                output_path=dl_data.get("output_path", ""),
                status=dl_data.get("status", "pending"),
                downloaded_bytes=dl_data.get("downloaded_bytes", 0),
                total_bytes=dl_data.get("total_bytes"),
                error=dl_data.get("error"),
                progress=dl_data.get("progress", 0.0),
                created_at=dl_data.get("created_at", time.time()),
                updated_at=dl_data.get("updated_at", time.time()),
                chunks=chunks,
            )

        # Atomic replacement
        with self._update_lock:
            self.downloads = new_downloads

    def _handle_event(self, event: dict) -> None:
        """Handle an incoming IPC event (backward-compatible method)."""
        event_type = event.get("event")
        data = event.get("data", {})

        # INITIAL_SYNC is authoritative - replaces all state atomically
        if event_type == "INITIAL_SYNC":
            downloads = data.get("downloads", [])
            if downloads:
                self._parse_downloads(downloads)
            else:
                with self._update_lock:
                    self.downloads = {}
            return

        if event_type == "DOWNLOAD_PROGRESS":
            download_id = data.get("download_id")
            if download_id:
                with self._update_lock:
                    if download_id in self.downloads:
                        dl = self.downloads[download_id]
                        dl.downloaded_bytes = data.get("downloaded_bytes", dl.downloaded_bytes)
                        dl.status = data.get("status", dl.status)
                        dl.progress = data.get("progress", dl.progress)
                        dl.speed_bytes_per_sec = data.get("speed_bytes_per_sec", 0.0)
                        dl.updated_at = data.get("updated_at", dl.updated_at)

        elif event_type == "DOWNLOAD_COMPLETE":
            download_id = data.get("download_id")
            if download_id:
                with self._update_lock:
                    if download_id in self.downloads:
                        dl = self.downloads[download_id]
                        dl.status = "completed"
                        dl.progress = 100.0

        elif event_type == "DOWNLOAD_ERROR":
            download_id = data.get("download_id")
            if download_id:
                with self._update_lock:
                    if download_id in self.downloads:
                        dl = self.downloads[download_id]
                        dl.status = "failed"
                        dl.error = data.get("error", "Unknown error")

        elif event_type == "DOWNLOAD_PAUSED":
            download_id = data.get("download_id")
            if download_id:
                with self._update_lock:
                    if download_id in self.downloads:
                        self.downloads[download_id].status = "paused"

    def _read_telemetry_snapshot(self) -> None:
        """Read a telemetry snapshot from the dedicated telemetry socket."""
        if self._telemetry_client is None or not self._telemetry_connected:
            return

        snapshot = self._telemetry_client.read_snapshot(timeout=0.5)
        if snapshot:
            downloads_data = snapshot.get("downloads", [])
            if downloads_data:
                self._parse_telemetry_snapshot(downloads_data)

    def _parse_telemetry_snapshot(self, downloads_data: list[dict]) -> None:
        """Parse download data from telemetry snapshot."""
        new_downloads: dict[int, DownloadInfo] = {}

        for dl_data in downloads_data:
            download_id = dl_data.get("id", 0)

            chunks = []
            for chunk_data in dl_data.get("chunks", []):
                chunks.append(ChunkInfo(
                    id=chunk_data.get("id", 0),
                    start_byte=chunk_data.get("start_byte", 0),
                    end_byte=chunk_data.get("end_byte", 0),
                    downloaded_bytes=chunk_data.get("downloaded_bytes", 0),
                    status=chunk_data.get("status", "pending"),
                    retries=chunk_data.get("retries", 0),
                    error=chunk_data.get("error"),
                ))

            speed_bps = dl_data.get("speed_bytes_per_sec", 0.0)

            new_downloads[download_id] = DownloadInfo(
                id=download_id,
                url=dl_data.get("url", ""),
                output_path=dl_data.get("output_path", ""),
                status=dl_data.get("status", "pending"),
                downloaded_bytes=dl_data.get("downloaded_bytes", 0),
                total_bytes=dl_data.get("total_bytes"),
                error=dl_data.get("error"),
                progress=dl_data.get("progress", 0.0),
                created_at=dl_data.get("timestamp", time.time()),
                updated_at=dl_data.get("timestamp", time.time()),
                chunks=chunks,
                speed_bytes_per_sec=speed_bps,
            )

        with self._update_lock:
            self.downloads = new_downloads

    def _load_downloads_from_db(self) -> None:
        """Load downloads from the database as fallback."""
        from .cli import get_database_path
        db_path = get_database_path()

        if not db_path.exists():
            return

        db = DownloadDatabase(db_path)
        try:
            db.connect()
            downloads = db.list_downloads()

            new_downloads: dict[int, DownloadInfo] = {}
            for dl in downloads:
                chunks = []
                for chunk in dl.chunks:
                    chunks.append(ChunkInfo(
                        id=chunk.id,
                        start_byte=chunk.start_byte,
                        end_byte=chunk.end_byte,
                        downloaded_bytes=chunk.downloaded_bytes,
                        status=chunk.status.value,
                        retries=chunk.retries,
                        error=chunk.error,
                    ))

                new_downloads[dl.id] = DownloadInfo(
                    id=dl.id,
                    url=dl.url,
                    output_path=str(dl.output_path),
                    status=dl.status.value,
                    downloaded_bytes=dl.downloaded_bytes,
                    total_bytes=dl.total_bytes,
                    error=dl.error,
                    progress=dl.progress,
                    created_at=dl.created_at,
                    updated_at=dl.updated_at,
                    chunks=chunks,
                    speed_bytes_per_sec=dl.downloaded_bytes / max(1, time.time() - dl.updated_at) if dl.updated_at else 0.0,
                )

            with self._update_lock:
                self.downloads = new_downloads

        except Exception:
            pass
        finally:
            db.close()

    def _load_downloads(self) -> None:
        """Load downloads from the service via IPC or telemetry."""
        # Try telemetry first for live updates
        if self._telemetry_connected:
            self._read_telemetry_snapshot()
            return

        # Fallback to IPC
        if not self._ipc_client or not self._ipc_client.is_connected():
            if not self._connect_client():
                self._load_downloads_from_db()
                return

        try:
            response, error = self._ipc_client.send_request("LIST_DOWNLOADS", {})
            if response and "downloads" in response:
                self._parse_telemetry_snapshot(response["downloads"])
        except Exception:
            self._load_downloads_from_db()

    def _format_bytes(self, size: int) -> str:
        """Format bytes to human readable string."""
        for unit in ["B", "KB", "MB", "GB", "TB"]:
            if abs(size) < 1024.0:
                return f"{size:.1f} {unit}"
            size /= 1024.0
        return f"{size:.1f} PB"

    def _calculate_eta(self, download: DownloadInfo) -> str:
        """Calculate ETA for a download."""
        if download.total_bytes is None or download.total_bytes == 0:
            return "N/A"

        remaining = download.total_bytes - download.downloaded_bytes
        if remaining <= 0:
            return "Complete"

        if download.speed_bytes_per_sec <= 0:
            return "Unknown"

        eta_seconds = remaining / download.speed_bytes_per_sec

        if eta_seconds < 60:
            return f"{int(eta_seconds)}s"
        elif eta_seconds < 3600:
            minutes = int(eta_seconds // 60)
            seconds = int(eta_seconds % 60)
            return f"{minutes}m {seconds}s"
        else:
            hours = int(eta_seconds // 3600)
            minutes = int((eta_seconds % 3600) // 60)
            return f"{hours}h {minutes}m"

    def _calculate_global_speed(self) -> float:
        """Calculate aggregate download speed."""
        return sum(d.speed_bytes_per_sec for d in self.downloads.values())

    def _render_header(self) -> Panel:
        """Render the dashboard header."""
        lifecycle = self._get_lifecycle()
        is_running = lifecycle.is_service_running()

        with self._update_lock:
            active = sum(1 for d in self.downloads.values() if d.status in ("downloading", "verifying"))
            completed = sum(1 for d in self.downloads.values() if d.status == "completed")
            paused = sum(1 for d in self.downloads.values() if d.status == "paused")
            failed = sum(1 for d in self.downloads.values() if d.status == "failed")
            queued = sum(1 for d in self.downloads.values() if d.status in ("pending", "queued"))

        total_speed = sum(d.speed_bytes_per_sec for d in self.downloads.values() if d.status in ("downloading", "verifying"))

        content = f"""[bold bright_cyan]Forge-DL - CLI Dashboard[/]

[dim]Service:[/] {is_running and '[green]● RUNNING[/]' or '[red]○ STOPPED[/]'}

[bold]Downloads:[/] 
[dim]  Active:[/] {active}  [dim]|[/]  [dim]Completed:[/] {completed}  [dim]|[/]  [dim]Paused:[/] {paused}  [dim]|[/]  [dim]Failed:[/] {failed}  [dim]|[/]  [dim]Queued:[/] {queued}
[bold]Speed:[/] {self._format_bytes(int(total_speed))}/s"""
        return Panel(content, box=box.ROUNDED, style="on black")

    def _render_table(self) -> Table:
        """Render the downloads table."""
        table = Table(
            show_header=True,
            header_style="bold bright_cyan",  # Changed from cyan to bright_cyan
            box=box.SIMPLE_HEAVY,
        )
        table.add_column("ID", width=6, justify="right")
        table.add_column("Status", width=12)
        table.add_column("File", width=20, overflow="ellipsis")
        table.add_column("Progress", width=12)
        table.add_column("Bytes", width=15)
        table.add_column("Speed", width=12)
        table.add_column("ETA", width=12)

        with self._update_lock:
            downloads = list(self.downloads.values())

        for dl in sorted(downloads, key=lambda d: d.id):
            # Use semantic style from theme module
            status_style_obj = get_status_style(dl.status)
            
            # Progress bar with better visibility
            bar_chars = int(dl.progress / 5)
            
            # Build progress bar with appropriate colors
            if dl.status == "completed":
                bar = f"[green]{'█' * bar_chars}[/][grey15]{'░' * (20 - bar_chars)}[/]"
            elif dl.status == "paused":
                bar = f"[yellow]{'█' * bar_chars}[/][grey15]{'░' * (20 - bar_chars)}[/]"
            elif dl.status == "failed":
                bar = f"[bright_red]{'█' * bar_chars}[/][grey15]{'░' * (20 - bar_chars)}[/]"  # Per requirements: bright red
            elif dl.status == "downloading":
                bar = f"[bright_green]{'█' * bar_chars}[/][grey15]{'░' * (20 - bar_chars)}[/]"
            elif dl.status == "cancelled":
                bar = f"[grey70]{'█' * bar_chars}[/][grey15]{'░' * (20 - bar_chars)}[/]"
            else:
                bar = f"[bright_blue]{'█' * bar_chars}[/][grey15]{'░' * (20 - bar_chars)}[/]"

            speed_str = f"{self._format_bytes(int(dl.speed_bytes_per_sec))}/s" if dl.speed_bytes_per_sec > 0 else "N/A"

            size_str = f"{self._format_bytes(dl.downloaded_bytes)}"
            if dl.total_bytes:
                size_str += f"/{self._format_bytes(dl.total_bytes)}"

            filename = dl.filename[:18] if len(dl.filename) > 18 else dl.filename
            if len(dl.filename) > 18:
                filename = dl.filename[:15] + "..."

            if dl.id == self._selected_id:
                status_text = Text(dl.status, style=status_style_obj + Style(bold=True))
            else:
                status_text = Text(dl.status, style=status_style_obj)

            table.add_row(
                str(dl.id),
                status_text,
                filename,
                f"[{bar}]",
                size_str,
                f"[bright_cyan]{speed_str}[/]",  # Bright cyan for speed
                f"[bright_yellow]{self._calculate_eta(dl)}[/]",  # Bright yellow for ETA
            )

        return table

    def _render_details(self) -> Panel:
        """Render selected download details."""
        with self._update_lock:
            downloads = list(self.downloads.values())

        if not downloads or self._selected_id is None:
            return Panel(
                "[dim]Select a download to view details[/]",
                box=box.SIMPLE_HEAVY,
                title="[bold]Download Details[/]",
                style="on black",
            )

        dl = None
        for d in downloads:
            if d.id == self._selected_id:
                dl = d
                break

        if dl is None:
            return Panel(
                "[dim]Select a download to view details[/]",
                box=box.SIMPLE_HEAVY,
                title="[bold]Download Details[/]",
                style="on black",
            )

        lines = [f"[bold]ID:[/] {dl.id}"]
        lines.append(f"[bold]URL:[/] {dl.url[:60]}{'...' if len(dl.url) > 60 else ''}")
        lines.append(f"[bold]Destination:[/] {dl.output_path}")
        lines.append(f"[bold]Status:[/] {dl.status}")

        progress_percent = dl.progress
        if dl.total_bytes:
            lines.append(f"[bold]Progress:[/] {progress_percent:.1f}% ({self._format_bytes(dl.downloaded_bytes)}/{self._format_bytes(dl.total_bytes)})")
        else:
            lines.append(f"[bold]Progress:[/] {progress_percent:.1f}% ({self._format_bytes(dl.downloaded_bytes)}/Unknown)")

        if dl.speed_bytes_per_sec > 0:
            lines.append(f"[bold]Speed:[/] {self._format_bytes(dl.speed_bytes_per_sec)}/s")
            eta = self._calculate_eta(dl)
            lines.append(f"[bold]ETA:[/] {eta}")
        else:
            lines.append("[bold]Speed:[/] N/A")
            lines.append("[bold]ETA:[/] Unknown")

        if dl.chunks:
            total_chunks = len(dl.chunks)
            completed_chunks = sum(1 for c in dl.chunks if c.status == "completed")
            downloading_chunks = sum(1 for c in dl.chunks if c.status == "downloading")
            failed_chunks = sum(1 for c in dl.chunks if c.status == "failed")

            lines.append("")
            lines.append(f"[bold]Chunks:[/] {completed_chunks}/{total_chunks} completed")
            if downloading_chunks > 0:
                lines.append(f"[bold]Active Chunks:[/] {downloading_chunks}")
            if failed_chunks > 0:
                lines.append(f"[bold]Failed Chunks:[/] {failed_chunks}")

        if dl.error:
            lines.append("")
            lines.append(f"[bold]Error:[/] {dl.error[:80]}")

        content = "\n".join(lines)
        return Panel(
            content,
            box=box.SIMPLE_HEAVY,
            title="[bold]Download Details[/]",
            style="on black",
        )

    def _render_command_input(self) -> Panel:
        """Render the command input panel."""
        prompt = "forgedl"

        if self._command_input._cursor_pos < len(self._command_input._buffer):
            # Editing mode - show cursor
            line = self._command_input._buffer
            cursor_pos = self._command_input._cursor_pos
        else:
            # Command mode
            line = self._command_input._buffer

        if self._command_input.history._current_pos >= 0:
            # History navigation mode
            history_entry = self._command_input.history._entries[self._command_input.history._current_pos] if self._command_input.history._current_pos < len(self._command_input.history._entries) else ""
            if history_entry:
                line = history_entry

        input_text = f"[bright_green bold]{prompt}[/]>[bright_white] {line}[/]"

        output_lines = list(self._command_output)[-10:]
        output_text = "\\n".join(output_lines) if output_lines else ""

        full_text = f"{input_text}\\n[dim]{output_text}[/]" if output_text else input_text

        return Panel(
            full_text,
            box=box.ROUNDED,
            title="[bold bright_cyan]Command:[/]",
            style="on black",
        )

    def _render(self) -> Layout:
        """Render the complete dashboard using Rich Layout."""
        layout = Layout(name="root")

        layout.split(
            Layout(name="header", size=6),
            Layout(name="body", ratio=1),
            Layout(name="footer", size=8),
        )

        layout["body"].split(
            Layout(name="table", ratio=2),
            Layout(name="details", ratio=1),
        )

        layout["header"].update(self._render_header())
        layout["table"].update(self._render_table())
        layout["details"].update(self._render_details())
        layout["footer"].update(self._render_command_input())

        return layout

    def _poll_events(self) -> None:
        """Poll for events from the telemetry connection."""
        # Telemetry provides live updates directly
        if self._telemetry_connected and self._telemetry_client:
            try:
                snapshot = self._telemetry_client.read_snapshot(timeout=0.001)
                if snapshot:
                    self._parse_telemetry_snapshot(snapshot.get("downloads", []))
            except Exception:
                pass

        # Also check IPC for events
        if self._ipc_client and self._ipc_client.is_connected():
            try:
                event = self._ipc_client.read_event(timeout=0.001)
                if event:
                    event_type = event.get("event")
                    data = event.get("data", {})

                    if event_type == "INITIAL_SYNC":
                        downloads = data.get("downloads", [])
                        if downloads:
                            self._parse_telemetry_snapshot(downloads)
                        else:
                            with self._update_lock:
                                self.downloads = {}
                    elif event_type == "DOWNLOAD_PROGRESS":
                        download_id = data.get("download_id")
                        if download_id:
                            with self._update_lock:
                                if download_id in self.downloads:
                                    dl = self.downloads[download_id]
                                    dl.downloaded_bytes = data.get("downloaded_bytes", dl.downloaded_bytes)
                                    dl.status = data.get("status", dl.status)
                                    dl.progress = data.get("progress", dl.progress)
                                    dl.speed_bytes_per_sec = data.get("speed_bytes_per_sec", 0.0)
                                    dl.updated_at = data.get("updated_at", dl.updated_at)
            except Exception:
                pass

    def _process_key(self, ch: str) -> None:
        """Process a single key press or sequence of characters."""
        # Handle bracketed paste mode
        # ESC [ 200 ~ starts paste mode, ESC [ 201 ~ ends it
        if ch == "\x1b":
            # Read next characters to determine escape sequence
            try:
                # Read with a small timeout to avoid blocking
                import termios
                fd = sys.stdin.fileno()
                old_settings = termios.tcgetattr(fd)
                try:
                    # Set non-blocking with timeout
                    import select
                    # Wait for characters with 0.05s timeout
                    ready, _, _ = select.select([sys.stdin], [], [], 0.05)
                    if ready:
                        next_chars = sys.stdin.read(3)  # Read up to 3 more chars
                        sequence = next_chars
                    else:
                        # No more data, just an escape
                        return
                finally:
                    termios.tcsetattr(fd, termios.TCSADRAIN, old_settings)

                # Check for paste sequences
                # ESC [ 200 ~ = paste start
                if sequence == "[200~":
                    self._command_input.enter_paste_mode()
                    return
                # ESC [ 201 ~ = paste end
                elif sequence == "[201~":
                    self._command_input.exit_paste_mode()
                    cmd = self._command_input.submit()
                    if cmd:
                        threading.Thread(target=self._execute_command, args=(cmd,), daemon=True).start()
                    return
                elif sequence == "[A":  # Up arrow
                    cmd = self._command_input.history.get_previous()
                    if cmd:
                        self._command_input.clear()
                        self._command_input.insert(cmd)
                elif sequence == "[B":  # Down arrow
                    cmd = self._command_input.history.get_next()
                    if cmd:
                        self._command_input.clear()
                        self._command_input.insert(cmd)
                    elif not self._command_input._buffer:
                        # If at end of history, clear the buffer
                        pass
                elif sequence == "[D":  # Left arrow
                    self._command_input.move_left()
                elif sequence == "[C":  # Right arrow
                    self._command_input.move_right()
            except Exception:
                pass
            return

        if ch == "\x03":  # Ctrl+C
            self._should_exit = True
        elif ch == "\x7f":  # Backspace (DEL)
            self._command_input.delete_char_before()
        elif ch in ("\x15", "\x08"):  # Ctrl+U or Backspace
            self._command_input.clear()
        elif ch == "\n" or ch == "\r":  # Enter
            cmd = self._command_input.submit()
            if cmd:
                threading.Thread(target=self._execute_command, args=(cmd,), daemon=True).start()
        elif ch == "\t":  # Tab - could implement completion
            pass
        elif ch == "\x0c":  # Ctrl+L - clear screen equivalent
            self._command_output.clear()
        else:
            # Regular printable character
            if ch.isprintable() or ch == "\t":
                self._command_input.insert(ch)
    
    def _handle_input_content(self, content: str) -> None:
        """Process input content, handling both regular input and paste."""
        # Handle empty content
        if not content or not content.strip():
            return
        
        # Check for bracketed paste mode
        # ESC [ 200 ~ = paste start, ESC [ 201 ~ = paste end
        if CommandInput.PASTE_START in content or "\x1b[200" in content:
            self._process_paste_content(content)
            return
        
        # Check if single line looks like a URL
        lines = content.strip().split("\n")
        if len(lines) == 1 and self._is_url(lines[0]):
            # Single URL pasted - treat as download
            self._handle_download(lines[0].strip(), None, None)
            return
        
        # Regular input - process character by character if needed
        for char in content:
            if char == "\n" or char == "\r":
                # Submit command on newline
                cmd = self._command_input.submit()
                if cmd.strip():
                    threading.Thread(target=self._execute_command, args=(cmd,), daemon=True).start()
            elif char == "\x1b":
                # Handle escape sequences properly
                # For now, just skip
                pass
            else:
                self._command_input.insert(char)

    def _execute_command(self, cmd: str) -> None:
        """Execute a command in a background thread."""
        try:
            cmd_lower = cmd.lower()
            if cmd_lower in ("exit", "quit", "q"):
                self._should_exit = True
                return

            # Parse the command
            if cmd.strip():
                # Simple parsing - split into command and args
                parts = cmd.strip().split()
                if parts:
                    command = parts[0].lower()
                    args = parts[1:]

                    # Handle special cases
                    if command == "download":
                        url = parts[1] if len(parts) > 1 else ""
                        output = None
                        input_file = None

                        for i, arg in enumerate(args[1:], 2):
                            if arg in ("-o", "--output") and i < len(parts):
                                output = Path(parts[i])
                            elif arg in ("-i", "--input-file") and i < len(parts):
                                input_file = Path(parts[i])

                        if url:
                            self._handle_download(url, str(output) if output else None, str(input_file) if input_file else None)
                        else:
                            self.print_output("[red]Error: No URL provided[/]")
                    else:
                        # Use the command parser
                        self._command_parser.execute(command, args)
        except Exception as e:
            self.print_output(f"[red]Error executing command:[/] {e}")

    def run(self) -> int:
        """Run the dashboard."""
        if not self._ensure_service():
            self.console.print("[red]Failed to start background service. Exiting.[/]")
            return 1

        # Enable non-blocking stdin
        import termios
        import tty

        fd = sys.stdin.fileno()
        old_settings = termios.tcgetattr(fd)

        last_load = time.time()

        try:
            tty.setcbreak(fd)
            self.console.print("[bright_cyan]Forge-DL CLI Dashboard[/]")
            self.console.print("[bright_black]Type 'help' for commands | Ctrl+C to exit[/]")
            self.console.print()

            # Connect to telemetry and IPC
            self._connect_telemetry()
            if not self._connect_client():
                self._load_downloads_from_db()

            # Initial load
            self._read_initial_sync()

            with Live(
                self._render(),
                console=self.console,
                refresh_per_second=4,
                screen=True,
            ) as live:
                while not self._should_exit:
                    now = time.time()

                    # Poll for telemetry updates
                    self._poll_events()

                    # Periodic refresh
                    if now - last_load >= 2.0:
                        self._load_downloads()
                        last_load = now

                    # Check for input with better buffering
                    try:
                        if select.select([sys.stdin], [], [], 0)[0]:
                            # Read all available input at once
                            import termios
                            fd = sys.stdin.fileno()
                            old_settings = termios.tcgetattr(fd)
                            try:
                                # Set to non-blocking read mode temporarily
                                tty.setraw(fd)
                                # Read all available bytes (up to 4096)
                                buf = []
                                while True:
                                    ready, _, _ = select.select([fd], [], [], 0.01)
                                    if not ready:
                                        break
                                    try:
                                        chunk = os.read(fd, 4096)
                                        if not chunk:
                                            break
                                        buf.append(chunk)
                                    except OSError:
                                        break
                            finally:
                                termios.tcsetattr(fd, termios.TCSADRAIN, old_settings)
                            
                            if buf:
                                content = b"".join(buf).decode("utf-8", errors="replace")
                                self._handle_input_content(content)
                    except Exception:
                        pass

                    live.update(self._render())
                    time.sleep(0.05)

        except KeyboardInterrupt:
            pass
        finally:
            try:
                termios.tcsetattr(fd, termios.TCSADRAIN, old_settings)
            except Exception:
                pass

            if self._ipc_client:
                self._ipc_client.disconnect()
            if self._telemetry_client:
                self._telemetry_client.disconnect()

        self.console.print("\n[bright_yellow]Dashboard exited. Downloads continue running in background.[/]")
        return 0

    def _read_initial_sync(self) -> None:
        """Read initial state from telemetry or IPC."""
        if self._telemetry_connected:
            self._read_telemetry_snapshot()
        elif self._ipc_client and self._ipc_client.is_connected():
            try:
                event = self._ipc_client.read_event(timeout=1.0)
                if event and event.get("event") == "INITIAL_SYNC":
                    data = event.get("data", {})
                    downloads = data.get("downloads", [])
                    if downloads:
                        self._parse_telemetry_snapshot(downloads)
            except Exception:
                pass

    def _is_url(self, text: str) -> bool:
        """Check if text looks like an HTTP/HTTPS URL."""
        text = text.strip()
        if not text:
            return False
        # Check for common URL patterns
        return text.startswith(("http://", "https://"))

    def _process_paste_content(self, content: str) -> None:
        """Process content from bracketed paste."""
        # Strip the paste delimiters and escape sequences
        content = content.replace(CommandInput.PASTE_START, "")
        content = content.replace(CommandInput.PASTE_END, "")
        content = content.replace("\x1b", "")
        
        # Strip any remaining escape sequences
        if content.startswith("[200"):
            content = content[4:]
        if content.startswith("[201"):
            content = content[4:]
        
        # If content looks like a URL or multiple URLs, parse them
        lines = content.strip().split("\n")
        urls = []
        current_cmd = None
        args = []
        
        for line in lines:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            
            # Check if this is a URL
            if self._is_url(line):
                urls.append(line)
            elif line.startswith("download "):
                parts = line.split(None, 1)
                if len(parts) > 1:
                    current_cmd = "download"
                    rest = parts[1]
                    # Check if rest is a URL or has options
                    if self._is_url(rest):
                        urls.append(rest)
                else:
                    current_cmd = "download"
            elif line.startswith(("list", "info", "pause", "resume", "cancel", "retry", "verify", "flush", "help", "clear", "exit")):
                # Other recognized commands - just add to buffer
                self._command_input._buffer = line
                self._command_input._cursor_pos = len(line)
                return
        
        # If we found URLs, handle them
        if urls:
            if len(urls) == 1:
                # Single URL - treat as bare URL download
                self._handle_download(urls[0], None, None)
            else:
                # Multiple URLs - suggest batch download
                self.print_output(f"[yellow]Pasted {len(urls)} URLs. Use 'download -i' to download multiple URLs from a file.[/]")
                self.print_output(f"[yellow]First URL: {urls[0]}[/]")
        else:
            # Check if content looks like a command
            stripped = content.strip()
            if stripped:
                self._command_input._buffer = stripped
                self._command_input._cursor_pos = len(stripped)

def run_dashboard() -> int:
    """Entry point for running the dashboard."""
    console = Console()
    dashboard = Dashboard(console)

    try:
        return dashboard.run()
    except Exception as e:
        console.print(f"[red]Error:[/] {e}")
        import traceback
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    sys.exit(run_dashboard())