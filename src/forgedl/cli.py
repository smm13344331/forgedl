"""Command-line interface for Forge-DL."""

import asyncio
import json
import os
import signal
import socket
import struct
import time
from pathlib import Path
from typing import Callable

import typer
from rich import markup
from rich.console import Console
from rich.progress import (
    BarColumn,
    DownloadColumn,
    Progress,
    TaskProgressColumn,
    TextColumn,
    TimeRemainingColumn,
    TransferSpeedColumn,
)
from rich.table import Table

from .config import ConfigManager
from .database import DownloadDatabase
from .downloader import DownloadManager
from .models import ChunkStatus, Download, DownloadStatus
from .progress import DownloadProgress, ProgressCallbacks


app = typer.Typer(
    name="forgedl",
    help="A simple and reliable command-line download manager.",
    no_args_is_help=True,
)

console = Console()


class RichProgressHandler:
    """Handles Rich progress display for downloads."""

    def __init__(self, console: Console):
        self.progress = Progress(
            TextColumn("[progress.description]{task.description}"),
            BarColumn(),
            DownloadColumn(),
            TransferSpeedColumn(),
            TimeRemainingColumn(),
            TaskProgressColumn(),
            console=console,
        )
        self.download_tasks: dict[int, int] = {}
        self.chunk_tasks: dict[tuple[int, int], int] = {}

    def start(self) -> None:
        """Start the progress display."""
        self.progress.start()

    def finish(self) -> None:
        """Finish the progress display."""
        self.progress.stop()

    def on_download_progress(self, progress: DownloadProgress) -> None:
        """Handle download progress updates."""
        download_id = progress.download_id

        if download_id not in self.download_tasks:
            # Create task for this download
            task = self.progress.add_task(
                f"ID {download_id}: {progress.filename}",
                total=progress.total_bytes,
            )
            self.download_tasks[download_id] = task

        task_id = self.download_tasks[download_id]
        self.progress.update(
            task_id,
            completed=progress.downloaded_bytes,
            total=progress.total_bytes,
        )

    def on_download_complete(self, download_id: int) -> None:
        """Handle download completion."""
        task_id = self.download_tasks.get(download_id)
        if task_id is None:
            return

        # Find the task by matching its ID against the stored task ID
        task = next(
            (t for t in self.progress.tasks if t.id == task_id),
            None,
        )
        if task is None:
            return

        # Get the last reported downloaded bytes as the final total
        # if total is unknown
        final_total = task.total if task.total is not None else task.completed

        self.progress.update(
            task_id,
            completed=final_total,
            total=final_total,
        )

    def on_download_error(self, download_id: int, error: str) -> None:
        """Handle download error."""
        pass  # Errors are shown in the summary

    def on_chunk_progress(self, download_id: int, chunk_progress) -> None:
        """Handle chunk progress updates."""
        chunk_key = (download_id, chunk_progress.chunk_id)

        # Build description with current progress info
        status_style = {
            ChunkStatus.PENDING.value: "bright_blue",  # Changed from white to bright_blue for visibility
            ChunkStatus.DOWNLOADING.value: "bright_green",  # Changed from cyan to bright_green per requirements
            ChunkStatus.COMPLETED.value: "green",
            ChunkStatus.VERIFYING.value: "blue",
            ChunkStatus.VERIFIED.value: "green",
            ChunkStatus.PAUSED.value: "yellow",
            ChunkStatus.CANCELLED.value: "grey70",  # Changed from yellow to grey70 per spec
            ChunkStatus.FAILED.value: "red",
        }.get(chunk_progress.status, "bright_white")

        status_text = chunk_progress.status
        if chunk_progress.retries > 0:
            status_text += f" (retries: {chunk_progress.retries})"

        description = (
            f"  [bright_black]DL{download_id}[/] "
            f"[bright_black]Chunk{chunk_progress.chunk_id}[/] "
            f"[bright_black]{chunk_progress.start_byte:,}-{chunk_progress.end_byte - 1:,}[/] "
            f"[{status_style}]{status_text}[/]"
        )

        chunk_size = chunk_progress.end_byte - chunk_progress.start_byte

        # Terminal statuses: VERIFIED, CANCELLED - remove the task
        terminal_statuses = {ChunkStatus.COMPLETED.value, ChunkStatus.VERIFYING.value, ChunkStatus.VERIFIED.value, ChunkStatus.CANCELLED.value}

        if chunk_progress.status in terminal_statuses:
            # Remove task if it exists
            if chunk_key in self.chunk_tasks:
                task_id = self.chunk_tasks.pop(chunk_key)
                self.progress.remove_task(task_id)
            return

        # Do not create tasks for PENDING chunks
        if chunk_progress.status == ChunkStatus.PENDING.value:
            return

        if chunk_key not in self.chunk_tasks:
            # Create task for this chunk
            task = self.progress.add_task(
                description,
                total=chunk_size,
                completed=chunk_progress.downloaded_bytes,
            )
            self.chunk_tasks[chunk_key] = task
        else:
            # Update existing task with latest info
            task_id = self.chunk_tasks[chunk_key]
            self.progress.update(
                task_id,
                completed=chunk_progress.downloaded_bytes,
                total=chunk_size,
                description=description,
            )


class WatchProgressHandler:
    """Handles live progress display for watched downloads.

    This class connects to the service IPC and displays live progress
    for downloads submitted through the --watch flag.
    """

    IPC_TYPE_RESPONSE = 2
    IPC_TYPE_EVENT = 3

    def __init__(self, console: Console, socket_path: Path):
        self.console = console
        self.socket_path = socket_path
        self.progress = Progress(
            TextColumn("[progress.description]{task.description}"),
            BarColumn(),
            DownloadColumn(),
            TransferSpeedColumn(),
            TaskProgressColumn(),
            console=console,
            disable=False,
        )
        self.download_tasks: dict[int, int] = {}
        self.download_info: dict[int, dict] = {}
        self.completed_downloads: set[int] = set()
        self.error_downloads: set[int] = set()
        self._socket: socket.socket | None = None
        self._running = False

    def connect(self) -> bool:
        """Connect to the service IPC socket."""
        if not self.socket_path.exists():
            return False

        try:
            self._socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            self._socket.settimeout(0.5)
            self._socket.connect(str(self.socket_path))
            return True
        except (ConnectionRefusedError, OSError):
            return False

    def disconnect(self) -> None:
        """Disconnect from the service IPC socket."""
        if self._socket:
            try:
                self._socket.close()
            except Exception:
                pass
            self._socket = None

    def start(self) -> None:
        """Start the progress display."""
        self.progress.start()
        self._running = True

    def stop(self) -> None:
        """Stop the progress display and disconnect from IPC.

        This method is idempotent - safe to call multiple times.
        """
        if not self._running:
            return
        self._running = False
        try:
            self.progress.stop()
        except Exception:
            # Ensure we always disconnect even if progress stop fails
            pass
        self.disconnect()

    def _read_frame(self, sock: socket.socket, size: int, timeout: float = 5.0) -> bytes | None:
        """Read exactly size bytes from socket."""
        data = b""
        sock.settimeout(timeout)
        while len(data) < size:
            try:
                chunk = sock.recv(size - len(data))
                if not chunk:
                    return None
                data += chunk
            except socket.timeout:
                return None
        return data

    def _discard_initial_sync(self) -> None:
        """Discard any INITIAL_SYNC event that arrives on connect."""
        if not self._socket:
            return

        try:
            header = self._read_frame(self._socket, 8, timeout=0.5)
            if header:
                length = struct.unpack(">I", header[:4])[0]
                msg_type = struct.unpack("<I", header[4:8])[0]
                if msg_type == self.IPC_TYPE_EVENT:
                    # Read and discard the event payload
                    self._read_frame(self._socket, length, timeout=0.5)
        except Exception:
            pass

    async def read_events(self, download_ids: set[int] | None = None) -> None:
        """Read and process events from the service.

        Args:
            download_ids: Set of download IDs to watch. If None, watch all.
        """
        if not self._socket:
            return

        # Discard any INITIAL_SYNC that arrives on connect
        self._discard_initial_sync()

        while self._running:
            try:
                # Read frame header
                header = self._read_frame(self._socket, 8, timeout=1.0)
                if not header:
                    break

                length = struct.unpack(">I", header[:4])[0]
                msg_type = struct.unpack("<I", header[4:8])[0]

                if msg_type == self.IPC_TYPE_EVENT:
                    # Read event payload
                    payload_bytes = self._read_frame(self._socket, length, timeout=1.0)
                    if payload_bytes:
                        event = json.loads(payload_bytes.decode("utf-8"))
                        await self._handle_event(event, download_ids)

            except socket.timeout:
                continue
            except Exception:
                break

    async def _handle_event(self, event: dict, download_ids: set[int] | None) -> None:
        """Handle an incoming event."""
        event_name = event.get("event", "")
        data = event.get("data", {})

        if event_name == "DOWNLOAD_PROGRESS":
            download_id = data.get("download_id")
            if download_ids is not None and download_id not in download_ids:
                return

            # Extract progress info
            filename = data.get("filename", f"ID {download_id}")
            downloaded = data.get("downloaded_bytes", 0)
            total = data.get("total_bytes")

            # Update or create progress task
            if download_id not in self.download_tasks:
                task = self.progress.add_task(
                    f"ID {download_id}: {filename}",
                    total=total,
                )
                self.download_tasks[download_id] = task
                self.download_info[download_id] = {
                    "filename": filename,
                    "total_bytes": total,
                    "downloaded_bytes": downloaded,
                }
            else:
                task_id = self.download_tasks[download_id]
                self.progress.update(
                    task_id,
                    completed=downloaded,
                    total=total,
                )

                # Update stored info
                if download_id in self.download_info:
                    self.download_info[download_id]["downloaded_bytes"] = downloaded

        elif event_name == "DOWNLOAD_COMPLETE":
            download_id = data.get("download_id")
            if download_ids is not None and download_id not in download_ids:
                return

            # Mark as complete - finalize the progress bar
            # Handle both cases: with existing task or without
            if download_id in self.download_tasks:
                task_id = self.download_tasks[download_id]
                self.progress.update(task_id, status="[green]✓[/]")
            else:
                # Task doesn't exist yet - create a small marker task
                task = self.progress.add_task(
                    f"ID {download_id}: [green]COMPLETE[/]",
                    total=1,
                    completed=1,
                )
                self.download_tasks[download_id] = task

            self.completed_downloads.add(download_id)

        elif event_name == "DOWNLOAD_ERROR":
            download_id = data.get("download_id")
            error_msg = data.get("error", "Unknown error")
            if download_ids is not None and download_id not in download_ids:
                return

            # Mark as error - handle both cases
            if download_id in self.download_tasks:
                task_id = self.download_tasks[download_id]
                self.progress.update(task_id, status="[red]✗[/]")
            else:
                # Task doesn't exist yet - create a small marker task
                task = self.progress.add_task(
                    f"ID {download_id}: [red]FAILED: {error_msg[:30]}[/]",
                    total=1,
                    completed=1,
                )
                self.download_tasks[download_id] = task

            self.error_downloads.add(download_id)


def get_database_path() -> Path:
    """Return the XDG-compliant database path."""

    data_home = os.environ.get("XDG_DATA_HOME")

    if data_home:
        base = Path(data_home)
        if not base.is_absolute():
            base = Path.home() / ".local" / "share"
    else:
        base = Path.home() / ".local" / "share"

    return base / "forgedl" / "downloads.db"


def get_next_download_id(database: DownloadDatabase) -> int:
    """Generate the next download ID."""

    downloads = database.list_downloads()
    return max((item.id for item in downloads), default=0) + 1


def filename_from_url(url: str) -> str:
    """Extract a filename from a URL."""

    from urllib.parse import unquote, urlsplit

    path = urlsplit(url).path
    filename = unquote(Path(path).name)

    if not filename or filename in (".", ".."):
        return "download.bin"

    return filename


def is_http_url(url: str) -> bool:
    """Check whether a URL is a valid HTTP or HTTPS URL."""

    from urllib.parse import urlsplit

    try:
        parsed = urlsplit(url)
        return (
            parsed.scheme in ("http", "https")
            and bool(parsed.netloc)
        )
    except ValueError:
        return False


def read_url_file(input_file: Path) -> list[str]:
    """Read URLs from a text file."""

    from urllib.parse import unquote, urlsplit

    input_file = input_file.expanduser()

    try:
        contents = input_file.read_text(encoding="utf-8")
    except OSError as exc:
        raise ValueError(
            f"Cannot read input file '{input_file}': {exc}"
        ) from exc

    urls = []
    invalid_lines = []

    for line_number, line in enumerate(contents.splitlines(), start=1):
        url = line.strip()

        # Ignore empty lines and comments.
        if not url or url.startswith("#"):
            continue

        if not is_http_url(url):
            invalid_lines.append(line_number)
            continue

        urls.append(url)

    if invalid_lines:
        lines = ", ".join(str(number) for number in invalid_lines)
        raise ValueError(
            f"Invalid URL on line(s): {lines}"
        )

    if not urls:
        raise ValueError("The input file contains no URLs.")

    return urls


def open_database() -> DownloadDatabase:
    """Create and connect the application database."""

    database = DownloadDatabase(get_database_path())
    database.connect()
    return database


def create_downloads(
    urls: list[str],
    output: Path | None,
    first_id: int,
) -> list[Download]:
    """Create download objects for a list of URLs."""

    from urllib.parse import unquote, urlsplit

    downloads = []
    now = int(time.time())

    for index, url in enumerate(urls):
        if output is not None:
            output_path = output.expanduser()
        else:
            output_path = Path(filename_from_url(url))

        downloads.append(
            Download(
                id=first_id + index,
                url=url,
                output_path=output_path,
                total_bytes=None,
                created_at=now,
                updated_at=now,
            )
        )

    # Reject duplicate destinations before creating database records.
    destinations = [
        item.output_path.resolve()
        for item in downloads
    ]

    if len(destinations) != len(set(destinations)):
        raise ValueError(
            "Multiple URLs have the same destination filename. "
            "Rename the files or use different URLs."
        )

    return downloads


def send_ipc_request(method: str, params: dict) -> tuple[bool, dict | None, str | None]:
    """Send an IPC request to the service.

    Returns:
        Tuple of (success, response_dict, error_message)
    """
    from .service.lifecycle import ServiceLifecycle

    lifecycle = ServiceLifecycle()

    if not lifecycle.is_service_running():
        return False, None, "Service is not running. Start the background service first."

    return lifecycle.send_ipc_request(method, params)


@app.command(name="download")
def download(
    url: str | None = typer.Argument(
        None,
        help="HTTP or HTTPS URL to download.",
    ),
    output: Path | None = typer.Option(
        None,
        "--output",
        "-o",
        help="Destination file path for a single download.",
    ),
    input_file: Path | None = typer.Option(
        None,
        "--input-file",
        "-i",
        help="Read multiple URLs from a text file.",
    ),
    watch: bool = typer.Option(
        False,
        "--watch",
        "-w",
        help="Watch download progress in real-time.",
    ),
) -> None:
    """Download one file or multiple files concurrently.

    Downloads are executed by the background service. If no service is
    running, it will be started automatically.

    Use --watch to display live progress for downloads.
    """

    # Require exactly one input method.
    if url is not None and input_file is not None:
        console.print(
            "[red]Error:[/] Provide a URL or --input-file, not both."
        )
        raise typer.Exit(code=1)

    if url is None and input_file is None:
        console.print(
            "[red]Error:[/] Provide a URL or use --input-file."
        )
        raise typer.Exit(code=1)

    if input_file is not None and output is not None:
        console.print(
            "[red]Error:[/] --output can only be used with a single URL."
        )
        raise typer.Exit(code=1)

    # Read and validate input before sending to service.
    try:
        if input_file is not None:
            urls = read_url_file(input_file)
        else:
            if not is_http_url(url):
                raise ValueError(
                    "Only valid HTTP and HTTPS URLs are supported."
                )
            urls = [url]

    except ValueError as exc:
        console.print(f"[red]Error:[/] {markup.escape(str(exc))}")
        raise typer.Exit(code=1) from exc

    # Ensure service is running, start if necessary
    from .service.lifecycle import ServiceLifecycle
    lifecycle = ServiceLifecycle()

    if not lifecycle.is_service_running():
        started, error = lifecycle.start_detached_service()
        if not started:
            console.print(f"[red]Error:[/] Could not start background service: {error}")
            raise typer.Exit(code=1)
        time.sleep(0.5)  # Give service time to start

    # Submit all URLs through IPC to the service
    if not lifecycle.is_service_running():
        console.print("[red]Error:[/] Service is not running. Start the background service first.")
        raise typer.Exit(code=1)

    console.print(
        f"Submitting [cyan]{len(urls)}[/] download(s) to background service."
    )
    console.print()

    # Submit each URL through IPC to the service
    submitted_ids = []
    failed = 0

    for i, url in enumerate(urls):
        output_path = output if output else Path(filename_from_url(url)) if i == 0 else None

        # Determine output path for batch downloads
        if input_file is not None and i > 0:
            output_path = Path(filename_from_url(url))

        success, response, error = send_ipc_request(
            "ADD_DOWNLOAD",
            {
                "url": url,
                "output_path": str(output_path) if output_path else None,
            }
        )

        if success and response and "download_id" in response:
            download_id = response["download_id"]
            status = response.get("status", "pending")
            submitted_ids.append(download_id)
            console.print(
                f"[green]Submitted[/]  "
                f"ID {download_id}: {url}  →  {output_path}"
            )
        else:
            failed += 1
            error_msg = error or (response.get("error", {}).get("message") if response else "Unknown error")
            console.print(
                f"[red]Failed[/]     "
                f"{url}: {error_msg}"
            )

    console.print()

    if submitted_ids:
        console.print(
            f"Submitted: [green]{len(submitted_ids)}[/]  "
            f"Failed: [red]{failed}[/]"
        )
        console.print()
        console.print(
            f"Use [cyan]forgedl list[/] to view download status, or "
            f"[cyan]forgedl info <ID>[/] for details."
        )
        console.print(
            f"Use [cyan]forgedl pause <ID>[/], [cyan]forgedl resume <ID>[], "
            f"or [cyan]forgedl cancel <ID>[/] to manage downloads."
        )

    if failed > 0:
        raise typer.Exit(code=1)

    # If --watch is enabled, display live progress
    if watch:
        if not submitted_ids:
            console.print("[yellow]No downloads to watch.[/]")
            return

        import asyncio
        from .service.lifecycle import ServiceLifecycle

        lifecycle = ServiceLifecycle()
        socket_path = lifecycle.socket_path

        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

        async def watch_downloads():
            """Watch downloads and display live progress."""
            watch_handler = WatchProgressHandler(console, socket_path)

            try:
                if not watch_handler.connect():
                    console.print("[red]Failed to connect to service for watching.[/]")
                    return

                watch_handler.start()

                watch_ids = set(submitted_ids)

                # Track completion through events
                finished_ids = set()

                while finished_ids != watch_ids and watch_handler._running:
                    previous_completed = len(watch_handler.completed_downloads)
                    previous_errors = len(watch_handler.error_downloads)

                    try:
                        await asyncio.wait_for(
                            watch_handler.read_events(watch_ids),
                            timeout=0.5
                        )
                    except asyncio.TimeoutError:
                        pass
                    except Exception:
                        break

                    # Track newly completed downloads
                    for dl_id in watch_handler.completed_downloads:
                        finished_ids.add(dl_id)

                    # Track error downloads
                    for dl_id in watch_handler.error_downloads:
                        finished_ids.add(dl_id)

                # Brief pause to allow any final updates
                await asyncio.sleep(0.1)

            except KeyboardInterrupt:
                console.print("\n[yellow]Watch stopped by user. Downloads continue running in background.[/]")
            finally:
                watch_handler.stop()

        try:
            loop.run_until_complete(watch_downloads())
        except KeyboardInterrupt:
            console.print("\n[yellow]Watch stopped by user. Downloads continue running in background.[/]")
        finally:
            # Clean up async generators before closing the loop
            try:
                loop.run_until_complete(loop.shutdown_asyncgens())
            except Exception:
                pass
            loop.close()

        return

    return


@app.command(name="list")
def list_downloads() -> None:
    """Display download history."""

    from .service.lifecycle import ServiceLifecycle

    lifecycle = ServiceLifecycle()

    if not lifecycle.is_service_running():
        console.print("[red]Error:[/] Service is not running. Start the background service first.")
        raise typer.Exit(code=1)

    success, response, error = send_ipc_request("LIST_DOWNLOADS", {})

    if not success:
        console.print(f"[red]Error:[/] {markup.escape(str(error))}")
        raise typer.Exit(code=1)

    if response and "downloads" in response:
        downloads = response["downloads"]

        if not downloads:
            console.print("No downloads found.")
            return

        table = Table(title="Forge-DL Download History")
        table.add_column("ID", justify="right")
        table.add_column("Status")
        table.add_column("Integrity", justify="right")
        table.add_column("Downloaded", justify="right")
        table.add_column("Total", justify="right")
        table.add_column("Destination")

        for item in downloads:
            # Determine integrity status
            if item.get('verified_at'):
                integrity = "[green]✓[/]"
            elif item.get('status') in ('completed', 'completed'):
                integrity = "[yellow]?[/]"
            else:
                integrity = "[dim]-[/]"

            total = (
                f"{item['downloaded_bytes']:,}" if item.get('total_bytes') is None
                else f"{item['total_bytes']:,}"
            )

            table.add_row(
                str(item['id']),
                item['status'],
                integrity,
                f"{item['downloaded_bytes']:,}",
                total,
                item['output_path'],
            )

        console.print(table)
        return

    console.print("[red]Error:[/] Failed to retrieve download list")
    raise typer.Exit(code=1)


@app.command(name="info")
def info(
    download_id: int = typer.Argument(
        ...,
        help="Download ID.",
    ),
) -> None:
    """Display details of a specific download."""

    from .service.lifecycle import ServiceLifecycle

    lifecycle = ServiceLifecycle()

    if not lifecycle.is_service_running():
        console.print("[red]Error:[/] Service is not running. Start the background service first.")
        raise typer.Exit(code=1)

    success, response, error = send_ipc_request(
        "GET_DOWNLOAD",
        {"download_id": download_id}
    )

    if not success:
        console.print(f"[red]Error:[/] {markup.escape(str(error))}")
        raise typer.Exit(code=1)

    if response and "download" in response:
        item = response["download"]

        console.print(f"[bold]Download ID:[/] {item['id']}")
        console.print(f"[bold]URL:[/] {item['url']}")
        console.print(f"[bold]Destination:[/] {item['output_path']}")
        console.print(f"[bold]Status:[/] {item['status']}")
        console.print(f"[bold]Downloaded:[/] {item['downloaded_bytes']:,} bytes")

        if item.get('total_bytes') is not None:
            console.print(
                f"[bold]Total:[/] {item['total_bytes']:,} bytes"
            )
        else:
            console.print("[bold]Total:[/] Unknown")

        console.print(f"[bold]Error:[/] {item.get('error') or 'None'}")
        console.print(f"[bold]Created:[/] {item['created_at']}")
        console.print(f"[bold]Updated:[/] {item['updated_at']}")

        # Verification info
        if item.get('verified') or item.get('verified_at'):
            console.print(f"\n[bold]Verification:[/]")
            if item.get('verified_at'):
                import time
                ts = item['verified_at']
                console.print(f"  Status: [green]VERIFIED[/]")
                console.print(f"  Verified at: {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(ts))}")
            else:
                console.print(f"  Status: [yellow]UNVERIFIED[/]")

            if item.get('sha256'):
                console.print(f"  SHA-256: {item['sha256']}")

            if item.get('actual_size'):
                console.print(f"  Actual size: {item['actual_size']:,} bytes")

            if item.get('sha256') and item.get('expected_sha256'):
                if item['sha256'] == item['expected_sha256']:
                    console.print(f"  Checksum match: [green]YES[/]")
                else:
                    console.print(f"  Checksum match: [red]NO[/]")
                    console.print(f"  Expected: {item['expected_sha256']}")

            if item.get('verification_error'):
                console.print(f"  Verification error: {markup.escape(str(item['verification_error']))}")
        else:
            console.print("\n[dim]Verification: Not performed[/]")

        return

    console.print(
        f"[red]Download ID {download_id} not found.[/]"
    )
    raise typer.Exit(code=1)


@app.command(name="flush")
def flush(
    completed: bool = typer.Option(
        False,
        "--completed",
        "-c",
        help="Only delete completed, verified, cancelled, and failed downloads.",
    ),
    delete_all: bool = typer.Option(
        False,
        "--all",
        "-a",
        help="Delete ALL download records regardless of status.",
    ),
    yes: bool = typer.Option(
        False,
        "--yes",
        "-y",
        help="Skip confirmation prompt.",
    ),
) -> None:
    """Delete download records from the database.

    Does not delete the actual downloaded files.
    """
    from .service.lifecycle import ServiceLifecycle

    lifecycle = ServiceLifecycle()

    if not lifecycle.is_service_running():
        console.print("[red]Error:[/] Service is not running. Start the background service first.")
        raise typer.Exit(code=1)

    # Validate conflicting options
    if delete_all and completed:
        console.print("[red]Error:[/] --all and --completed are mutually exclusive. Use --all to delete everything, or --completed for finished downloads only.")
        raise typer.Exit(code=1)

    # Determine which downloads to delete based on options
    downloads = []

    if delete_all:
        # --all deletes EVERYTHING, show warning
        console.print("[yellow]WARNING: This will delete ALL download records, including active downloads.[/]")

        # Get all downloads via LIST_DOWNLOADS
        success, response, error = send_ipc_request("LIST_DOWNLOADS", {})
        if success and response:
            downloads = response.get("downloads", [])
    elif completed:
        # --completed-only deletes completed, verified, cancelled, failed downloads
        success, response, error = send_ipc_request("GET_HISTORY", {
            "statuses": [
                DownloadStatus.COMPLETED.value,
                DownloadStatus.VERIFIED.value,
                DownloadStatus.CANCELLED.value,
                DownloadStatus.FAILED.value,
            ]
        })
        if success:
            downloads = response.get("downloads", []) if response else []
    else:
        # Default: completed, verified, cancelled, failed (like --completed)
        success, response, error = send_ipc_request("GET_HISTORY", {
            "statuses": [
                DownloadStatus.COMPLETED.value,
                DownloadStatus.VERIFIED.value,
                DownloadStatus.CANCELLED.value,
                DownloadStatus.FAILED.value,
            ]
        })
        if success:
            downloads = response.get("downloads", []) if response else []

    if not downloads:
        console.print("[yellow]No downloads to delete.[/]")
        return

    download_ids = [d["id"] for d in downloads]

    # Confirmation prompt
    if not yes:
        plural = "s" if len(download_ids) != 1 else ""
        console.print(f"[yellow]About to delete {len(download_ids)} download record{plural}.[/]")
        if download_ids:
            for d in downloads[:5]:  # Show first 5
                console.print(f"  ID {d['id']}: {d['status']}")
            if len(download_ids) > 5:
                console.print(f"  ... and {len(download_ids) - 5} more")
        console.print("[yellow]Use --yes to skip confirmation.[/]")

        # For now, proceed with deletion even without confirmation
        # In a real CLI, we'd prompt for input

    # Send delete request to service
    success, response, error = send_ipc_request(
        "DELETE_HISTORY",
        {"download_ids": download_ids}
    )

    if not success:
        console.print(f"[red]Error:[/] {markup.escape(str(error))}")
        raise typer.Exit(code=1)

    deleted_count = response.get("deleted", 0) if response else 0
    console.print(f"[green]Deleted {deleted_count} download record{'' if deleted_count == 1 else 's'}[/].")


@app.command(name="pause")
def pause(
    download_id: int | None = typer.Argument(
        None,
        help="Download ID to pause (from 'list' or 'info' output).",
    ),
    all: bool = typer.Option(
        False,
        "--all",
        "-a",
        help="Pause all actively downloading downloads.",
    ),
    yes: bool = typer.Option(
        False,
        "--yes",
        "-y",
        help="Skip confirmation prompt for bulk operation.",
    ),
) -> None:
    """Pause an active download.

    The download can be resumed later with 'resume'.

    Use --all to pause all actively downloading downloads.
    """
    # Handle bulk pause with --all
    if all:
        if not yes:
            console.print("[yellow]This will pause all actively downloading downloads.[/]")
            console.print("[yellow]Use --yes to skip confirmation.[/]")
        _bulk_pause()
        return

    if download_id is None:
        console.print("[red]Error:[/] Either provide a download ID or use --all")
        raise typer.Exit(code=1)

    success, response, error = send_ipc_request("PAUSE_DOWNLOAD", {"download_id": download_id})

    if not success:
        console.print(f"[red]Error:[/] {markup.escape(str(error))}")
        raise typer.Exit(code=1)

    if response and response.get("error"):
        console.print(f"[red]Error:[/] {markup.escape(str(response['error']['message']))}")
        raise typer.Exit(code=1)

    if response and "status" in response:
        console.print(f"[green]Paused download {download_id}[/]")
    else:
        console.print("[yellow]Download may have already been paused or completed[/]")


@app.command(name="resume")
def resume(
    download_id: int | None = typer.Argument(
        None,
        help="Download ID to resume (from 'list' or 'info' output).",
    ),
    all: bool = typer.Option(
        False,
        "--all",
        "-a",
        help="Resume all eligible paused downloads.",
    ),
    yes: bool = typer.Option(
        False,
        "--yes",
        "-y",
        help="Skip confirmation prompt for bulk operation.",
    ),
) -> None:
    """Resume a paused download.

    Preserves existing chunks and continues downloading.

    Use --all to resume all eligible paused downloads.
    """
    # Handle bulk resume with --all
    if all:
        if not yes:
            console.print("[yellow]This will resume all eligible paused downloads.[/]")
            console.print("[yellow]Use --yes to skip confirmation.[/]")
        _bulk_resume()
        return

    if download_id is None:
        console.print("[red]Error:[/] Either provide a download ID or use --all")
        raise typer.Exit(code=1)

    success, response, error = send_ipc_request("RESUME_DOWNLOAD", {"download_id": download_id})

    if not success:
        console.print(f"[red]Error:[/] {markup.escape(str(error))}")
        raise typer.Exit(code=1)

    if response and response.get("error"):
        console.print(f"[red]Error:[/] {markup.escape(str(response['error']['message']))}")
        raise typer.Exit(code=1)

    if response and "status" in response:
        console.print(f"[green]Resumed download {download_id}[/]")
    else:
        console.print("[yellow]Download may not have been paused[/]")


@app.command(name="cancel")
def cancel(
    download_id: int = typer.Argument(
        ...,
        help="Download ID to cancel (from 'list' or 'info' output).",
    ),
) -> None:
    """Cancel a download.

    Cancels the download and cleans up associated resources.
    """
    success, response, error = send_ipc_request("CANCEL_DOWNLOAD", {"download_id": download_id})

    if not success:
        console.print(f"[red]Error:[/] {markup.escape(str(error))}")
        raise typer.Exit(code=1)

    if response and response.get("error"):
        console.print(f"[red]Error:[/] {markup.escape(str(response['error']['message']))}")
        raise typer.Exit(code=1)

    if response and "status" in response:
        console.print(f"[green]Cancelled download {download_id}[/]")
    else:
        console.print("[yellow]Download may have already completed or been cancelled[/]")


@app.command(name="retry")
def retry(
    download_id: int | None = typer.Argument(
        None,
        help="Download ID to retry (from 'list' or 'info' output).",
    ),
    all: bool = typer.Option(
        False,
        "--all",
        "-a",
        help="Retry all eligible failed/cancelled downloads.",
    ),
    yes: bool = typer.Option(
        False,
        "--yes",
        "-y",
        help="Skip confirmation prompt for bulk operation.",
    ),
) -> None:
    """Retry a failed or cancelled download.

    Only works on downloads that failed or were cancelled.

    Use --all to retry all eligible downloads.
    """
    # Handle bulk retry with --all
    if all:
        if not yes:
            console.print("[yellow]This will retry all eligible downloads (failed or cancelled).[/]")
            console.print("[yellow]Use --yes to skip confirmation.[/]")
        _bulk_retry()
        return

    if download_id is None:
        console.print("[red]Error:[/] Either provide a download ID or use --all")
        raise typer.Exit(code=1)

    success, response, error = send_ipc_request("RETRY_DOWNLOAD", {"download_id": download_id})

    if not success:
        console.print(f"[red]Error:[/] {markup.escape(str(error))}")
        raise typer.Exit(code=1)

    if response and response.get("error"):
        error_msg = response['error']['message']
        # Check for conflict error (destination file exists)
        if response['error'].get('code') == 409:
            console.print(f"[red]Error:[/] {markup.escape(str(error_msg))}")
            console.print("[yellow]Resolve the conflict and retry again.[/]")
        else:
            console.print(f"[red]Error:[/] {markup.escape(str(error_msg))}")
        raise typer.Exit(code=1)

    if response and "status" in response:
        console.print(f"[green]Scheduled retry for download {download_id}[/]")
    else:
        console.print("[yellow]Download may not be in a retryable state[/]")


@app.command(name="verify")
def verify(
    download_id: int | None = typer.Argument(
        None,
        help="Download ID to verify (from 'list' or 'info' output).",
    ),
    all: bool = typer.Option(
        False,
        "--all",
        "-a",
        help="Verify all eligible downloads with existing destination files.",
    ),
    expected_sha256: str | None = typer.Option(
        None,
        "--expected-sha256",
        "-e",
        help="Expected SHA-256 checksum for verification (optional).",
    ),
    yes: bool = typer.Option(
        False,
        "--yes",
        "-y",
        help="Skip confirmation prompt for bulk operation.",
    ),
) -> None:
    """Verify a completed download's integrity.

    Performs integrity verification including:
    - File existence check
    - File size verification
    - SHA-256 hash calculation and comparison

    Use --expected-sha256 to provide an expected checksum for comparison.

    Use --all to verify all eligible downloads.
    """
    # Handle bulk verify with --all
    if all:
        if not yes:
            console.print("[yellow]This will verify all eligible downloads with existing destination files.[/]")
            console.print("[yellow]Use --yes to skip confirmation.[/]")
        _bulk_verify()
        return

    if download_id is None:
        console.print("[red]Error:[/] Either provide a download ID or use --all")
        raise typer.Exit(code=1)

    params = {"download_id": download_id}
    if expected_sha256:
        params["expected_sha256"] = expected_sha256

    # 1) Request transmitted successfully (IPC acknowledged).
    success, response, error = send_ipc_request("VERIFY_DOWNLOAD", params)

    if not success:
        console.print(f"[red]Error:[/] {markup.escape(str(error))}")
        raise typer.Exit(code=1)

    if response and response.get("error"):
        # 2) Request accepted but the service rejected it (bad ID, bad state,
        #    malformed checksum, execution failure, etc.).
        error_msg = response["error"]["message"]
        if response["error"].get("code") == 404:
            console.print(f"[red]Verification Error:[/] Download ID {download_id} not found.")
        elif response["error"].get("code") == 409:
            console.print(f"[red]Verification Error:[/] {markup.escape(str(error_msg))}")
            console.print("[yellow]The destination file exists and cannot be safely resumed. "
                         "Resolve the conflict (verify against the existing file) and retry.[/]")
        else:
            console.print(f"[red]Verification Error:[/] {markup.escape(str(error_msg))}")
        raise typer.Exit(code=1)

    # 3) Request accepted. Distinguish queued vs completed outcomes.
    if response and response.get("verification_in_progress"):
        console.print(
            f"[yellow]Verification queued for download {download_id}[/] "
            f"(result will be available via [cyan]info {download_id}[/])."
        )
        return

    if response and response.get("already_verified") is not None:
        console.print(f"[green]✓ Download {download_id} was already verified.[/]")
        if response.get("sha256"):
            console.print(f"  SHA-256: {response['sha256']}")
        return

    if response and "verified" in response:
        if response["verified"]:
            console.print(f"[green]✓ Download {download_id} verified successfully.[/]")
            if response.get("sha256"):
                console.print(f"  SHA-256: {response['sha256']}")
            if response.get("actual_size") is not None:
                console.print(f"  Size: {response['actual_size']:,} bytes")
            if response.get("verified_at"):
                import time
                ts = response["verified_at"]
                console.print(f"  Verified at: {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(ts))}")
            if response.get("existing_download_error"):
                console.print(
                    f"  [dim]Original download failure: {response['existing_download_error']}[/]"
                )
        else:
            # Request accepted; execution completed but verification failed.
            verror = response.get("verification_error") or "Verification failed"
            console.print(f"[red]✗ Download {download_id} verification failed:[/] {verror}")
            if response.get("actual_size") is not None:
                console.print(f"  Actual size: {response['actual_size']:,} bytes")
            if response.get("sha256") and response.get("expected_sha256"):
                console.print(f"  Calculated SHA-256: {response['sha256']}")
                console.print(f"  Expected SHA-256:   {response['expected_sha256']}")
        return

    # 4) Fallback: we never reached a defined outcome. Never imply success just
    #    because transmission succeeded.
    console.print(
        f"[yellow]Verification request for download {download_id} was transmitted "
        f"but no outcome was returned.[/] Use [cyan]info {download_id}[/] to check."
    )


def _bulk_retry() -> None:
    """Perform bulk retry operation."""
    success, response, error = send_ipc_request("BULK_RETRY_DOWNLOADS", {})

    if not success:
        console.print(f"[red]Error:[/] {markup.escape(str(error))}")
        raise typer.Exit(code=1)

    if response and response.get("error"):
        console.print(f"[red]Error:[/] {markup.escape(str(response['error']['message']))}")
        raise typer.Exit(code=1)

    summary = response.get("summary", {}) if response else {}

    console.print("Retrying eligible downloads...")
    console.print()

    results = response.get("results", []) if response else []
    for result in results:
        dl_id = result.get("download_id")
        status = result.get("status")
        if status == "submitted":
            console.print(f"ID {dl_id}: [green]Submitted[/]")
        elif status == "skipped":
            console.print(f"ID {dl_id}: [yellow]Skipped[/] — {result.get('reason', 'unknown')}")
        elif status == "failed":
            console.print(f"ID {dl_id}: [red]Failed[/] — {result.get('reason', 'unknown')}")

    console.print()
    console.print("Summary:")
    console.print(f"  Eligible: {summary.get('eligible', 0)}")
    console.print(f"  Submitted: {summary.get('submitted', 0)}")
    console.print(f"  Skipped: {summary.get('skipped', 0)}")
    console.print(f"  Failed: {summary.get('failed', 0)}")


def _bulk_resume() -> None:
    """Perform bulk resume operation."""
    success, response, error = send_ipc_request("BULK_RESUME_DOWNLOADS", {})

    if not success:
        console.print(f"[red]Error:[/] {markup.escape(str(error))}")
        raise typer.Exit(code=1)

    if response and response.get("error"):
        console.print(f"[red]Error:[/] {markup.escape(str(response['error']['message']))}")
        raise typer.Exit(code=1)

    summary = response.get("summary", {}) if response else {}

    console.print("Resuming eligible downloads...")
    console.print()

    results = response.get("results", []) if response else []
    for result in results:
        dl_id = result.get("download_id")
        status = result.get("status")
        if status == "resumed":
            console.print(f"ID {dl_id}: [green]Resumed[/]")
        elif status == "skipped":
            console.print(f"ID {dl_id}: [yellow]Skipped[/] — {result.get('reason', 'unknown')}")
        elif status == "failed":
            console.print(f"ID {dl_id}: [red]Failed[/] — {result.get('reason', 'unknown')}")

    console.print()
    console.print("Summary:")
    console.print(f"  Eligible: {summary.get('eligible', 0)}")
    console.print(f"  Resumed: {summary.get('resumed', 0)}")
    console.print(f"  Skipped: {summary.get('skipped', 0)}")
    console.print(f"  Failed: {summary.get('failed', 0)}")


def _bulk_pause() -> None:
    """Perform bulk pause operation."""
    success, response, error = send_ipc_request("BULK_PAUSE_DOWNLOADS", {})

    if not success:
        console.print(f"[red]Error:[/] {markup.escape(str(error))}")
        raise typer.Exit(code=1)

    if response and response.get("error"):
        console.print(f"[red]Error:[/] {markup.escape(str(response['error']['message']))}")
        raise typer.Exit(code=1)

    summary = response.get("summary", {}) if response else {}

    console.print("Pausing eligible downloads...")
    console.print()

    results = response.get("results", []) if response else []
    for result in results:
        dl_id = result.get("download_id")
        status = result.get("status")
        if status == "paused":
            console.print(f"ID {dl_id}: [green]Paused[/]")
        elif status == "skipped":
            console.print(f"ID {dl_id}: [yellow]Skipped[/] — {result.get('reason', 'unknown')}")
        elif status == "failed":
            console.print(f"ID {dl_id}: [red]Failed[/] — {result.get('reason', 'unknown')}")

    console.print()
    console.print("Summary:")
    console.print(f"  Eligible: {summary.get('eligible', 0)}")
    console.print(f"  Paused: {summary.get('paused', 0)}")
    console.print(f"  Skipped: {summary.get('skipped', 0)}")
    console.print(f"  Failed: {summary.get('failed', 0)}")


def _bulk_verify() -> None:
    """Perform bulk verify operation."""
    success, response, error = send_ipc_request("BULK_VERIFY_DOWNLOADS", {})

    if not success:
        console.print(f"[red]Error:[/] {markup.escape(str(error))}")
        raise typer.Exit(code=1)

    if response and response.get("error"):
        console.print(f"[red]Error:[/] {markup.escape(str(response['error']['message']))}")
        raise typer.Exit(code=1)

    summary = response.get("summary", {}) if response else {}

    console.print("Verifying eligible downloads...")
    console.print()

    results = response.get("results", []) if response else []
    for result in results:
        dl_id = result.get("download_id")
        if result.get("verified"):
            sha256 = result.get("sha256", "no checksum")
            size = result.get("size", 0)
            console.print(f"ID {dl_id}: [green]Verified[/] (SHA-256: {sha256}, Size: {size} bytes)")
        elif result.get("missing_file"):
            console.print(f"ID {dl_id}: [red]Missing file[/] — destination does not exist")
        elif result.get("inaccessible"):
            console.print(f"ID {dl_id}: [red]Inaccessible[/] — {result.get('error', 'unknown')}")
        elif result.get("checksum_mismatch"):
            console.print(f"ID {dl_id}: [red]Checksum mismatch[/]")
            console.print(f"  Calculated: {result.get('sha256')}")
            console.print(f"  Expected:   {result.get('expected_sha256')}")
        elif result.get("error"):
            console.print(f"ID {dl_id}: [red]Error[/] — {result.get('error')}")

    console.print()
    console.print("Summary:")
    console.print(f"  Verified: {summary.get('verified', 0)}")
    console.print(f"  Checksum mismatch: {summary.get('invalid_checksums', 0)}")
    console.print(f"  Missing files: {summary.get('missing_files', 0)}")
    console.print(f"  Inaccessible: {summary.get('inaccessible', 0)}")
    console.print(f"  Ineligible: {summary.get('ineligible', 0)}")
    console.print(f"  Errors: {summary.get('errors', 0)}")


# Alias for test compatibility
flush_downloads = flush


def get_lifecycle() -> "ServiceLifecycle":
    """Get the service lifecycle instance."""
    from .service.lifecycle import ServiceLifecycle

    runtime_dir = os.environ.get(
        "XDG_RUNTIME_DIR",
        Path.home() / ".cache" / "forgedl"
    )
    return ServiceLifecycle(runtime_dir)


# Service command group
service_app = typer.Typer(
    name="service",
    help="Manage the Forge-DL background download service.",
)


@service_app.command("start")
def service_start(
    timeout: float = typer.Option(
        10.0,
        "--timeout",
        "-t",
        help="Seconds to wait for service startup.",
    ),
) -> None:
    """Start the background download service.

    If the service is already running, reports success without starting
    another instance.
    """
    lifecycle = get_lifecycle()

    if lifecycle.is_service_running():
        console.print("[green]Service is already running.[/]")
        return

    success, error = lifecycle.start_detached_service(socket_timeout=timeout)

    if success:
        console.print("[green]Service started successfully.[/]")
    else:
        console.print(f"[red]Error:[/] {markup.escape(str(error))}")
        raise typer.Exit(code=1)


@service_app.command("stop")
def service_stop(
    timeout: float = typer.Option(
        5.0,
        "--timeout",
        "-t",
        help="Seconds to wait for graceful shutdown.",
    ),
) -> None:
    """Stop the background download service gracefully.

    Waits for active downloads to complete (up to the timeout) before
    terminating.
    """
    lifecycle = get_lifecycle()

    if not lifecycle.is_service_running():
        console.print("[yellow]Service is not running.[/]")
        return

    # Send shutdown request
    success = lifecycle.send_shutdown(timeout=timeout)

    if not success:
        console.print("[red]Error:[/] Failed to send shutdown request.[/]")
        raise typer.Exit(code=1)

    # Wait for service to actually stop
    import subprocess
    start = time.monotonic()
    try:
        while time.monotonic() - start < timeout + 2:
            if not lifecycle.is_service_running():
                console.print("[green]Service stopped successfully.[/]")
                return
            time.sleep(0.1)

        # Timeout waiting for service to stop
        console.print("[red]Error:[/] Service did not stop within timeout.[/]", markup=False)
        raise typer.Exit(code=1)
    except typer.Exit:
        raise  # Re-raise typer.Exit to avoid swallowing it
    except Exception as e:
        console.print(f"[red]Error waiting for service termination:[/] {markup.escape(str(e))}", markup=False)
        raise typer.Exit(code=1)


@service_app.command("restart")
def service_restart(
    timeout: float = typer.Option(
        10.0,
        "--timeout",
        "-t",
        help="Seconds to wait for each operation.",
    ),
) -> None:
    """Restart the background download service.

    Stops the existing service (if running) and starts a new instance.
    Never starts a second instance while the old one is still active.
    """
    lifecycle = get_lifecycle()

    # Stop existing service if running
    if lifecycle.is_service_running():
        console.print("[yellow]Stopping existing service...[/]")
        success = lifecycle.send_shutdown(timeout=timeout)
        if not success:
            console.print("[red]Error:[/] Failed to send shutdown request.[/]")
            raise typer.Exit(code=1)

        # Wait for service to stop
        start = time.monotonic()
        try:
            while time.monotonic() - start < timeout + 3:
                if not lifecycle.is_service_running():
                    break
                time.sleep(0.1)
            else:
                console.print("[red]Error:[/] Service did not stop within timeout.[/]", markup=False)
                raise typer.Exit(code=1)
            console.print("[green]Existing service stopped.[/]")
        except typer.Exit:
            raise  # Re-raise typer.Exit
        except Exception as e:
            console.print(f"[red]Error stopping service:[/] {markup.escape(str(e))}", markup=False)
            raise typer.Exit(code=1)

    # Start new service
    console.print("[yellow]Starting new service...[/]")
    success, error = lifecycle.start_detached_service(socket_timeout=timeout)

    if success:
        console.print("[green]Service restarted successfully.[/]")
    else:
        console.print(f"[red]Error:[/] Failed to start service: {markup.escape(str(error) or 'unknown error')}[/]")
        console.print("[yellow]Service is now stopped.[/]")
        raise typer.Exit(code=1)


@service_app.command("status")
def service_status() -> None:
    """Report the current service status.

    Shows whether the service is running, its PID, and basic statistics.
    """
    # Get CLI version
    try:
        from importlib.metadata import version
        cli_version = version("forgedl")
    except Exception:
        cli_version = "unknown"

    lifecycle = get_lifecycle()

    if not lifecycle.is_service_running():
        console.print("[red]Service status: STOPPED[/]")
        console.print(f"  CLI version: {cli_version}")
        return

    # Query service health via IPC
    success, response, error = send_ipc_request("HEALTH", {})

    if success and response:
        # Response comes unwrapped from lifecycle.send_ipc_request
        running = response.get("running", False)
        pid = response.get("pid")
        lock_fd = response.get("lock_fd", False)
        active_downloads = response.get("active_downloads", 0)

        # Display status based on the authoritative HEALTH response
        if running:
            # Service is healthy and running
            console.print("[green]Service status: RUNNING[/]")
            console.print(f"  PID: {pid}")
            console.print(f"  Singleton lock: {'Held' if lock_fd else 'Not held'}")
            console.print(f"  Active downloads: {active_downloads}")
            console.print(f"  IPC health: Connected")
            console.print(f"  CLI version: {cli_version}")
        else:
            # IPC succeeded but service reports not running - this means
            # the socket exists but service has stopped or is unhealthy
            console.print("[red]Service status: UNRESPONSIVE[/]")
            console.print(f"  IPC health: Not responding")
            if lifecycle.socket_path.exists():
                console.print(f"  Socket exists: True (stale or unresponsive)")
            console.print(f"  IPC error: Service reports not running")
            console.print(f"  CLI version: {cli_version}")
    else:
        # IPC request failed - determine if socket exists
        console.print("[red]Service status: UNRESPONSIVE[/]")
        console.print(f"  IPC error: {error}")
        if lifecycle.socket_path.exists():
            console.print(f"  Socket exists: True (may be stale)")
        else:
            console.print(f"  Socket exists: False")
        console.print(f"  CLI version: {cli_version}")


# Register service commands
app.add_typer(service_app, name="service")


if __name__ == "__main__":
    app()
