"""Command-line interface for Forge-DL.

The commands parse their arguments, call the client API (:mod:`forgedl.api`)
and print what it returns.
"""

import logging
import math
import re
import sys
from pathlib import Path
from typing import NoReturn

import typer
from rich import filesize
from rich.cells import cell_len
from rich.console import Console
from rich.measure import Measurement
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
from rich.text import Text

from . import api, logs
from .downloader import DownloadManager  # noqa: F401  (tests patch cli.DownloadManager)
from .markup import escape as _escape
from .models import ChunkStatus
from .progress import DownloadProgress
from .utils import format_time, is_http_url, read_url_file


def _hide_flag_types() -> None:
    """Show no type after a flag in ``--help``.

    Typer 0.29's Rich help puts a type after every option, so each flag reads
    ``--watch -w <bool>`` though it takes no value; its plain help leaves the
    type out for a flag or a count. Rich help is made to do the same, for
    Typer's own ``--help`` and completion flags as well as ours. A Typer
    without ``TyperOption.display_type_rich`` is left as it is.
    """
    option = getattr(getattr(typer, "core", None), "TyperOption", None)
    shown = getattr(option, "display_type_rich", None)
    if shown is None or getattr(shown, "_forgedl_flags_hidden", False):
        return

    def display_type_rich(self, ctx):
        if getattr(self, "is_flag", False) or getattr(self, "count", False):
            return None
        return shown(self, ctx)

    display_type_rich._forgedl_flags_hidden = True
    option.display_type_rich = display_type_rich


_hide_flag_types()

app = typer.Typer(
    name="forgedl",
    help="A simple and reliable command-line download manager.",
    no_args_is_help=True,
)

console = Console()

# The CLI's own warnings (a stream event it could not ask again for), as the
# library's: printed on standard error (forgedl.logs).
logger = logging.getLogger(__name__)

# The service's requests, each sent on a connection of its own.
client = api.ServiceAPI()


def _print_version(value: bool) -> None:
    """Print forgedl's version and exit (``forgedl --version``).

    The version is the installed package's (:func:`forgedl.api.client_version`),
    whose one source is ``pyproject.toml``.
    """
    if value:
        typer.echo(f"forgedl {api.client_version()}")
        raise typer.Exit()


@app.callback()
def _forgedl(
    version: bool = typer.Option(
        False,
        "--version",
        callback=_print_version,
        is_eager=True,
        help="Print forgedl's version and exit.",
    ),
) -> None:
    """A simple and reliable command-line download manager."""


def _fail(exc: api.ServiceError) -> NoReturn:
    """Print an operation's error and exit with code 1."""
    console.print(f"[red]Error:[/] {_escape(str(exc))}")
    raise typer.Exit(code=1) from exc


def _can_ask() -> bool:
    """Whether there is a terminal to ask in: standard input is one."""
    try:
        return sys.stdin is not None and sys.stdin.isatty()
    except (AttributeError, ValueError):  # no stdin of a file's kind, or closed
        return False


def _ask_first(verb: str, count: int | None = None) -> None:
    """Ask before a command acts on many downloads (``flush``, the ``--all``
    forms), unless given ``--yes``: "Delete them? [y/N]". Return on a yes.

    ``verb`` is what the command does to them ("Delete"); ``count`` how many
    it names (None: not counted), 1 asking of "it". A no or an empty answer
    ends the command with nothing done, exit 0. With no terminal to ask in
    (standard input is not one) nothing is asked: the command says ``--yes``
    is needed and exits 1, as it does for an answer cut short (end of input,
    Ctrl-C). Either way it has changed nothing.
    """
    them = "it" if count == 1 else "them"
    if not _can_ask():
        console.print(
            "[red]Error:[/] Nothing was done: there is no terminal to ask in. "
            f"Use --yes to {verb.lower()} {them} without asking."
        )
        raise typer.Exit(code=1)
    try:
        agreed = typer.confirm(f"{verb} {them}?", default=False)
    except typer.Abort:
        console.print()
        console.print("Nothing was done.")
        raise typer.Exit(code=1) from None
    if not agreed:
        console.print("Nothing was done.")
        raise typer.Exit(code=0)


def _ask_before_all(description: str, verb: str) -> None:
    """Ask before an ``--all`` form acts, without ``--yes``: its one-line
    ``description``, then :func:`_ask_first`. The downloads are not listed, so
    nothing is fetched for it; a service that is not running is said first."""
    if not api.is_running():
        _fail(api.ServiceNotRunning(api.NOT_RUNNING))
    console.print(f"[yellow]{description}[/]")
    _ask_first(verb)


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
                f"ID {download_id}: {_escape(progress.filename)}",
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
            f"[{status_style}]{_escape(status_text)}"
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


class ServiceSpeedColumn(TransferSpeedColumn):
    """A watched download's speed as the service measures it.

    The stream carries each download's speed (``speed_bytes_per_sec``, the one
    the app shows), held in the task's ``speed`` field. Rich's own estimate
    needs two updates of the bar before it has one, so it showed ``?`` at a
    download's first bytes, and it holds its last value while no byte
    arrives; it stands in only for a completed download (``speed`` is
    ``None``), as its average. A download with bytes and a speed of nothing
    has stalled or stopped, and shows it; one with no bytes yet shows ``?``.
    """

    def render(self, task) -> Text:
        speed = task.fields.get("speed")
        if speed is None:
            speed = task.finished_speed or task.speed
        elif not speed and not task.completed:
            speed = None
        if speed is None:
            return Text("?", style="progress.data.speed")
        return Text(
            f"{filesize.decimal(int(speed))}/s", style="progress.data.speed"
        )


class WatchPercentageColumn(TaskProgressColumn):
    """A watched download's percentage. Rich's gives 0% for a total of 0
    while its bar is full, so a download of 0 bytes ended at ``0/0 bytes``
    and 0% though it completed; all of its 0 bytes are there, so it shows
    100%, as its bar does."""

    def render(self, task) -> Text:
        if task.total == 0:
            return Text("100%", style="progress.percentage", justify=self.justify)
        return super().render(task)


class WatchProgressHandler:
    """Handles live progress display for watched downloads.

    It subscribes to the service's event stream through the client API's
    :class:`~forgedl.api.EventStream`: the typed stream the
    interactive app reads too (:mod:`forgedl.service.events`), a snapshot of
    every download and then each change. A watched download's bar follows its
    ``progress`` events, with the speed the service measured
    (:class:`ServiceSpeedColumn`); ``completed`` or ``verified`` finishes it,
    ``cancelled`` ends it as cancelled, and ``error`` or ``removed`` ends it as
    failed. A gap in the stream's sequence numbers asks the service for a
    fresh snapshot.
    """

    # How long one read_events() call waits for the next event.
    EVENT_WAIT = 1.0
    # How long the subscribe request waits for its reply.
    SUBSCRIBE_TIMEOUT = 5.0

    _DONE = ("completed", "verified")
    _CANCELLED = "cancelled"
    _FAILED = ("failed",)

    def __init__(self, console: Console, socket_path: Path):
        from .service.events import StreamState

        self.console = console
        self.socket_path = socket_path
        self.progress = Progress(
            TextColumn("[progress.description]{task.description}"),
            BarColumn(),
            DownloadColumn(),
            ServiceSpeedColumn(),
            WatchPercentageColumn(),
            console=console,
            disable=False,
        )
        self.download_tasks: dict[int, int] = {}
        self.download_info: dict[int, dict] = {}
        self.completed_downloads: set[int] = set()
        self.error_downloads: set[int] = set()
        self.cancelled_downloads: set[int] = set()
        # The connection: the client API's event stream. (The name is from
        # when the handler opened a socket of its own.)
        self._socket: api.EventStream | None = None
        self._running = False
        # The downloads as the stream shows them.
        self._stream = StreamState()

    def connect(self) -> bool:
        """Connect to the service IPC socket and subscribe to its stream."""
        try:
            self._socket = api.EventStream.open(
                self.socket_path,
                connect_timeout=0.5,
                timeout=self.SUBSCRIBE_TIMEOUT,
            )
        except api.ServiceError:
            return False
        return True

    def disconnect(self) -> None:
        """Disconnect from the service IPC socket."""
        if self._socket is not None:
            self._socket.disconnect()
            self._socket = None

    def is_connected(self) -> bool:
        """Whether the connection to the service is still up."""
        return self._socket is not None and self._socket.is_connected()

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
            # A display that fails to stop must not keep the watch connected.
            logger.warning("Could not stop the progress display", exc_info=True)
        self.disconnect()

    async def read_events(self, download_ids: set[int] | None = None) -> None:
        """Read and process events from the service.

        Returns when no event arrives within ``EVENT_WAIT`` seconds, so the
        caller can look at what finished; call it again to go on.

        Args:
            download_ids: Set of download IDs to watch. If None, watch all.
        """
        if self._socket is None:
            return

        while self._running:
            message = self._socket.read_event(timeout=self.EVENT_WAIT)
            if message is None:
                break
            self.handle_message(message, download_ids)

    def handle_message(self, message: dict, download_ids: set[int] | None) -> None:
        """Apply one message of the stream and show what it changed.

        Args:
            message: One event as the service sent it.
            download_ids: Set of download IDs to watch. If None, watch all.
        """
        from .service.events import Outcome

        outcome = self._stream.receive(message)
        if outcome is Outcome.GAP:
            # An event was lost: subscribing again brings a fresh snapshot.
            if self._socket is not None:
                try:
                    self._socket.subscribe(timeout=self.SUBSCRIBE_TIMEOUT)
                except api.ServiceError as exc:
                    # No fresh snapshot comes: the bars stay where they are.
                    logger.warning("Could not ask the service for a fresh snapshot: %s", exc)
            return
        if outcome is Outcome.APPLIED:
            self._show(download_ids)

    def _show(self, download_ids: set[int] | None) -> None:
        """Bring each watched download's bar up to the stream's state."""
        watched = set(self._stream.downloads) if download_ids is None else download_ids
        for download_id in sorted(watched):
            if download_id in self.finished_downloads:
                continue
            download = self._stream.downloads.get(download_id)
            if download is None:
                # The stream holds every download, so one it lacks was removed.
                self._finish_failed(download_id, "removed")
                continue

            filename = Path(download.output_path).name or f"ID {download_id}"
            # A completed download's speed is Rich's average of its bytes
            # (ServiceSpeedColumn); any other's is the one the service measures.
            speed = (
                None if download.status in self._DONE else download.speed_bytes_per_sec
            )
            task_id = self.download_tasks.get(download_id)
            if task_id is None:
                task_id = self.progress.add_task(
                    f"ID {download_id}: {_escape(filename)}",
                    total=download.total_bytes,
                    completed=download.downloaded_bytes,
                    speed=speed,
                )
                self.download_tasks[download_id] = task_id
                self.download_info[download_id] = {
                    "filename": filename,
                    "total_bytes": download.total_bytes,
                    "downloaded_bytes": download.downloaded_bytes,
                }
            else:
                self.progress.update(
                    task_id,
                    completed=download.downloaded_bytes,
                    total=download.total_bytes,
                    speed=speed,
                )
                info = self.download_info[download_id]
                info["downloaded_bytes"] = download.downloaded_bytes
                info["total_bytes"] = download.total_bytes

            if download.status in self._DONE:
                total = download.total_bytes or download.downloaded_bytes
                self.progress.update(task_id, completed=total, total=total)
                self.completed_downloads.add(download_id)
            elif download.status == self._CANCELLED:
                self._finish_cancelled(download_id)
            elif download.status in self._FAILED:
                self._finish_failed(download_id, download.error or download.status)

    @property
    def finished_downloads(self) -> set[int]:
        """The watched downloads whose bars have ended, however they ended."""
        return self.completed_downloads | self.error_downloads | self.cancelled_downloads

    def paused(self, download_ids: set[int]) -> set[int]:
        """Those of ``download_ids`` the stream last showed paused, as a
        service stop leaves the downloads it stops."""
        downloads = self._stream.downloads
        return {
            download_id
            for download_id in download_ids
            if download_id in downloads and downloads[download_id].status == "paused"
        }

    def _finish_failed(self, download_id: int, reason: str) -> None:
        """End a watched download's bar as failed."""
        self._end(download_id, f"ID {download_id}: [red]FAILED: {_escape(reason[:30])}")
        self.error_downloads.add(download_id)

    def _finish_cancelled(self, download_id: int) -> None:
        """End a watched download's bar as cancelled, in the grey the app's
        dashboard gives a cancelled download: a cancel, from this terminal or
        another, is not a failure."""
        self._end(download_id, f"ID {download_id}: [grey70]CANCELLED")
        self.cancelled_downloads.add(download_id)

    def _end(self, download_id: int, description: str) -> None:
        """Give a watched download's bar its last description."""
        task_id = self.download_tasks.get(download_id)
        if task_id is None:
            self.download_tasks[download_id] = self.progress.add_task(
                description, total=1, completed=1
            )
        else:
            self.progress.update(task_id, description=description)


def _say_connection_lost(paused: set[int], unfinished: set[int]) -> None:
    """Say that the watch lost the service, and what became of the watched
    downloads that had not ended: a stop pauses those it stops before it
    closes the connection, so the stream's last word on them is ``paused``;
    the others were running when it went quiet."""
    message = "[yellow]Lost the connection to the service."
    if paused:
        message += (
            f" Paused, not running: {_ids(paused)}. [cyan]forgedl resume <ID>[/]"
            " continues one once a service runs again."
        )
    running = unfinished - paused
    if running and paused:
        message += f" Still running in background: {_ids(running)}."
    elif running:
        message += " Downloads continue running in background."
    console.print(message + "[/]", highlight=False)


def _ids(download_ids: set[int]) -> str:
    return ", ".join(f"ID {download_id}" for download_id in sorted(download_ids))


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
        help=(
            "Destination file path for a single download, or an existing "
            "folder to save it in under the URL's file name."
        ),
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
        console.print(f"[red]Error:[/] {_escape(str(exc))}")
        raise typer.Exit(code=1) from exc

    # Unless -o names an absolute path, the file is saved in this folder (#37):
    # one deleted under the command names none, which is said once, before
    # the service is started.
    try:
        api.absolute_path(output if output is not None else Path("."))
    except api.FolderGone as exc:
        console.print(f"[red]Error:[/] {_escape(str(exc))}")
        raise typer.Exit(code=1) from exc

    # Ensure service is running, start if necessary
    lifecycle = api.get_lifecycle()

    try:
        api.ensure_service(lifecycle, settle=api.START_SETTLE)
    except api.ServiceStartFailed as exc:
        console.print(
            "[red]Error:[/] Could not start background service: "
            f"{_escape(str(exc))}"
        )
        raise typer.Exit(code=1) from exc

    # Submit all URLs through IPC to the service
    if not api.is_running(lifecycle):
        console.print("[red]Error:[/] Service is not running. Start the background service first.")
        raise typer.Exit(code=1)

    # No highlighter: Rich's default one reads 'download(s)' as a call and
    # shows 'download' in bold magenta and its brackets in bold.
    console.print(
        f"Submitting [cyan]{len(urls)}[/] download(s) to background service.",
        highlight=False,
    )
    console.print()

    # Submit each URL through IPC to the service
    submitted_ids = []
    failed = 0

    for url in urls:
        # --output names a single URL's file, or a folder to save it in.
        # Without it the file is saved under the URL's name in this folder, as
        # with "-o .": this folder is sent, never the name, which the service
        # would read as a folder to save in when one of that name was there.
        # add() sends either absolute, since the service runs in a folder of
        # its own (#37).
        output_path = output if output is not None else Path(".")
        try:
            added = client.add(url, output_path)
        except api.ServiceError as exc:
            failed += 1
            console.print(
                f"[red]Failed[/]     "
                f"{_escape(url)}: {_escape(str(exc))}"
            )
            continue

        submitted_ids.append(added.download_id)
        console.print(
            f"[green]Submitted[/]  "
            f"ID {added.download_id}: {_escape(url)}  →  "
            f"{_escape(str(added.output_path))}"
        )
        # Saved under a free name: another download holds the URL's (#41).
        if added.note:
            console.print(
                f"           [yellow]{_escape(added.note)}[/]", highlight=False
            )

    console.print()

    if submitted_ids:
        console.print(
            f"Submitted: [green]{len(submitted_ids)}[/]  "
            f"Failed: [red]{failed}[/]"
        )
        console.print()
        # No highlighter: Rich's default one reads the text from the first '<'
        # to the last '>' as one XML tag and bolds parts of each '<ID>'.
        console.print(
            "Use [cyan]forgedl list[/] to view download status, or "
            "[cyan]forgedl info <ID>[/] for details.",
            highlight=False,
        )
        console.print(
            "Use [cyan]forgedl pause <ID>[/], [cyan]forgedl resume <ID>[/], "
            "or [cyan]forgedl cancel <ID>[/] to manage downloads.",
            highlight=False,
        )

    if failed > 0:
        raise typer.Exit(code=1)

    # If --watch is enabled, display live progress
    if watch:
        if not submitted_ids:
            console.print("[yellow]No downloads to watch.[/]")
            return

        import asyncio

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
                    # Read before the call: once the connection is gone, the
                    # call below drains every event that arrived before it.
                    connected = watch_handler.is_connected()
                    try:
                        await asyncio.wait_for(
                            watch_handler.read_events(watch_ids),
                            timeout=0.5
                        )
                    except asyncio.TimeoutError:
                        pass
                    except Exception as exc:
                        # An error ends the watch, not the downloads.
                        logger.debug("The watch failed", exc_info=True)
                        console.print(
                            f"[red]Watch stopped:[/] {_escape(str(exc))}. "
                            "Downloads continue running in background."
                        )
                        break

                    # The downloads that completed, failed or were cancelled.
                    finished_ids |= watch_handler.finished_downloads

                    if not connected and finished_ids != watch_ids:
                        # The service closed the connection: no more events.
                        _say_connection_lost(
                            watch_handler.paused(watch_ids - finished_ids),
                            watch_ids - finished_ids,
                        )
                        break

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
            loop.run_until_complete(loop.shutdown_asyncgens())
            loop.close()

        return

    return


class _PathCell:
    """A path in a table cell, wrapped after a ``/`` where the column is too
    narrow for it, so its file name stays whole on a line of its own when it
    fits; a part longer than the column wraps as any text does.

    Rich cuts a long word at the column's end, and a path has no space to
    wrap at: at 80 columns ``list`` showed every destination, an absolute
    path since #37, as ``/home/me/Downloads/ubun…``, the file names hidden.
    """

    def __init__(self, path: str) -> None:
        self.path = path
        # Each folder with its '/', then the name.
        self.parts = re.findall(r"[^/]*/|[^/]+", path) or [path]

    def __rich_measure__(self, console, options) -> Measurement:
        # As a text's: its longest part at least, all of it at most.
        return Measurement(
            max(cell_len(part) for part in self.parts), cell_len(self.path)
        ).clamp(max_width=options.max_width)

    def __rich_console__(self, console, options):
        lines = [""]
        for part in self.parts:
            if lines[-1] and cell_len(lines[-1] + part) > options.max_width:
                lines.append("")
            lines[-1] += part
        yield Text("\n".join(lines), overflow="fold")


@app.command(name="list")
def list_downloads() -> None:
    """Display download history."""

    if not api.is_running():
        console.print("[red]Error:[/] Service is not running. Start the background service first.")
        raise typer.Exit(code=1)

    try:
        downloads = client.list_downloads()
    except api.ServiceError as exc:
        _fail(exc)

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
        # Determine integrity status: a verify that failed is never shown
        # verified, even when an earlier one passed.
        if item.verification_error:
            integrity = "[red]✗[/]"
        elif item.verified_at:
            integrity = "[green]✓[/]"
        elif item.status in ('completed', 'completed'):
            integrity = "[yellow]?[/]"
        else:
            integrity = "[dim]-[/]"

        total = (
            f"{item.downloaded_bytes:,}" if item.total_bytes is None
            else f"{item.total_bytes:,}"
        )

        table.add_row(
            str(item.id),
            _escape(item.status),
            integrity,
            f"{item.downloaded_bytes:,}",
            total,
            _PathCell(item.output_path),
        )

    console.print(table)


@app.command(name="info")
def info(
    download_id: int = typer.Argument(
        ...,
        help="Download ID.",
    ),
) -> None:
    """Display details of a specific download."""

    if not api.is_running():
        console.print("[red]Error:[/] Service is not running. Start the background service first.")
        raise typer.Exit(code=1)

    try:
        item = client.info(download_id)
    except api.DownloadNotFound as exc:
        console.print(
            f"[red]Download ID {download_id} not found.[/]"
        )
        raise typer.Exit(code=1) from exc
    except api.ServiceError as exc:
        _fail(exc)

    console.print(f"[bold]Download ID:[/] {item.id}")
    console.print(f"[bold]URL:[/] {_escape(item.url)}")
    console.print(f"[bold]Destination:[/] {_escape(item.output_path)}")
    console.print(f"[bold]Status:[/] {_escape(item.status)}")
    console.print(f"[bold]Downloaded:[/] {item.downloaded_bytes:,} bytes")

    if item.total_bytes is not None:
        console.print(
            f"[bold]Total:[/] {item.total_bytes:,} bytes"
        )
    else:
        console.print("[bold]Total:[/] Unknown")

    console.print(f"[bold]Error:[/] {_escape(item.error or 'None')}")
    console.print(f"[bold]Created:[/] {format_time(item.created_at)}")
    console.print(f"[bold]Updated:[/] {format_time(item.updated_at)}")

    # Verification info: a verify that failed shows why, never VERIFIED, even
    # when an earlier one passed, and the expected SHA-256 the download keeps,
    # which the next verify compares with.
    if item.verification_error:
        console.print("\n[bold]Verification:[/]")
        console.print("  Status: [red]FAILED[/]")
        console.print(f"  Verification error: {_escape(str(item.verification_error))}")
        if item.expected_sha256:
            console.print(f"  Expected SHA-256: {_escape(item.expected_sha256)}")
        if item.verified_at:
            console.print(f"  Last passed: {format_time(item.verified_at)}")
    elif item.verified_at:
        console.print("\n[bold]Verification:[/]")
        console.print("  Status: [green]VERIFIED[/]")
        console.print(f"  Verified at: {format_time(item.verified_at)}")

        if item.sha256:
            console.print(f"  SHA-256: {_escape(item.sha256)}")

        # A verified file of 0 bytes has a size too (#90).
        if item.actual_size is not None:
            console.print(f"  Actual size: {item.actual_size:,} bytes")

        if item.sha256 and item.expected_sha256:
            if item.sha256 == item.expected_sha256:
                console.print("  Checksum match: [green]YES[/]")
            else:
                console.print("  Checksum match: [red]NO[/]")
                console.print(f"  Expected: {_escape(item.expected_sha256)}")
    else:
        console.print("\n[dim]Verification: Not performed[/]")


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
        help="Delete without asking; without it, flush asks first.",
    ),
) -> None:
    """Delete download records from the database.

    Lists the records it would delete and asks first (default no), unless
    given --yes; with no terminal to ask in it needs --yes, and exits 1.
    With --all, running and queued downloads are cancelled first, and their
    records go once they have stopped. Each record deleted takes its chunk
    files with it. Does not delete the actual downloaded files.
    """
    if not api.is_running():
        console.print("[red]Error:[/] Service is not running. Start the background service first.")
        raise typer.Exit(code=1)

    # Validate conflicting options
    if delete_all and completed:
        console.print("[red]Error:[/] --all and --completed are mutually exclusive. Use --all to delete everything, or --completed for finished downloads only.")
        raise typer.Exit(code=1)

    if delete_all:
        # --all deletes EVERYTHING, show warning
        console.print(
            "[yellow]WARNING: This will delete ALL download records, including "
            "active downloads: running and queued ones are cancelled first.[/]"
        )

    # --all: every download; otherwise (--completed is the default) the
    # completed, verified, cancelled and failed ones. A list that could not be
    # read is an error, not nothing to delete.
    try:
        downloads = client.flushable(delete_all=delete_all)
    except api.ServiceError as exc:
        _fail(exc)

    if not downloads:
        console.print("[yellow]No downloads to delete.[/]")
        return

    download_ids = [d.id for d in downloads]

    # Confirmation prompt: only a yes deletes.
    if not yes:
        plural = "s" if len(download_ids) != 1 else ""
        console.print(f"[yellow]About to delete {len(download_ids)} download record{plural}.[/]")
        if download_ids:
            for d in downloads[:5]:  # Show first 5
                console.print(f"  ID {d.id}: {_escape(d.status)}")
            if len(download_ids) > 5:
                console.print(f"  ... and {len(download_ids) - 5} more")
        _ask_first("Delete", len(download_ids))

    # Send delete request to service: it cancels a running or queued download
    # and waits for it to stop before deleting its record.
    try:
        deleted_count = client.delete(download_ids)
    except api.ServiceError as exc:
        _fail(exc)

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
        help="With --all: pause without asking; without it, pause --all asks first.",
    ),
) -> None:
    """Pause a download that is pending or downloading.

    The download can be resumed later with 'resume'. A download in another
    state is refused, and the command exits 1.

    Use --all to pause all actively downloading downloads. It asks first
    (default no), unless given --yes; with no terminal to ask in it needs
    --yes, and exits 1.
    """
    # Handle bulk pause with --all
    if all:
        if not yes:
            _ask_before_all(
                "This will pause all actively downloading downloads.", "Pause"
            )
        _bulk_pause()
        return

    if download_id is None:
        console.print("[red]Error:[/] Either provide a download ID or use --all")
        raise typer.Exit(code=1)

    try:
        result = client.pause(download_id)
    except api.ServiceError as exc:
        _fail(exc)

    if result.status is not None:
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
        help="With --all: resume without asking; without it, resume --all asks first.",
    ),
) -> None:
    """Resume a paused download.

    Preserves existing chunks and continues downloading. A download in
    another state is refused, and the command exits 1.

    Use --all to resume all eligible paused downloads. It asks first
    (default no), unless given --yes; with no terminal to ask in it needs
    --yes, and exits 1.
    """
    # Handle bulk resume with --all
    if all:
        if not yes:
            _ask_before_all("This will resume all eligible paused downloads.", "Resume")
        _bulk_resume()
        return

    if download_id is None:
        console.print("[red]Error:[/] Either provide a download ID or use --all")
        raise typer.Exit(code=1)

    try:
        result = client.resume(download_id)
    except api.ServiceError as exc:
        _fail(exc)

    if result.status is not None:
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
    """Cancel a download that is pending, downloading or paused.

    Cancels the download and cleans up associated resources. A download in
    another state is refused, and the command exits 1.
    """
    try:
        result = client.cancel(download_id)
    except api.ServiceError as exc:
        _fail(exc)

    if result.status is not None:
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
        help="With --all: retry without asking; without it, retry --all asks first.",
    ),
) -> None:
    """Retry a failed or cancelled download.

    A download in another state is refused, and the command exits 1.

    Use --all to retry all eligible downloads. It asks first (default no),
    unless given --yes; with no terminal to ask in it needs --yes, and exits 1.
    """
    # Handle bulk retry with --all
    if all:
        if not yes:
            _ask_before_all(
                "This will retry all eligible downloads (failed or cancelled).", "Retry"
            )
        _bulk_retry()
        return

    if download_id is None:
        console.print("[red]Error:[/] Either provide a download ID or use --all")
        raise typer.Exit(code=1)

    try:
        result = client.retry(download_id)
    except api.ServiceRefused as exc:
        console.print(f"[red]Error:[/] {_escape(str(exc))}")
        # Check for conflict error (destination file exists)
        if exc.code == 409:
            console.print("[yellow]Resolve the conflict and retry again.[/]")
        raise typer.Exit(code=1) from exc
    except api.ServiceError as exc:
        _fail(exc)

    if result.status is not None:
        console.print(f"[green]Scheduled retry for download {download_id}[/]")
    else:
        console.print("[yellow]Download may not be in a retryable state[/]")


# What verify --all checks, as its help and its question say it. One a verify
# failed after its transfer completed had a file of its own, so it is checked
# again however its file is now (#65).
VERIFY_ALL = (
    "every completed, verified, failed or cancelled download; one whose transfer "
    "failed or was cancelled with no file of its own is skipped, and one that "
    "failed a verify after its transfer completed is checked again."
)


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
        help=f"Verify {VERIFY_ALL}",
    ),
    expected_sha256: str | None = typer.Option(
        None,
        "--expected-sha256",
        "-e",
        help=(
            "The SHA-256 the file must have, 64 hexadecimal characters; "
            "the download keeps it for later verifies."
        ),
    ),
    yes: bool = typer.Option(
        False,
        "--yes",
        "-y",
        help="With --all: verify without asking; without it, verify --all asks first.",
    ),
) -> None:
    """Verify a completed download's integrity.

    Performs integrity verification including:
    - File existence check
    - File size verification
    - SHA-256 hash calculation and comparison

    Use --expected-sha256 to give the SHA-256 the file must have. The download
    keeps it, even when that verify fails: a later verify without one compares
    the file with it, until another is given. With none given to this or an
    earlier verify, the file is compared with the SHA-256 of its last passing
    verify.

    Use --all to verify all eligible downloads. It asks first (default no),
    unless given --yes; with no terminal to ask in it needs --yes, and exits 1.

    Exits 1 when a verification fails.
    """
    # Handle bulk verify with --all
    if all:
        if not yes:
            _ask_before_all(f"This will verify {VERIFY_ALL}", "Verify")
        _bulk_verify()
        return

    if download_id is None:
        console.print("[red]Error:[/] Either provide a download ID or use --all")
        raise typer.Exit(code=1)

    # 1) Request transmitted successfully (IPC acknowledged).
    try:
        result = client.verify(download_id, expected_sha256)
    except api.ServiceRefused as exc:
        # 2) Request accepted but the service rejected it (bad ID, bad state,
        #    malformed checksum, execution failure, etc.).
        if exc.code == 404:
            console.print(f"[red]Verification Error:[/] Download ID {download_id} not found.")
        elif exc.code == 409:
            # The download failed before writing a file: the one at its
            # destination is not its own (#76).
            console.print(f"[red]Verification Error:[/] {_escape(str(exc))}")
            console.print(
                "[yellow]Retry the download once the file at its destination is "
                "moved or deleted.[/]"
            )
        else:
            console.print(f"[red]Verification Error:[/] {_escape(str(exc))}")
        raise typer.Exit(code=1) from exc
    except api.ServiceError as exc:
        _fail(exc)

    # 3) Request accepted. Distinguish queued vs completed outcomes.
    if result.in_progress:
        console.print(
            f"[yellow]Verification queued for download {download_id}[/] "
            f"(result will be available via [cyan]info {download_id}[/])."
        )
        return

    if result.already_verified:
        console.print(f"[green]✓ Download {download_id} was already verified.[/]")
        if result.sha256:
            console.print(f"  SHA-256: {_escape(result.sha256)}")
        return

    if result.verified is not None:
        if result.verified:
            console.print(f"[green]✓ Download {download_id} verified successfully.[/]")
            if result.sha256:
                console.print(f"  SHA-256: {_escape(result.sha256)}")
            if result.actual_size is not None:
                console.print(f"  Size: {result.actual_size:,} bytes")
            if result.verified_at:
                console.print(f"  Verified at: {format_time(result.verified_at)}")
            if result.existing_download_error:
                console.print(
                    "  [dim]Original download failure: "
                    f"{_escape(str(result.existing_download_error))}"
                )
        else:
            # Request accepted; execution completed but verification failed.
            verror = _escape(str(result.verification_error or "Verification failed"))
            console.print(f"[red]✗ Download {download_id} verification failed:[/] {verror}")
            if result.actual_size is not None:
                console.print(f"  Actual size: {result.actual_size:,} bytes")
            if result.sha256 and result.sha256_changed and result.stored_sha256:
                console.print(f"  Calculated SHA-256: {_escape(result.sha256)}")
                console.print(f"  Stored SHA-256:     {_escape(result.stored_sha256)}")
            elif result.sha256 and result.expected_sha256:
                console.print(f"  Calculated SHA-256: {_escape(result.sha256)}")
                console.print(
                    f"  Expected SHA-256:   {_escape(result.expected_sha256)}"
                )
            elif result.sha256:
                console.print(f"  SHA-256: {_escape(result.sha256)}")
            raise typer.Exit(code=1)
        return

    # 4) Fallback: we never reached a defined outcome. Never imply success just
    #    because transmission succeeded.
    console.print(
        f"[yellow]Verification request for download {download_id} was transmitted "
        f"but no outcome was returned.[/] Use [cyan]info {download_id}[/] to check."
    )


def _bulk_retry() -> None:
    """Perform bulk retry operation."""
    try:
        outcome = client.retry_all()
    except api.ServiceError as exc:
        _fail(exc)

    summary = outcome.summary

    console.print("Retrying eligible downloads...")
    console.print()

    for result in outcome.items:
        dl_id = result.download_id
        status = result.status
        if status == "submitted":
            console.print(f"ID {dl_id}: [green]Submitted[/]")
        elif status == "skipped":
            console.print(f"ID {dl_id}: [yellow]Skipped[/] — {_escape(str(result.reason))}")
        elif status == "failed":
            console.print(f"ID {dl_id}: [red]Failed[/] — {_escape(str(result.reason))}")

    console.print()
    console.print("Summary:")
    console.print(f"  Eligible: {summary.eligible}")
    console.print(f"  Submitted: {summary.submitted}")
    console.print(f"  Skipped: {summary.skipped}")
    console.print(f"  Failed: {summary.failed}")


def _bulk_resume() -> None:
    """Perform bulk resume operation."""
    try:
        outcome = client.resume_all()
    except api.ServiceError as exc:
        _fail(exc)

    summary = outcome.summary

    console.print("Resuming eligible downloads...")
    console.print()

    for result in outcome.items:
        dl_id = result.download_id
        status = result.status
        if status == "resumed":
            console.print(f"ID {dl_id}: [green]Resumed[/]")
        elif status == "skipped":
            console.print(f"ID {dl_id}: [yellow]Skipped[/] — {_escape(str(result.reason))}")
        elif status == "failed":
            console.print(f"ID {dl_id}: [red]Failed[/] — {_escape(str(result.reason))}")

    console.print()
    console.print("Summary:")
    console.print(f"  Eligible: {summary.eligible}")
    console.print(f"  Resumed: {summary.resumed}")
    console.print(f"  Skipped: {summary.skipped}")
    console.print(f"  Failed: {summary.failed}")


def _bulk_pause() -> None:
    """Perform bulk pause operation."""
    try:
        outcome = client.pause_all()
    except api.ServiceError as exc:
        _fail(exc)

    summary = outcome.summary

    console.print("Pausing eligible downloads...")
    console.print()

    for result in outcome.items:
        dl_id = result.download_id
        status = result.status
        if status == "paused":
            console.print(f"ID {dl_id}: [green]Paused[/]")
        elif status == "skipped":
            console.print(f"ID {dl_id}: [yellow]Skipped[/] — {_escape(str(result.reason))}")
        elif status == "failed":
            console.print(f"ID {dl_id}: [red]Failed[/] — {_escape(str(result.reason))}")

    console.print()
    console.print("Summary:")
    console.print(f"  Eligible: {summary.eligible}")
    console.print(f"  Paused: {summary.paused}")
    console.print(f"  Skipped: {summary.skipped}")
    console.print(f"  Failed: {summary.failed}")


def _bulk_verify() -> None:
    """Perform bulk verify operation."""
    try:
        outcome = client.verify_all()
    except api.ServiceError as exc:
        _fail(exc)

    summary = outcome.summary

    console.print("Verifying eligible downloads...")
    console.print()

    for result in outcome.items:
        dl_id = result.download_id
        if result.verified:
            sha256 = result.sha256 if result.sha256 is not None else "no checksum"
            size = result.size if result.size is not None else 0
            console.print(
                f"ID {dl_id}: [green]Verified[/] "
                f"(SHA-256: {_escape(str(sha256))}, Size: {size} bytes)"
            )
        elif result.status == "skipped":
            console.print(f"ID {dl_id}: [yellow]Skipped[/] — {_escape(str(result.reason))}")
        elif result.missing_file:
            console.print(f"ID {dl_id}: [red]Missing file[/] — destination does not exist")
        elif result.inaccessible:
            error = result.error if result.error is not None else "unknown"
            console.print(f"ID {dl_id}: [red]Inaccessible[/] — {_escape(str(error))}")
        elif result.size_mismatch:
            console.print(
                f"ID {dl_id}: [red]Size mismatch[/] — expected "
                f"{result.expected_size} bytes, the file has {result.size}"
            )
        elif result.checksum_mismatch:
            console.print(f"ID {dl_id}: [red]Checksum mismatch[/]")
            console.print(f"  Calculated: {_escape(str(result.sha256))}")
            console.print(f"  Expected:   {_escape(str(result.expected_sha256))}")
        elif result.sha256_changed:
            console.print(f"ID {dl_id}: [red]SHA-256 changed since the last verify[/]")
            console.print(f"  Calculated: {_escape(str(result.sha256))}")
            console.print(f"  Stored:     {_escape(str(result.stored_sha256))}")
        elif result.error:
            console.print(f"ID {dl_id}: [red]Error[/] — {_escape(str(result.error))}")
        else:
            console.print(f"ID {dl_id}: [red]Failed[/]")

    console.print()
    console.print("Summary:")
    console.print(f"  Verified: {summary.verified}")
    console.print(f"  Checksum mismatch: {summary.invalid_checksums}")
    console.print(f"  Size mismatch: {summary.size_mismatches}")
    console.print(f"  Missing files: {summary.missing_files}")
    console.print(f"  Inaccessible: {summary.inaccessible}")
    console.print(f"  Ineligible: {summary.ineligible}")
    console.print(f"  Skipped (no file): {summary.skipped}")
    console.print(f"  Errors: {summary.errors}")
    # A skipped download had no file to check, so it is not a failure.
    if any(
        not result.verified and result.status != "skipped" for result in outcome.items
    ):
        raise typer.Exit(code=1)


# Alias for test compatibility
flush_downloads = flush


# Service command group
service_app = typer.Typer(
    name="service",
    help="Manage the Forge-DL background download service.",
)


def _log_level(value: str | None) -> str | None:
    """Check a ``--log-level`` value; give it in lower case."""
    if value is None:
        return None
    try:
        logs.parse_level(value)
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc
    return value.strip().lower()


def _stop_seconds(value: float) -> float:
    """Check a stop's ``--timeout``: its ``min`` refuses one below 0 and nan;
    the service refuses inf too, so it is refused here, before any request."""
    if not math.isfinite(value):
        raise typer.BadParameter(f"{value} is not a number of seconds.")
    return value


def _start_seconds(value: float) -> float:
    """Check a start's ``--timeout``: a number of seconds more than 0. A start
    given 0 or less, or nan, fails before the service can answer; one given
    inf would wait for ever."""
    if not (math.isfinite(value) and value > 0):
        raise typer.BadParameter(f"{value} is not a number of seconds more than 0.")
    return value


LOG_LEVEL_HELP = (
    "What the service's log file keeps: debug, info (the default), warning "
    f"or error. The log is {logs.SERVICE_LOG_NAME} in the state folder "
    "($XDG_STATE_HOME/forgedl, by default ~/.local/state/forgedl)."
)


@service_app.command("start")
def service_start(
    timeout: float = typer.Option(
        api.START_TIMEOUT,
        "--timeout",
        "-t",
        callback=_start_seconds,
        help="Seconds to wait for service startup (more than 0).",
    ),
    log_level: str | None = typer.Option(
        None, "--log-level", help=LOG_LEVEL_HELP, callback=_log_level
    ),
) -> None:
    """Start the background download service.

    If the service is already running, reports success without starting
    another instance.
    """
    try:
        started = api.start_service(timeout, log_level=log_level)
    except api.ServiceStartFailed as exc:
        _fail(exc)

    if not started:
        console.print("[green]Service is already running.[/]")
        return

    console.print("[green]Service started successfully.[/]")


@service_app.command("stop")
def service_stop(
    timeout: float = typer.Option(
        api.SHUTDOWN_TIMEOUT,
        "--timeout",
        "-t",
        min=0.0,
        callback=_stop_seconds,
        help=(
            "Seconds to wait for graceful shutdown: the service lets running "
            "downloads finish that long, then pauses the rest."
        ),
    ),
) -> None:
    """Stop the background download service gracefully.

    Waits for active downloads to complete (up to the timeout), then pauses
    the rest and stops; `forgedl resume ID` continues one once a service runs
    again.
    """
    # Send shutdown request, then wait for service to actually stop
    try:
        stopped = api.stop_service(timeout)
    except api.ShutdownFailed as exc:
        console.print("[red]Error:[/] Failed to send shutdown request.")
        raise typer.Exit(code=1) from exc
    except api.StopTimeout as exc:
        # Timeout waiting for service to stop
        console.print("[red]Error:[/] Service did not stop within timeout.")
        raise typer.Exit(code=1) from exc
    except Exception as e:
        console.print(f"[red]Error waiting for service termination:[/] {_escape(str(e))}")
        raise typer.Exit(code=1) from e

    if not stopped:
        console.print("[yellow]Service is not running.[/]")
        return

    console.print("[green]Service stopped successfully.[/]")


@service_app.command("restart")
def service_restart(
    timeout: float = typer.Option(
        10.0,
        "--timeout",
        "-t",
        min=0.0,
        callback=_stop_seconds,
        help=(
            "Seconds the stop lets running downloads finish (as service stop's "
            "--timeout); the new service's start then waits that long, and at "
            f"least {api.START_TIMEOUT:g} seconds."
        ),
    ),
    log_level: str | None = typer.Option(
        None, "--log-level", help=LOG_LEVEL_HELP, callback=_log_level
    ),
) -> None:
    """Restart the background download service.

    Stops the existing service (if running) and starts a new instance.
    Never starts a second instance while the old one is still active.
    Downloads still running when the stop's wait ends are paused; `forgedl
    resume ID` continues one on the new service.
    """
    lifecycle = api.get_lifecycle()

    # Stop existing service if running
    if api.is_running(lifecycle):
        console.print("[yellow]Stopping existing service...[/]")
        try:
            api.stop_service(timeout, lifecycle)
        except api.ShutdownFailed as exc:
            console.print("[red]Error:[/] Failed to send shutdown request.")
            raise typer.Exit(code=1) from exc
        except api.StopTimeout as exc:
            console.print("[red]Error:[/] Service did not stop within timeout.")
            raise typer.Exit(code=1) from exc
        except Exception as e:
            console.print(f"[red]Error stopping service:[/] {_escape(str(e))}")
            raise typer.Exit(code=1) from e
        console.print("[green]Existing service stopped.[/]")

    # Start new service. A short --timeout shortens the stop, not the start: a
    # start needs its time, and the old service is gone by now.
    console.print("[yellow]Starting new service...[/]")
    try:
        api.start_service(
            max(timeout, api.START_TIMEOUT), lifecycle, log_level=log_level
        )
    except api.ServiceStartFailed as exc:
        console.print(
            "[red]Error:[/] Failed to start service: "
            f"{_escape(str(exc) or 'unknown error')}"
        )
        console.print("[yellow]Service is now stopped.[/]")
        raise typer.Exit(code=1) from exc

    console.print("[green]Service restarted successfully.[/]")


@service_app.command("status")
def service_status() -> None:
    """Report the current service status.

    Shows whether the service is running, its PID, and basic statistics.
    """
    status = api.service_status()
    cli_version = status.client_version

    if not status.running:
        console.print("[red]Service status: STOPPED[/]")
        console.print(f"  CLI version: {cli_version}")
        return

    health = status.health

    if health is not None:
        # Display status based on the authoritative HEALTH response
        if health.running:
            # Service is healthy and running
            console.print("[green]Service status: RUNNING[/]")
            console.print(f"  PID: {health.pid}")
            console.print(f"  Singleton lock: {'Held' if health.lock_held else 'Not held'}")
            console.print(f"  Active downloads: {health.active_downloads}")
            console.print("  IPC health: Connected")
            console.print(f"  CLI version: {cli_version}")
        else:
            # It answers, but a stop has begun: it waits for its running
            # downloads, then pauses the rest and exits. A later stop with a
            # shorter --timeout ends that wait sooner.
            console.print("[yellow]Service status: STOPPING[/]")
            console.print(f"  PID: {health.pid}")
            console.print(f"  Active downloads: {health.active_downloads}")
            if health.active_downloads:
                left = (
                    ""
                    if health.stop_in is None
                    else f", up to {math.ceil(health.stop_in)} s more"
                )
                console.print(f"  Waiting for them{left}, then pausing the rest")
                console.print(
                    "  To pause them now: [cyan]forgedl service stop -t 0[/]"
                )
            console.print("  IPC health: Connected")
            console.print(f"  CLI version: {cli_version}")
    else:
        # IPC request failed - determine if socket exists
        console.print("[red]Service status: UNRESPONSIVE[/]")
        console.print(f"  IPC error: {_escape(str(status.error))}")
        if status.socket_exists:
            console.print("  Socket exists: True (may be stale)")
        else:
            console.print("  Socket exists: False")
        console.print(f"  CLI version: {cli_version}")


# Register service commands
app.add_typer(service_app, name="service")


# Browser extension command group (#22)
browser_app = typer.Typer(
    name="browser",
    help="Send downloads from Firefox and the Chrome family to ForgeDL.",
    no_args_is_help=True,
)


@browser_app.command("install")
def browser_install(
    browsers: list[str] | None = typer.Option(
        None,
        "--browser",
        "-b",
        help=(
            "Only this browser (firefox, chrome, chromium, brave, edge or "
            "vivaldi); give it again for another. By default: each one installed."
        ),
        metavar="NAME",
        show_default=False,
    ),
    no_open: bool = typer.Option(
        False,
        "--no-open",
        help="Register the helper only; open no browser.",
    ),
    xpi: Path | None = typer.Option(
        None,
        "--xpi",
        help="The signed Firefox file to open, in place of this version's.",
        show_default=False,
    ),
) -> None:
    """Install the browser extension in each installed browser.

    It registers ForgeDL's helper with each browser, then opens the extension
    in it. Firefox asks to Add the extension signed by Mozilla. In the Chrome
    family the extensions page opens, and the command says which buttons load
    the extension's folder, once.
    """
    from .browser import extension_dir
    from .browser import install as setup

    places = setup.Places.here()
    try:
        chosen = setup.by_keys(browsers) if browsers else setup.installed(places)
    except ValueError as exc:
        raise typer.BadParameter(str(exc), param_hint="--browser") from exc
    if not chosen:
        console.print(
            "[red]Error:[/] No Firefox or Chrome-family browser was found. "
            "Name one with --browser."
        )
        raise typer.Exit(code=1)

    snaps = [(b, p) for b in chosen if (p := setup.snap_program(b)) is not None]
    for browser, program in snaps:
        _say(
            f"{browser.name} is a snap ({program}), which runs no helper from "
            "outside its snap, so ForgeDL's helper was not registered with it. "
            f"{browser.name} from another package, or Firefox, can take it."
        )
    skipped = {b for b, _ in snaps}
    chosen = [b for b in chosen if b not in skipped]
    if not chosen:
        console.print("[red]Error:[/] No browser here can start ForgeDL's helper.")
        raise typer.Exit(code=1)

    for browser, manifest in setup.register(places, chosen):
        _say(f"Registered ForgeDL's helper with {browser.name}: {manifest}")
    if no_open:
        return

    try:
        folder = extension_dir()
    except FileNotFoundError as exc:
        console.print(f"[red]Error:[/] {_escape(str(exc))}")
        raise typer.Exit(code=1) from exc

    for browser in chosen:
        program = setup.find_program(browser)
        console.print()
        if browser.family == setup.FIREFOX:
            _open_in_firefox(setup, places, program, folder, xpi)
            continue
        if program is None:
            _say(f"{browser.name}'s program was not found to open it.")
        else:
            setup.launch([program, browser.extensions_page])
        for line in setup.chrome_steps(browser, folder):
            _say(line)


def _say(text: str) -> None:
    """Print plain text, a path in it unbroken so it can be copied."""
    console.print(_escape(text), soft_wrap=True)


def _open_in_firefox(setup, places, program, folder: Path, xpi: Path | None) -> None:
    """Open the signed extension file in Firefox, which asks to Add it."""
    version = api.client_version()
    if xpi is not None and not xpi.is_file():
        console.print(f"[red]Error:[/] {_escape(str(xpi))} is not a file.")
        raise typer.Exit(code=1)
    try:
        signed = xpi or setup.signed_file(version, places)
    except setup.NoSignedFile as exc:
        _say(f"Firefox: forgedl {version} has no signed extension file ({exc}).")
        for line in setup.firefox_steps_without_file(folder):
            _say(line)
        return
    if program is None:
        _say(
            "Firefox's program was not found. Open this file in Firefox and "
            f"click Add: {signed}"
        )
        return
    setup.launch([program, str(signed)])
    _say(f"Firefox opens the signed extension: click Add ({signed}).")


@browser_app.command("uninstall")
def browser_uninstall() -> None:
    """Remove ForgeDL's helper from every browser.

    The extension itself is removed in each browser's add-ons or extensions
    page.
    """
    from .browser import install as setup

    removed = setup.unregister(setup.Places.here())
    if not removed:
        console.print("ForgeDL's helper was not registered with any browser.")
        return
    for browser, manifest in removed:
        _say(f"Removed ForgeDL's helper from {browser.name}: {manifest}")


app.add_typer(browser_app, name="browser")


if __name__ == "__main__":
    app()
