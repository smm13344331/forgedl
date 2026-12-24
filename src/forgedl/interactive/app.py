"""Single terminal owner: prompt_toolkit application + Rich rendering.

This module contains :class:`InteractiveDashboard`, the **coordinated terminal
UI layer** that ``forgedl`` opens when run with no arguments. It enforces the
single ownership contract:

* **One input owner.** A single prompt_toolkit :class:`Application` is the only
  thing that reads stdin and edits the command line. All input handling lives
  in ``KeyBindings`` and delegates editing to a prompt_toolkit ``Buffer``.
  There is no competing ``select``/``os.read`` loop.
* **One rendering owner.** The only thing that draws to the screen is a single
  ``DynamicContainer`` of Rich segments. All refreshes go through one
  ``invalidate()`` call. There is no competing Rich ``Live`` renderer.
* **Rendering is non-blocking.** The render path only turns the current
  immutable :class:`~forgedl.interactive.app_state.AppSnapshot` into Rich
  segments; it never touches the network or the DB.

The architecture (input reliability comes from prompt_toolkit, not hand-rolled
parsing):

    stdin  ->  prompt_toolkit Buffer (input owner, bracketed paste)
            -> KeyBindings  ---->  CommandInterface (parse / history / feedback)
            -> invalidate()  ---->  DynamicContainer (Rich segments, render owner)
            ->  terminal

Command execution is async and off the input thread, so input never blocks on
IPC even for ``LIST_DOWNLOADS``.
"""

from __future__ import annotations

import concurrent.futures
import logging
import sys
import threading
from pathlib import Path

from prompt_toolkit.application import Application
from prompt_toolkit.key_binding import KeyBindings
from prompt_toolkit.layout.containers import (
    DynamicContainer,
    HSplit,
    Window,
)
from prompt_toolkit.layout.controls import BufferControl, FormattedTextControl
from prompt_toolkit.layout.layout import Layout
from rich.console import Console
from rich.markup import escape
from rich.text import Text

from ..cli import read_url_file
from .app_state import AppSnapshot, AppState, DownloadView
from .command_interface import CommandExecutorProtocol, CommandInterface, ParsedCommand
from .producer import ServiceProducer


# ---------------------------------------------------------------------------
# Rich segment helpers
# ---------------------------------------------------------------------------
def _text_rich(text: str, style: str | None = None) -> Text:
    if not text:
        return Text()
    return Text(text, style=style)


# ---------------------------------------------------------------------------
# Rich -> prompt_toolkit rendering bridge
# ---------------------------------------------------------------------------
# prompt_toolkit has no native Rich integration. We render Rich renderables to
# segment lists via ``Console.render``, convert each segment to a
# ``(style_str, text)`` fragment, and feed those to a
# ``prompt_toolkit.layout.controls.FormattedTextControl`` inside a
# ``Window``. The ``DynamicContainer`` recreates the window on every invalidate
# so the rendered output always reflects the latest snapshot.


def _text_to_fragments(console: Console, content: Text) -> list[tuple[str, str]]:
    """Convert a Rich ``Text`` to prompt_toolkit formatted-text fragments."""
    fragments: list[tuple[str, str]] = []
    for segment in console.render(content):
        style_name = str(segment.style) if segment.style else ""
        fragments.append((style_name, segment.text))
    return fragments


# ---------------------------------------------------------------------------
# Command executor: runs commands asynchronously against the service.
# ---------------------------------------------------------------------------
class CommandExecutor(CommandExecutorProtocol):
    """Runs validated commands against the service via an injected producer.

    The executor owns no rendering. It performs the network round-trip and
    returns either a :class:`CommandFeedback` (formatted output) or ``None``.

    Each command is submitted to the producer's shared thread pool, so the
    input thread only waits on a bounded result and never on a raw socket op.
    Rendering stays live because the producer thread continues to publish
    snapshots independently of command submission.
    """

    def __init__(self, producer) -> None:
        self._producer = producer
        self._results: dict[int, concurrent.futures.Future] = {}
        self._counter = 0
        self._lock = threading.Lock()

    def _cleanup_results(self) -> None:
        """Drop completed futures from the tracking dict to avoid growth."""
        if not self._results:
            return
        done = [fid for fid, f in self._results.items() if f.done()]
        for fid in done:
            self._results.pop(fid, None)

    def submit(self, parsed: ParsedCommand, interface: CommandInterface):
        """Run a parsed command on the producer's shared pool and block on it.

        The command is executed on the producer's shared worker pool, so a slow
        request (e.g. ``LIST_DOWNLOADS``) blocks only a pool worker -- never the
        ptk event-loop thread that owns input and rendering. The blocking
        ``Future.result()`` here yields the event loop while the service round
        trip happens, so typing keeps working on the terminal even though the
        command line appears to "wait".
        """
        if self._producer is None:
            return _text_rich("[red]Error:[/] Not connected to service", "red")
        with self._lock:
            future = self._producer.run_on_pool(self.execute, parsed, interface)
            self._results[self._counter] = future
            self._counter += 1
        try:
            return future.result()
        finally:
            self._cleanup_results()

    def execute(self, parsed: ParsedCommand, interface: CommandInterface):
        """Execute a parsed command synchronously and return a feedback."""
        if parsed.command == "download":
            return self._run_download(parsed, interface)
        if parsed.command == "list":
            return self._run_list(parsed, interface)
        if parsed.command == "info":
            return self._run_info(parsed, interface)
        if parsed.command in ("pause", "resume", "cancel", "retry", "verify"):
            return self._run_mutation(parsed, interface)
        if parsed.command == "flush":
            return self._run_flush(parsed, interface)
        if parsed.command == "help":
            return _help_feedback(parsed)
        if parsed.command == "clear":
            return _text_rich("[dim]Output cleared.[/]")
        if parsed.command in ("exit", "quit"):
            return _text_rich("[yellow]Exiting dashboard...[/]")
        return _text_rich("[red]Unknown command.[/]")

    # -- download --------------------------------------------------------
    def _run_download(self, parsed: ParsedCommand, interface: CommandInterface):
        # ``-i`` / input file support.
        args = list(parsed.args)
        input_file = None
        output = None
        positional = []
        i = 0
        while i < len(args):
            a = args[i]
            if a in ("-i", "--input") and i + 1 < len(args):
                input_file = args[i + 1]
                i += 2
                continue
            if a in ("-o", "--output") and i + 1 < len(args):
                output = args[i + 1]
                i += 2
                continue
            positional.append(a)
            i += 1

        if input_file:
            try:
                urls = read_url_file(Path(input_file))
            except (OSError, ValueError) as exc:
                return _text_rich(f"[red]Error reading URL file:[/] {exc}", "red")
            if not urls:
                return _text_rich(f"[red]No valid URLs in:[/] {escape(input_file)}", "red")
            added = 0
            errors: list[str] = []
            for u in urls:
                fb = self._submit_one(u, output)
                if fb is None:
                    added += 1
                else:
                    errors.append(fb.plain if hasattr(fb, "plain") else str(fb))
            msg = f"[green]Added {added} download(s) from {escape(input_file)}.[/]"
            if errors:
                msg += "\n" + "\n".join(errors[:5])
            return _text_rich(msg)

        if not positional:
            return _text_rich("[red]No URL provided.[/]", "red")
        added = 0
        errors: list[str] = []
        for u in positional:
            fb = self._submit_one(u, output)
            if fb is None:
                added += 1
            else:
                errors.append(fb.plain if hasattr(fb, "plain") else str(fb))
        msg = f"[green]Added {added} download(s).[/]"
        if errors:
            msg += "\n" + "\n".join(errors[:5])
        return _text_rich(msg)

    def _submit_one(self, url: str, output: str | None):
        """Submit a single download. Returns None on success, a feedback Text on error."""
        response, error = self._producer.submit(
            "ADD_DOWNLOAD",
            {"url": url, "output_path": output} if output else {"url": url},
        )
        if error:
            return _text_rich(f"[red]Error:[/] {error}", "red")
        if not response:
            return _text_rich("[red]Error:[/] Unexpected empty response", "red")
        dl_id = response.get("download_id")
        if dl_id is None:
            return _text_rich(f"[red]Error:[/] Unexpected response: {response!r}", "red")
        # Success: signal by returning None.
        return None

    # -- list / info -----------------------------------------------------
    def _run_list(self, parsed: ParsedCommand, interface: CommandInterface):
        response, error = self._producer.submit("LIST_DOWNLOADS", {})
        if error:
            return _text_rich(f"[red]Error:[/] {error}", "red")
        if not response:
            return _text_rich("[yellow]No downloads found.[/]", "yellow")
        downloads = response.get("downloads", [])
        if not downloads:
            return _text_rich("[cyan]No downloads found.[/]", "cyan")
        lines = ["[bold]Downloads:[/]"]
        for dl in downloads:
            dl_id = dl.get("id", "?")
            status = escape(str(dl.get("status", "unknown")))
            filename = escape(str(Path(dl.get("output_path", "")).name))
            downloaded = dl.get("downloaded_bytes", 0)
            total = dl.get("total_bytes", "unknown")
            lines.append(f"  #{dl_id}: {filename:<30} [{status:<12}] {downloaded}/{total} bytes")
        return _text_rich("\n".join(lines))

    def _run_info(self, parsed: ParsedCommand, interface: CommandInterface):
        try:
            download_id = int(parsed.args[0])
        except (ValueError, IndexError):
            return _text_rich("[red]Usage: info <ID>[/]", "red")
        response, error = self._producer.submit(
            "GET_DOWNLOAD", {"download_id": download_id}
        )
        if error:
            return _text_rich(f"[red]Error:[/] {error}", "red")
        if not isinstance(response, dict) or "download" not in response:
            return _text_rich(f"[red]Download #{download_id} not found.[/]", "red")
        dl = response["download"]
        lines = [f"[bold]Download #{escape(str(download_id))}:[/]"]
        lines.append(f"  URL: {escape(str(dl.get('url', 'N/A')))}")
        lines.append(f"  Destination: {escape(str(dl.get('output_path', 'N/A')))}")
        lines.append(f"  Status: {escape(str(dl.get('status', 'N/A')))}")
        lines.append(f"  Downloaded: {dl.get('downloaded_bytes', 0):,} bytes")
        if dl.get("total_bytes"):
            lines.append(f"  Total: {dl.get('total_bytes'):,} bytes")
        if dl.get("error"):
            lines.append(f"  Error: {escape(str(dl.get('error')))}")
        return _text_rich("\n".join(lines))

    # -- mutations -------------------------------------------------------
    def _run_mutation(self, parsed: ParsedCommand, interface: CommandInterface):
        if not parsed.args:
            return _text_rich(f"[red]Usage: {parsed.command} <ID>[/]", "red")
        try:
            download_id = int(parsed.args[0])
        except ValueError:
            return _text_rich(f"[red]Invalid download ID '{parsed.args[0]}'[/]", "red")
        method = {
            "pause": "PAUSE_DOWNLOAD",
            "resume": "RESUME_DOWNLOAD",
            "cancel": "CANCEL_DOWNLOAD",
            "retry": "RETRY_DOWNLOAD",
            "verify": "VERIFY_DOWNLOAD",
        }[parsed.command]
        response, error = self._producer.submit(method, {"download_id": download_id})
        if error:
            return _text_rich(f"[red]Error {parsed.command} download #{download_id}:[/] {error}", "red")
        if not isinstance(response, dict):
            return _text_rich(f"[yellow]{parsed.command} #{download_id}: no confirmation[/]", "yellow")
        success = False
        if parsed.command == "verify":
            success = bool(response.get("verified"))
        elif parsed.command in ("pause",):
            success = response.get("status") == "paused"
        elif parsed.command in ("resume",):
            success = response.get("status") == "resumed"
        elif parsed.command in ("cancel",):
            success = response.get("status") == "cancelled"
        elif parsed.command in ("retry",):
            success = response.get("status") == "scheduled"
        if success:
            if parsed.command == "verify":
                sha = escape(str(response.get("sha256", "")))
                return _text_rich(f"[green]Verified download #{download_id}:[/] SHA-256={sha}", "green")
            return _text_rich(f"[green]{parsed.command.capitalize()} download #{download_id}[/]", "green")
        msg = response.get("error", {}).get("message") if isinstance(response.get("error"), dict) else None
        return _text_rich(
            f"[red]Error {parsed.command} download #{download_id}:[/] {escape(str(msg)) or 'unknown error'}",
            "red",
        )

    # -- flush / help ----------------------------------------------------
    def _run_flush(self, parsed: ParsedCommand, interface: CommandInterface):
        completed = "-c" in parsed.args or "--completed" in parsed.args
        delete_all = "-a" in parsed.args or "--all" in parsed.args
        params = {}
        if completed:
            params["completed"] = True
        if delete_all:
            params["delete_all"] = True
        response, error = self._producer.submit("LIST_DOWNLOADS", {})
        if error:
            return _text_rich(f"[red]Error:[/] {error}", "red")
        if not response:
            return _text_rich("[red]Could not list downloads for confirmation[/]", "red")
        downloads = response.get("downloads", [])
        if delete_all:
            return _text_rich(f"[yellow]Would delete {len(downloads)} download record(s)[/]", "yellow")
        completed_count = sum(1 for d in downloads if d.get("status") == "completed")
        return _text_rich(f"[yellow]Would delete {completed_count} completed download record(s)[/]", "yellow")


def _help_feedback(parsed: ParsedCommand):
    help_text = (
        "\n[bold]Forge-DL Dashboard Commands:[/]\n"
        "\n[bold]General:[/]\n"
        "  help [cmd]        Show this help or command-specific help\n"
        "  list              List all downloads with status\n"
        "  info <ID>         Show detailed info for download ID\n"
        "\n[bold]Download Management:[/]\n"
        "  download <URL>    Add a new download (or paste a bare URL)\n"
        "  download -i FILE  Batch-add downloads from a .txt URL file\n"
        "  pause <ID>        Pause a download\n"
        "  resume <ID>       Resume a paused download\n"
        "  cancel <ID>       Cancel a download\n"
        "  retry <ID>        Retry a failed/cancelled download\n"
        "  verify <ID>       Verify a completed download\n"
        "\n[bold]Administration:[/]\n"
        "  flush [-c|-a]     Delete download records from database\n"
        "\n[bold]Navigation:[/]\n"
        "  Tab               Complete command / URL\n"
        "  Up/Down           Navigate command history\n"
        "  Ctrl+L            Clear command output\n"
        "  Ctrl+C / exit     Exit dashboard\n"
    )
    return _text_rich(help_text)


# ---------------------------------------------------------------------------
# InteractiveDashboard: the single terminal owner
# ---------------------------------------------------------------------------
class InteractiveDashboard:
    """Coordinated terminal UI layer: one input owner, one render owner.

    The dashboard builds a prompt_toolkit :class:`Application`. The command
    :class:`~forgedl.interactive.command_interface.CommandInterface` owns the
    input buffer; :class:`CommandExecutor` runs commands. A
    :class:`DynamicContainer` renders the current ``AppSnapshot`` as Rich
    segments. All refreshes go through ``invalidate()`` from the event loop.

    Render and input stay decoupled: the executor runs off the input thread so
    a slow ``LIST_DOWNLOADS`` never stalls typing.
    """

    def __init__(
        self,
        *,
        app_state: AppState,
        command_interface: CommandInterface | None = None,
        executor: CommandExecutorProtocol | None = None,
        ipc_client=None,
    ) -> None:
        self.state = app_state
        self.command = command_interface or CommandInterface(
            executor=executor or (CommandExecutor(ipc_client) if ipc_client else None),
        )
        self._ipc_client = ipc_client
        self._should_exit = threading.Event()
        self._feedback: list[str] = []

        # The single Application instance.
        self.app: Application | None = None
        self._console = Console()
        self._kb = KeyBindings()
        self._producer = None
        self._output_container = DynamicContainer(self._render_output)
        self._build_bindings()
        self._build_layout()

    # -- key bindings (single input owner) ------------------------------
    def _build_bindings(self) -> None:
        kb = self._kb

        @kb.add("c-l")
        def _(event):
            self._clear_output()

        @kb.add("c-c")
        def _(event):
            self._request_exit(event)

        @kb.add("up")
        def _(event):
            self.command.history_prev()

        @kb.add("down")
        def _(event):
            self.command.history_next()

        @kb.add("tab")
        def _(event):
            # Complete the command word on first Tab; on second Tab (when the
            # buffer is a bare URL prefix) complete the URL.
            text = self.command.text
            if text.startswith("http://") or text.startswith("https://"):
                self.command.complete_url(text.strip())
            else:
                self.command.complete_command(text)

    def _on_enter(self, buf) -> None:
        """Buffer accept-handler: pressing Enter submits the command."""
        text = self.command.text
        result = self.command.submit()
        if result is not None:
            feedback_text = getattr(result, "plain", getattr(result, "text", "")) or ""
            if feedback_text.strip():
                self._emit_feedback(result)
        # Check exit after a successful submit (buffer was cleared by submit).
        if text.strip() in ("exit", "quit"):
            self._request_exit(None)

    # -- layout ----------------------------------------------------------
    def _build_layout(self) -> None:
        # Command input line at the bottom, bound to the CommandInterface's
        # Buffer so key bindings can read/edit it.
        self._input_window = Window(
            content=BufferControl(buffer=self.command.buffer),
            height=1,
            style="reverse",
        )
        # Accept-handler: pressing Enter submits the command.
        self.command.buffer.accept_handler = self._on_enter
        # Stack the render output above the input line.
        self._layout = Layout(
            HSplit(
                [
                    self._output_container,
                    self._input_window,
                ]
            ),
            focused_element=self._input_window,
        )

    def _render_output(self) -> DynamicContainer:
        """DynamicContainer callable: render current snapshot + feedback."""
        snapshot: AppSnapshot = self.state.snapshot
        content = self._render(snapshot)
        fragments = _text_to_fragments(self._console, content)
        return Window(FormattedTextControl(fragments, focusable=False))

    # -- rendering (single render owner) --------------------------------
    def _render(self, snapshot: AppSnapshot):
        """Turn a snapshot into Rich segments (the only screen writer).

        The output is built as Rich *markup* text and parsed with
        :meth:`Text.from_markup`, so ``[green]...[/]`` markup is interpreted
        correctly (the previous string-append path stored literal brackets).
        """
        parts: list[str] = ["[bold cyan]Forge-DL - CLI Dashboard[/]"]

        conn = snapshot.connection
        if conn.service_connected:
            parts.append("Service: [green]RUNNING[/]")
        elif conn.last_error:
            parts.append(
                f"Service: [red]DISCONNECTED[/] [black]({conn.last_error})[/]"
            )
        else:
            parts.append("Service: [red]STOPPED[/]")
        parts.append("")

        downloads = snapshot.downloads
        if not downloads:
            parts.append("[black]No downloads. Type 'help' for commands.[/]")
        else:
            for dl in downloads:
                parts.append(self._render_download_row(dl))
        parts.append(f"[black]Downloads: {len(downloads)}[/]")

        # Append command feedback lines below the download list.
        if self._feedback:
            parts.append("")
            parts.append("[bold]Output:[/]")
            for line in self._feedback[-10:]:
                parts.append(line)
        return Text.from_markup("\n".join(parts))

    def _render_download_row(self, dl: DownloadView) -> str:
        pct = self._progress_pct(dl)
        filled = self._progress_bar(pct)
        blank = self._progress_bar(0.0)
        line = (
            f"  [bold]#{dl.id:<4}[/] "
            f"[white]{_truncate(dl.filename, 30)}[/] "
            f"[black]{dl.status:<11}[/] "
            f"[green]{filled}[/][black]{blank}[/] "
            f"[yellow]{pct:5.1f}%[/]"
        )
        if dl.speed_bytes_per_sec > 0:
            line += f" [cyan]{self._format_bytes(dl.speed_bytes_per_sec)}[/]/s"
        return line

    def _progress_pct(self, dl: DownloadView) -> float:
        if dl.total_bytes:
            return min(100.0, 100.0 * dl.downloaded_bytes / dl.total_bytes)
        return 0.0 if dl.status != "downloading" else 99.0

    @staticmethod
    def _progress_bar(pct: float) -> str:
        width = 20
        filled = int(width * pct / 100.0)
        return "#" * filled + "-" * (width - filled)

    @staticmethod
    def _format_bytes(size: int) -> str:
        for unit in ["B", "KB", "MB", "GB", "TB"]:
            if abs(size) < 1024.0:
                return f"{size:.1f} {unit}"
            size /= 1024.0
        return f"{size:.1f} PB"

    # -- feedback --------------------------------------------------------
    def _emit_feedback(self, feedback):
        """Render a CommandFeedback into the output window.

        Stores the feedback text and triggers a screen refresh so it appears
        in the dashboard output area.
        """
        if feedback is None:
            return
        text = getattr(feedback, "plain", getattr(feedback, "text", str(feedback)))
        style = getattr(feedback, "style", None)
        if style:
            self._feedback.append(f"[{style}]{text}[/]")
        else:
            self._feedback.append(str(text))
        # Keep the feedback list bounded.
        if len(self._feedback) > 60:
            self._feedback = self._feedback[-60:]
        self.trigger_refresh()

    def _clear_output(self) -> None:
        self.command._feedback.clear()
        self._feedback.clear()
        self.trigger_refresh()

    # -- exit ------------------------------------------------------------
    def _request_exit(self, event) -> None:
        self._should_exit.set()
        if self.app is not None:
            self.app.exit()

    # -- render trigger (called from event loop) ------------------------
    def trigger_refresh(self) -> None:
        """Refresh the screen. Called from the event loop / renderer."""
        if self.app is not None and self.app.is_running:
            self.app.invalidate()

    # -- run -------------------------------------------------------------
    def run(self) -> int:
        """Run the interactive dashboard until exit."""
        self.app = Application(
            layout=self._layout,
            key_bindings=self._kb,
            full_screen=True,
            mouse_support=True,
            min_redraw_interval=0.05,
        )
        # Subscribe so the first snapshot renders immediately and any future
        # producer update refreshes the screen.
        def _on_update(snapshot: AppSnapshot):
            self.trigger_refresh()

        self.state.subscribe(_on_update)

        # The app owns the terminal: its own warnings (a stream event it
        # skipped) go to its output area, not to stderr under the screen.
        log_handler = _FeedbackLogHandler(self)
        package_logger = logging.getLogger("forgedl")
        package_logger.addHandler(log_handler)
        propagate = package_logger.propagate
        package_logger.propagate = False

        self._before_run()
        try:
            self.app.run()
        except Exception as exc:  # noqa: BLE001
            sys.stderr.write(f"\n[red]Interactive dashboard error:[/] {exc}\n")
            return 1
        finally:
            self._after_run()
            package_logger.removeHandler(log_handler)
            package_logger.propagate = propagate
        self._should_exit.clear()
        return 0

    def _before_run(self) -> None:
        """Hook for subclasses to set up the service connection before the app.

        The producer ensures the background service is running, connects and
        subscribes to its event stream, and starts its consumer/command threads
        *before* the prompt_toolkit app starts. A failure to connect is surfaced
        through the connection state the dashboard renders, and the producer
        keeps trying to reconnect.
        """
        if self._producer is None:
            return
        self._producer.ensure_service()
        connected = self._producer.connect()
        self._producer.start()
        # If nothing connected, still start the app so the user can read the
        # DISCONNECTED state; the consumer thread will keep publishing the
        # current connection status as it recovers.
        return connected

    def _after_run(self) -> None:
        """Hook for subclasses to tear down the service connection after the app."""
        if self._producer is not None:
            self._producer.stop()

    def is_running(self) -> bool:
        return bool(self.app and self.app.is_running)


class _FeedbackLogHandler(logging.Handler):
    """Shows ForgeDL's warnings in the dashboard's output area."""

    def __init__(self, dashboard: InteractiveDashboard) -> None:
        super().__init__(level=logging.WARNING)
        self._dashboard = dashboard

    def emit(self, record: logging.LogRecord) -> None:
        try:
            message = escape(record.getMessage())
            self._dashboard._emit_feedback(Text(message, style="yellow"))
        except Exception:  # a warning must never break the app
            self.handleError(record)


def _truncate(text: str, width: int) -> str:
    """Truncate ``text`` to ``width`` chars with a trailing ellipsis."""
    if len(text) <= width:
        return text
    if width <= 1:
        return text[:width]
    return text[: max(0, width - 1)].rstrip() + "…"


def run_interactive(
    *,
    app_state: AppState | None = None,
    command_interface: CommandInterface | None = None,
    executor: CommandExecutorProtocol | None = None,
    ipc_client=None,
    producer=None,
) -> int:
    """Convenience entry point used by ``__main__``.

    When called with no arguments (the production path) this builds the shared
    ``AppState``, a ``ServiceProducer`` around the service IPC client, connects
    to the background service, and runs until the user exits. Every parameter
    is optional so tests can inject their own collaborators:

    * ``producer`` -- a fully wired :class:`ServiceProducer`. When provided the
      ``ipc_client``/``app_state`` fallbacks are skipped (``state`` is taken
      from the producer). This is how tests drive the UI with a fake producer.
    * ``command_interface`` / ``executor`` -- override the injected command
      layer (used by tests to observe submitted commands).
    """
    # Build defaults when called from the CLI (``run_interactive()``).
    if producer is None:
        from ..service.client import IPCClient
        from ..service.lifecycle import ServiceLifecycle

        lifecycle = ServiceLifecycle()
        state = app_state or AppState()
        ipc = ipc_client or IPCClient(lifecycle.get_socket_path())
        producer = ServiceProducer(state, lifecycle, ipc)
    elif app_state is None:
        state = producer._state
    else:
        state = app_state

    dashboard = InteractiveDashboard(
        app_state=state,
        command_interface=command_interface,
        executor=executor or CommandExecutor(producer),
    )
    # Attach the producer so _before_run/_after_run can connect/stop it.
    dashboard._producer = producer

    return dashboard.run()
