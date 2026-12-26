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

* **One loop.** The app, its service I/O and its commands run on one asyncio
  loop, prompt_toolkit's. The producer's stream task reads the service and
  changes the app's state there; each command the user sends is a task of its
  own, so Enter returns at once and a slow or hung request blocks neither
  input nor redraw, even for ``LIST_DOWNLOADS``. The app starts no thread.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterable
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
from rich.cells import cell_len, set_cell_size
from rich.console import Console
from rich.text import Text

from ..api import (
    AsyncEventStream,
    DownloadInfo,
    DownloadNotFound,
    FolderGone,
    ServiceError,
    ServiceRefused,
    UnexpectedReply,
    Verification,
    absolute_path,
    get_lifecycle,
)
from ..markup import escape
from ..models import DownloadStatus
from ..utils import format_time, read_url_file
from .app_state import AppSnapshot, AppState, DownloadView
from .command_interface import (
    ALIASES,
    CommandExecutorProtocol,
    CommandInterface,
    ParsedCommand,
)
from .producer import ServiceProducer

logger = logging.getLogger(__name__)

# The cells of a download row's progress bar, filled and blank together.
PROGRESS_BAR_WIDTH = 20
# The most cells a download row's file name takes; a longer one is cut. The
# name column is as wide as the longest name shown, up to this, and a shorter
# name is padded to it, so every row's status, bar and percentage start at the
# same column (#117) and short names leave room for the speed (#121).
FILENAME_WIDTH = 30

# ---------------------------------------------------------------------------
# Rich segment helpers
# ---------------------------------------------------------------------------
def _text_rich(text: str, style: str | None = None) -> Text:
    if not text:
        return Text()
    return Text(text, style=style)


def _styled(value: str, style: str) -> str:
    """``value`` in ``style``, as markup that prints it as written (#48).

    The value goes through :func:`escape` (``rich.markup.escape``). Rich reads
    the backslashes before a tag as escapes, two for each one it shows, so the
    backslashes at the value's end, before the closing tag, are doubled: the
    tag stays a tag. ``rich.markup.escape`` alone does not do it on every
    version: 13.0's doubles none, later ones only a single one.
    """
    escaped = escape(value)
    body = escaped.rstrip("\\")
    ending = "\\" * (2 * (len(escaped) - len(body)))
    return f"[{style}]{body}{ending}[/]"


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
# Command executor: runs each command as a task on the app's loop.
# ---------------------------------------------------------------------------
def _local_feedback(parsed: ParsedCommand):
    """The feedback of a command that needs no service, else None."""
    if parsed.command == "help":
        return _help_feedback(parsed)
    if parsed.command == "clear":
        # Nothing to show: the dashboard empties its output area (_on_enter).
        return Text()
    if parsed.command in ("exit", "quit"):
        return _text_rich("[yellow]Exiting dashboard...[/]")
    return None


class CommandExecutor(CommandExecutorProtocol):
    """Runs validated commands against the service via an injected producer.

    The executor owns no rendering. A command that needs the service runs as
    an asyncio task on the app's loop (``producer.spawn``): it sends its
    requests through the client API on the producer's connection
    (``producer.api``, an :class:`~forgedl.api.AsyncServiceAPI`), and when it
    ends its feedback goes to :attr:`on_feedback` (the dashboard shows it in
    its output area). Enter returns at once, so a slow or hung request blocks
    neither typing nor redraw, and commands run side by side; the stream task
    keeps publishing snapshots meanwhile. ``help``, ``clear`` and ``exit`` need
    no service and are answered at once.

    :param producer: The :class:`~forgedl.interactive.producer.ServiceProducer`
        (or a stand-in with ``api`` and ``spawn``).
    :param on_feedback: Called on the loop with each command's feedback.
    """

    def __init__(self, producer, on_feedback=None) -> None:
        self._producer = producer
        self.on_feedback = on_feedback

    def submit(self, parsed: ParsedCommand, interface: CommandInterface):
        """Start a parsed command; never waits for the service.

        Returns the feedback of a command that needs no service. Any other runs
        as a task, and None is returned: its feedback goes to
        :attr:`on_feedback` when it ends.
        """
        local = _local_feedback(parsed)
        if local is not None:
            return local
        if self._producer is None:
            return _text_rich("[red]Error:[/] Not connected to service", "red")
        self._producer.spawn(self._run(parsed, interface))
        return None

    async def _run(self, parsed: ParsedCommand, interface: CommandInterface) -> None:
        """A command's task: run it, then hand its feedback on."""
        try:
            feedback = await self.execute(parsed, interface)
        except Exception as exc:
            # A command must never break the app. Its error is the command's
            # feedback; the traceback is logged at debug level, since the
            # app shows its warnings in the same output area.
            logger.debug("The %s command failed", parsed.command, exc_info=True)
            feedback = _text_rich(f"[red]Executor error:[/] {escape(str(exc))}", "red")
        if self.on_feedback is not None:
            self.on_feedback(feedback)

    async def execute(self, parsed: ParsedCommand, interface: CommandInterface):
        """Execute a parsed command and return its feedback."""
        local = _local_feedback(parsed)
        if local is not None:
            return local
        if parsed.command == "download":
            return await self._run_download(parsed, interface)
        if parsed.command == "list":
            return await self._run_list(parsed, interface)
        if parsed.command == "info":
            return await self._run_info(parsed, interface)
        if parsed.command in ("pause", "resume", "cancel", "retry", "verify"):
            return await self._run_mutation(parsed, interface)
        if parsed.command == "flush":
            return await self._run_flush(parsed, interface)
        return _text_rich("[red]Unknown command.[/]")

    # -- download --------------------------------------------------------
    async def _run_download(self, parsed: ParsedCommand, interface: CommandInterface):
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
                return _text_rich(
                    f"[red]Error reading URL file:[/] {escape(str(exc))}", "red"
                )
            if not urls:
                return _text_rich(f"[red]No valid URLs in:[/] {escape(input_file)}", "red")
            source = f" from {escape(input_file)}"
        elif positional:
            urls = positional
            source = ""
        else:
            return _text_rich("[red]No URL provided.[/]", "red")

        # Unless -o names an absolute path, each file is saved in the folder the
        # app runs in: one deleted under it names none, which is said once and
        # sends nothing, as the CLI's download does.
        try:
            absolute_path(Path(output) if output else Path("."))
        except FolderGone as exc:
            return _text_rich(f"[red]Error:[/] {escape(str(exc))}", "red")

        added = 0
        errors: list[str] = []
        notes: list[str] = []
        for u in urls:
            fb = await self._submit_one(u, output, notes)
            if fb is None:
                added += 1
            else:
                errors.append(fb.plain if hasattr(fb, "plain") else str(fb))
        msg = f"[green]Added {added} download(s){source}.[/]"
        if notes:
            msg += "\n" + "\n".join(notes)
        if errors:
            msg += "\n" + "\n".join(errors[:5])
        return _text_rich(msg)

    async def _submit_one(self, url: str, output: str | None, notes: list[str]):
        """Submit a single download. Returns None on success, a feedback Text on
        error. The service's note on a download it took (the free name it saves
        under when another download holds the URL's, #41) goes on ``notes``.

        The file is in the folder the app runs in, not the service's: with no
        ``-o`` it is the URL's file name there, as with ``-o .``, and add()
        sends the path absolute (#37).
        """
        path = Path(output) if output else Path(".")
        try:
            added = await self._producer.api.add(url, path)
        except UnexpectedReply:
            return _text_rich("[red]Error:[/] Unexpected empty response", "red")
        except ServiceError as exc:
            return _text_rich(f"[red]Error:[/] {escape(str(exc))}", "red")
        if added.note:
            notes.append(_styled(added.note, "yellow"))
        # Success: signal by returning None.
        return None

    # -- list / info -----------------------------------------------------
    async def _run_list(self, parsed: ParsedCommand, interface: CommandInterface):
        try:
            downloads = await self._producer.api.list_downloads()
        except UnexpectedReply:
            return _text_rich("[yellow]No downloads found.[/]", "yellow")
        except ServiceError as exc:
            return _text_rich(f"[red]Error:[/] {escape(str(exc))}", "red")
        if not downloads:
            return _text_rich("[cyan]No downloads found.[/]", "cyan")
        lines = ["[bold]Downloads:[/]"]
        for dl in downloads:
            # Padded, then escaped, so a name's escapes take none of its width.
            # The brackets around the status are text: Rich read an unescaped
            # '[downloading ]' as a tag and showed an empty gap (#48).
            status = escape(f"{dl.status:<12}")
            filename = escape(f"{Path(dl.output_path).name:<30}")
            downloaded = dl.downloaded_bytes
            # A download that failed before its size came has no total.
            total = "Unknown" if dl.total_bytes is None else dl.total_bytes
            lines.append(
                f"  #{dl.id}: {filename} \\[{status}] {downloaded}/{total} bytes"
            )
        return _text_rich("\n".join(lines))

    async def _run_info(self, parsed: ParsedCommand, interface: CommandInterface):
        try:
            download_id = int(parsed.args[0])
        except (ValueError, IndexError):
            return _text_rich("[red]Usage: info <ID>[/]", "red")
        try:
            dl = await self._producer.api.info(download_id)
        except DownloadNotFound:
            return _text_rich(f"[red]Download #{download_id} not found.[/]", "red")
        except ServiceError as exc:
            return _text_rich(f"[red]Error:[/] {escape(str(exc))}", "red")
        lines = [f"[bold]Download #{escape(str(download_id))}:[/]"]
        lines.append(f"  URL: {escape(str(dl.url))}")
        lines.append(f"  Destination: {escape(str(dl.output_path))}")
        lines.append(f"  Status: {escape(str(dl.status))}")
        lines.append(f"  Downloaded: {dl.downloaded_bytes:,} bytes")
        if dl.total_bytes:
            lines.append(f"  Total: {dl.total_bytes:,} bytes")
        if dl.error:
            lines.append(f"  Error: {escape(str(dl.error))}")
        lines.extend(_verification_lines(dl))
        return _text_rich("\n".join(lines))

    # -- mutations -------------------------------------------------------
    async def _run_mutation(self, parsed: ParsedCommand, interface: CommandInterface):
        if not parsed.args:
            return _text_rich(f"[red]Usage: {parsed.command} <ID>[/]", "red")
        try:
            download_id = int(parsed.args[0])
        except ValueError:
            return _text_rich(
                f"[red]Invalid download ID '{escape(parsed.args[0])}'[/]", "red"
            )
        service = self._producer.api
        method = {
            "pause": service.pause,
            "resume": service.resume,
            "cancel": service.cancel,
            "retry": service.retry,
            "verify": service.verify,
        }[parsed.command]
        msg = None
        success = False
        try:
            result = await method(download_id)
        except ServiceRefused as exc:
            msg = exc.message
        except ServiceError as exc:
            return _text_rich(
                f"[red]Error {parsed.command} download #{download_id}:[/] "
                f"{escape(str(exc))}",
                "red",
            )
        else:
            if parsed.command == "verify":
                return _verify_feedback(download_id, result)
            if result.status is None:
                return _text_rich(f"[yellow]{parsed.command} #{download_id}: no confirmation[/]", "yellow")
            elif parsed.command in ("pause",):
                success = result.status == "paused"
            elif parsed.command in ("resume",):
                success = result.status == "resumed"
            elif parsed.command in ("cancel",):
                success = result.status == "cancelled"
            elif parsed.command in ("retry",):
                success = result.status == "scheduled"
        if success:
            return _text_rich(f"[green]{parsed.command.capitalize()} download #{download_id}[/]", "green")
        reason = escape(str(msg)) if msg else "unknown error"
        return _text_rich(f"[red]Error {parsed.command} download #{download_id}:[/] {reason}", "red")

    # -- flush / help ----------------------------------------------------
    async def _run_flush(self, parsed: ParsedCommand, interface: CommandInterface):
        completed = "-c" in parsed.args or "--completed" in parsed.args
        delete_all = "-a" in parsed.args or "--all" in parsed.args
        params = {}
        if completed:
            params["completed"] = True
        if delete_all:
            params["delete_all"] = True
        try:
            downloads = await self._producer.api.list_downloads()
        except UnexpectedReply:
            return _text_rich("[red]Could not list downloads for confirmation[/]", "red")
        except ServiceError as exc:
            return _text_rich(f"[red]Error:[/] {escape(str(exc))}", "red")
        if delete_all:
            return _text_rich(f"[yellow]Would delete {len(downloads)} download record(s)[/]", "yellow")
        completed_count = sum(1 for d in downloads if d.status == "completed")
        return _text_rich(f"[yellow]Would delete {completed_count} completed download record(s)[/]", "yellow")


def _verify_feedback(download_id: int, result: Verification) -> Text:
    """A verify's answer, as the CLI's ``verify`` gives it: a file that fails
    says why, with its size and SHA-256."""
    if result.verified:
        sha = escape(str(result.sha256 or ""))
        return _text_rich(f"[green]Verified download #{download_id}:[/] SHA-256={sha}", "green")
    if result.verified is None:
        return _text_rich(f"[yellow]verify #{download_id}: no confirmation[/]", "yellow")
    reason = escape(str(result.verification_error or "Verification failed"))
    lines = [f"[red]Download #{download_id} verification failed:[/] {reason}"]
    if result.actual_size is not None:
        lines.append(f"  Actual size: {result.actual_size:,} bytes")
    sha = escape(str(result.sha256 or ""))
    if sha and result.sha256_changed and result.stored_sha256:
        lines.append(f"  Calculated SHA-256: {sha}")
        lines.append(f"  Stored SHA-256:     {escape(result.stored_sha256)}")
    elif sha and result.expected_sha256:
        lines.append(f"  Calculated SHA-256: {sha}")
        lines.append(f"  Expected SHA-256:   {escape(result.expected_sha256)}")
    elif sha:
        lines.append(f"  SHA-256: {sha}")
    return _text_rich("\n".join(lines), "red")


def _verification_lines(dl: DownloadInfo) -> list[str]:
    """A download's verification in ``info``, as the CLI's ``info`` gives it:
    a verify that failed shows why, never VERIFIED, even when an earlier one
    passed, and the expected SHA-256 the download keeps."""
    if dl.verification_error:
        lines = [
            "  Verification:",
            "    Status: [red]FAILED[/]",
            f"    Verification error: {escape(str(dl.verification_error))}",
        ]
        if dl.expected_sha256:
            lines.append(f"    Expected SHA-256: {escape(dl.expected_sha256)}")
        if dl.verified_at:
            lines.append(f"    Last passed: {format_time(dl.verified_at)}")
        return lines
    if not dl.verified_at:
        return ["  Verification: Not performed"]
    lines = [
        "  Verification:",
        "    Status: [green]VERIFIED[/]",
        f"    Verified at: {format_time(dl.verified_at)}",
    ]
    if dl.sha256:
        lines.append(f"    SHA-256: {escape(dl.sha256)}")
    # A verified file of 0 bytes has a size too (#90).
    if dl.actual_size is not None:
        lines.append(f"    Actual size: {dl.actual_size:,} bytes")
    if dl.sha256 and dl.expected_sha256:
        if dl.sha256 == dl.expected_sha256:
            lines.append("    Checksum match: [green]YES[/]")
        else:
            lines.append("    Checksum match: [red]NO[/]")
            lines.append(f"    Expected: {escape(dl.expected_sha256)}")
    return lines


# The app's help, by section: each row is the command it shows (None for a
# key), its usage and what it does. ``help CMD`` shows the rows of CMD.
_HELP_SECTIONS: tuple[tuple[str, tuple[tuple[str | None, str, str], ...]], ...] = (
    (
        "General",
        (
            ("help", "help [cmd]", "Show this help or command-specific help"),
            ("list", "list", "List all downloads with status"),
            ("info", "info <ID>", "Show detailed info for download ID"),
            ("clear", "clear", "Clear command output"),
            ("exit", "exit, quit, q", "Exit dashboard"),
        ),
    ),
    (
        "Download Management",
        (
            (
                "download",
                "download <URL>",
                "Add a new download (or paste a bare URL)",
            ),
            (
                "download",
                "download -o PATH <URL>",
                "Save it to PATH, or in PATH if a folder",
            ),
            (
                "download",
                "download -i FILE",
                "Batch-add downloads from a .txt URL file",
            ),
            ("pause", "pause <ID>", "Pause a download"),
            ("resume", "resume <ID>", "Resume a paused download"),
            ("cancel", "cancel <ID>", "Cancel a download"),
            ("retry", "retry <ID>", "Retry a failed/cancelled download"),
            ("verify", "verify <ID>", "Verify a completed download"),
        ),
    ),
    (
        "Administration",
        (("flush", "flush [-c|-a]", "Delete download records from database"),),
    ),
    (
        "Navigation",
        (
            (None, "Tab", "Complete command / URL"),
            (None, "Up/Down", "Navigate command history"),
            (None, "Ctrl+L", "Clear command output"),
            (None, "Ctrl+C", "Exit dashboard"),
        ),
    ),
)

_HELP_WIDTH = 2 + max(len(usage) for _, rows in _HELP_SECTIONS for _, usage, _ in rows)


def _help_row(usage: str, what: str) -> str:
    """One row of the help, as markup: a usage such as ``help [cmd]`` is not
    read as a tag (#80)."""
    return f"  {escape(usage.ljust(_HELP_WIDTH))}{what}"


def _help_feedback(parsed: ParsedCommand):
    """The whole help, or with command names the rows of each (#80)."""
    if parsed.args:
        lines = []
        for name in parsed.args:
            command = ALIASES.get(name.lower(), name.lower())
            rows = [
                _help_row(usage, what)
                for _, section in _HELP_SECTIONS
                for shown, usage, what in section
                if shown == command
            ]
            unknown = (
                f"[red]Unknown command: '{escape(name)}' "
                "(type 'help' for commands)[/]"
            )
            lines.extend(rows or [unknown])
        return _text_rich("\n".join(lines))
    lines = ["", "[bold]Forge-DL Dashboard Commands:[/]"]
    for title, rows in _HELP_SECTIONS:
        lines += ["", f"[bold]{title}:[/]"]
        lines += [_help_row(usage, what) for _, usage, what in rows]
    return _text_rich("\n".join(lines) + "\n")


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

    Render and input stay decoupled: the executor runs each service command as
    a task on the loop, so a slow ``LIST_DOWNLOADS`` never stalls typing; its
    feedback shows in the output area when it ends.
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
        # A command that ran as a task shows its feedback when it ends.
        runner = self.command.executor
        if isinstance(runner, CommandExecutor) and runner.on_feedback is None:
            runner.on_feedback = self._emit_feedback
        self._ipc_client = ipc_client
        self._should_exit = False
        self._feedback: list[Text] = []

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
        command = self.command.parse(text).command
        result = self.command.submit()
        if command == "clear":
            # A typed 'clear' empties the output area, as Ctrl+L does.
            self._clear_output()
            return
        if result is not None:
            feedback_text = getattr(result, "plain", getattr(result, "text", "")) or ""
            if feedback_text.strip():
                self._emit_feedback(result)
        # The parsed command, as for its answer: q, quit and exit in any case
        # leave, as they say they do (#80).
        if command == "exit":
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
        The command feedback below it was parsed when it came
        (:meth:`_emit_feedback`) and is appended as it is.
        """
        parts: list[str] = ["[bold cyan]Forge-DL - CLI Dashboard[/]"]

        conn = snapshot.connection
        if conn.service_connected and conn.service_stopping:
            # A stop waits for the running downloads and the service starts no
            # download, as service status says.
            parts.append("Service: [yellow]STOPPING[/]")
        elif conn.service_connected:
            parts.append("Service: [green]RUNNING[/]")
        elif conn.last_error:
            parts.append(
                "Service: [red]DISCONNECTED[/] "
                f"[black]({escape(str(conn.last_error))})[/]"
            )
        else:
            parts.append("Service: [red]STOPPED[/]")
        parts.append("")

        downloads = snapshot.downloads
        if not downloads:
            parts.append("[black]No downloads. Type 'help' for commands.[/]")
        else:
            name_width = _name_column(dl.filename for dl in downloads)
            for dl in downloads:
                parts.append(self._render_download_row(dl, name_width))
        parts.append(f"[black]Downloads: {len(downloads)}[/]")

        # Append command feedback lines below the download list.
        if self._feedback:
            parts.append("")
            parts.append("[bold]Output:[/]")
        content = Text.from_markup("\n".join(parts))
        for line in self._feedback[-10:]:
            content.append("\n")
            content.append(line)
        return content

    def _render_download_row(
        self, dl: DownloadView, name_width: int | None = None
    ) -> str:
        """One download's row, its file name in ``name_width`` cells: the name
        column of the rows shown (:func:`_name_column`). By default the column
        is this row's own name's."""
        if name_width is None:
            name_width = _name_column([dl.filename])
        # The bar is drawn from the percentage as shown, so "100.0%" is a
        # full bar.
        pct = round(self._progress_pct(dl), 1)
        filled, blank = self._progress_bar(pct)
        line = (
            f"  [bold]#{dl.id:<4}[/] "
            f"{_styled(_fit(dl.filename, name_width), 'white')} "
            f"{_styled(f'{dl.status:<11}', 'black')} "
            f"[green]{filled}[/][black]{blank}[/] "
            f"[yellow]{pct:5.1f}%[/]"
        )
        # Only a running download has a speed: the service may still carry
        # the last one it measured for a download that has stopped, and no
        # bytes come in while a finished file is verified.
        if dl.status == DownloadStatus.DOWNLOADING and dl.speed_bytes_per_sec > 0:
            line += f" [cyan]{self._format_bytes(dl.speed_bytes_per_sec)}[/]/s"
        return line

    def _progress_pct(self, dl: DownloadView) -> float:
        if dl.total_bytes:
            return min(100.0, 100.0 * dl.downloaded_bytes / dl.total_bytes)
        return 0.0 if dl.status != DownloadStatus.DOWNLOADING else 99.0

    @staticmethod
    def _progress_bar(pct: float, width: int = PROGRESS_BAR_WIDTH) -> tuple[str, str]:
        """The bar's filled and blank cells, ``width`` cells in all.

        The filled cells are the percentage's share of ``width``, rounded
        down: none at 0%, half at 50%, all of them at 100%.
        """
        filled = max(0, min(width, int(width * pct / 100.0)))
        return "#" * filled, "-" * (width - filled)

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

        The feedback's text is markup, parsed here on its own, with its style
        as the base style of the whole text. A tag closing that style after
        the text would follow its last value, and turn a backslash at that
        value's end into the tag's escape (#58).
        """
        if feedback is None:
            return
        text = getattr(feedback, "plain", getattr(feedback, "text", str(feedback)))
        style = getattr(feedback, "style", None) or ""
        self._feedback.append(Text.from_markup(str(text), style=style))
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
        self._should_exit = True
        if self.app is not None:
            self.app.exit()

    # -- render trigger (called from event loop) ------------------------
    def trigger_refresh(self) -> None:
        """Refresh the screen. Called on the app's loop."""
        if self.app is not None and self.app.is_running:
            self.app.invalidate()

    # -- run -------------------------------------------------------------
    def run(self) -> int:
        """Run the interactive dashboard until exit, on a loop of its own.

        The background service is started first when it is not running: that
        waits for its socket, so it happens before the loop. Then
        :meth:`run_async` runs the app and its service I/O on one asyncio loop.
        """
        if self._producer is not None:
            self._producer.ensure_service()
        try:
            return asyncio.run(self.run_async())
        except Exception as exc:
            # The app's last boundary. The terminal is the shell's again, and
            # no handler is set up here: Python prints the logged error and
            # its traceback on standard error.
            logger.error("Interactive dashboard error: %s", exc, exc_info=True)
            return 1

    async def run_async(self) -> int:
        """Run the interactive dashboard on the running loop until exit.

        The producer connects first (it waits up to two seconds for the
        snapshot), then its stream task and the commands' tasks run on this
        loop beside the prompt_toolkit application. On exit, also while it
        reconnects, each of them is cancelled and awaited and the connection
        closed, so no task is left pending.
        """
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

        try:
            await self._before_run()
            await self.app.run_async()
        finally:
            await self._after_run()
            # A key that exits the app also invalidates it, and prompt_toolkit
            # may start that redraw's task a turn after its own cleanup: let
            # it start, then end it, so the app leaves no task behind.
            await asyncio.sleep(0)
            await self.app.cancel_and_wait_for_background_tasks()
            self.state.unsubscribe(_on_update)
            package_logger.removeHandler(log_handler)
            package_logger.propagate = propagate
        self._should_exit = False
        return 0

    async def _before_run(self) -> None:
        """Hook for subclasses to set up the service connection before the app.

        The producer connects and subscribes to the service's event stream,
        then starts its stream task on this loop, *before* the prompt_toolkit
        app starts. A failure to connect is surfaced through the connection
        state the dashboard renders, and the stream task keeps trying to
        reconnect.
        """
        if self._producer is None:
            return
        await self._producer.connect()
        # Connected or not, the app starts: when not, it shows DISCONNECTED
        # and the stream task publishes the connection as it recovers.
        self._producer.start()

    async def _after_run(self) -> None:
        """Hook for subclasses to tear down the service connection after the app."""
        if self._producer is not None:
            await self._producer.stop()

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
        except Exception:  # noqa: BLE001 - handleError reports it
            # A warning must never break the app. A handler that fails reports
            # its error and traceback through handleError, as logging's own
            # handlers do: logging it again could fail the same way.
            self.handleError(record)


def _name_column(names: Iterable[str]) -> int:
    """The cells of the download rows' name column: the longest of ``names``
    (the names shown), at most :data:`FILENAME_WIDTH`.

    A column as wide as the longest name lines the rows up (#117) without
    padding short names to the cap, which cut a running download's speed in an
    80-column terminal (#121). A wide character takes two cells.
    """
    return min(FILENAME_WIDTH, max(map(cell_len, names), default=0))


def _fit(text: str, width: int) -> str:
    """``text`` in exactly ``width`` terminal cells, so the columns after it
    line up (#117).

    A longer text is cut, with a trailing ellipsis; a shorter one is padded
    with spaces. A wide character, as in a CJK name, takes two cells.
    """
    if cell_len(text) > width > 1:
        text = set_cell_size(text, width - 1).rstrip() + "…"
    return set_cell_size(text, width)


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
    ``AppState``, a ``ServiceProducer`` around the service's async IPC client
    (:class:`~forgedl.api.AsyncEventStream`), connects to the background
    service, and runs until the user exits. Every parameter is optional so
    tests can inject their own collaborators:

    * ``producer`` -- a fully wired :class:`ServiceProducer`. When provided the
      ``ipc_client``/``app_state`` fallbacks are skipped (``state`` is taken
      from the producer). This is how tests drive the UI with a fake producer.
    * ``command_interface`` / ``executor`` -- override the injected command
      layer (used by tests to observe submitted commands).
    """
    # Build defaults when called from the CLI (``run_interactive()``).
    if producer is None:
        lifecycle = get_lifecycle()
        state = app_state or AppState()
        ipc = ipc_client or AsyncEventStream.at(lifecycle.get_socket_path())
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
