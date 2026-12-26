"""Command interface: input editing, parsing, validation, and feedback.

This component is responsible for **everything about the command language and
the input editing surface**, and **nothing about the physical terminal**:

- Owns a prompt_toolkit :class:`Buffer` as the authoritative input owner. The
  buffer performs line editing, bracketed-paste handling, and cursor movement;
  it works with or without a running app (see the production :class:`app`).
- Command parsing/validation against the fixed command set.
- Bounded FIFO command history with up/down navigation.
- Tab-completion for command words and for previously-used URLs.
- Produces :class:`CommandFeedback` lines (styled text). It never prints or
  writes to the terminal.

The command interface holds **no reference to a console, the alt screen, or the
running prompt_toolkit application**. Those belong to the single terminal owner
in :mod:`forgedl.interactive.app`. Input state here is intentionally kept
separate from dashboard state in :mod:`forgedl.interactive.app_state`.
"""

from __future__ import annotations

import logging
from collections import deque
from dataclasses import dataclass

from prompt_toolkit.buffer import Buffer

from ..markup import escape
from .app_state import CommandFeedback

logger = logging.getLogger(__name__)

# Fixed command set (no ``config`` command, per requirements).
COMMANDS = {
    "download",
    "list",
    "info",
    "pause",
    "resume",
    "cancel",
    "retry",
    "verify",
    "flush",
    "help",
    "clear",
    "exit",
}

# Aliases that map to a canonical command.
ALIASES = {
    "quit": "exit",
    "q": "exit",
}

BARE_URL_PREFIXES = ("http://", "https://")


@dataclass
class ParsedCommand:
    """A parsed command."""

    raw: str  # the raw trimmed text as typed
    command: str  # canonical command name (lowercased)
    args: list[str]  # arguments split on whitespace
    is_bare_url: bool = False  # True when the raw text is a bare URL


class CommandHistory:
    """Bounded FIFO command history with up/down navigation.

    Kept as a plain structure (independent of prompt_toolkit's app-coupled
    history) so it is fully testable and lives alongside the command interface.
    """

    def __init__(self, max_size: int = 100) -> None:
        self.max_size = max_size
        self._entries: deque = deque(maxlen=max_size)
        self._position = 0

    def add(self, command: str) -> None:
        cmd = command.strip()
        if cmd:
            self._entries.append(cmd)
            self._position = len(self._entries)

    def reset(self) -> None:
        self._position = len(self._entries)

    def list(self) -> list[str]:
        return list(self._entries)

    def get_previous(self) -> str | None:
        """Return the previous entry (for Up arrow). None means 'at end'."""
        if not self._entries or self._position <= 0:
            return None
        self._position -= 1
        return self._entries[self._position]

    def get_next(self) -> str | None:
        """Return the next entry (for Down arrow). None means 'at end'."""
        if not self._entries or self._position >= len(self._entries) - 1:
            self._position = len(self._entries)
            return None
        self._position += 1
        return self._entries[self._position]

    def peek_previous(self) -> str | None:
        if not self._entries or self._position <= 0:
            return None
        return self._entries[self._position - 1]

    def peek_next(self) -> str | None:
        if not self._entries or self._position >= len(self._entries) - 1:
            return None
        return self._entries[self._position + 1]


@dataclass
class Completer:
    """Simple tab-completion for the command interface."""

    history: CommandHistory

    def complete_command(self, prefix: str) -> str | None:
        """Complete a command word from the known set + history."""
        entries = self.history.list()
        candidates = set(COMMANDS) | set(c for c in entries if " " not in c and "\n" not in c)
        if not prefix:
            return None
        matches = sorted(c for c in candidates if c.startswith(prefix))
        if not matches:
            return None
        if len(matches) == 1:
            return matches[0]
        return _longest_common_prefix(matches)

    def complete_url(self, prefix: str) -> str | None:
        """Complete against previously-used URLs (history), most recent first."""
        for entry in reversed(self.history.list()):
            if entry.startswith(BARE_URL_PREFIXES) and entry.startswith(prefix):
                return entry
        return None


class CommandExecutorProtocol:  # protocol-ish base
    """Interface implemented by the injected command executor.

    The executor runs the command against the service. The command interface
    only needs one method: :meth:`submit`, which starts the parsed command and
    returns at once, never waiting for the service. It returns a
    :class:`CommandFeedback` when the command's answer is known at once, or
    ``None`` when the command runs on (the app's executor runs it as a task on
    the loop and shows its feedback when it ends).
    """

    def submit(self, parsed: ParsedCommand, interface: CommandInterface):
        raise NotImplementedError


def _is_bare_url(text: str) -> bool:
    t = text.strip()
    if not t:
        return False
    return t.startswith(BARE_URL_PREFIXES) and " " not in t


def _longest_common_prefix(matches: list[str]) -> str:
    if not matches:
        return ""
    prefix = matches[0]
    for m in matches[1:]:
        while not m.startswith(prefix):
            prefix = prefix[:-1]
            if not prefix:
                return ""
    return prefix


class CommandInterface:
    """Input editing + parsing + feedback.

    State that lives here (kept separate from dashboard state):

    - ``buffer`` -- the prompt_toolkit :class:`Buffer` (authoritative input
      owner; does line editing, bracketed paste, cursor movement).
    - ``history`` -- command history with navigation.
    - ``completer`` -- tab completion for commands and URLs.
    - ``_feedback`` -- ring buffer of recent :class:`CommandFeedback` lines.

    The executor is injected so this class stays decoupled from IPC/service.
    """

    def __init__(
        self,
        executor: CommandExecutorProtocol | None = None,
        max_feedback: int = 60,
        history_size: int = 100,
    ) -> None:
        self.executor = executor
        self.history = CommandHistory(max_size=history_size)
        self.completer = Completer(self.history)
        # The Buffer is the authoritative input owner. It can be created and
        # edited without a running app; the production front-end drives it from
        # within a prompt_toolkit application. Single-line so Enter submits
        # the command; bracketed paste still supports multi-line pasted text.
        self.buffer = Buffer(multiline=False, name="command")
        self._feedback: deque = deque(maxlen=max_feedback)

    # ------------------------------------------------------------------
    # Public state access (used by the front-end to render)
    # ------------------------------------------------------------------
    @property
    def text(self) -> str:
        return self.buffer.text

    def set_text(self, text: str) -> None:
        """Replace the entire buffer (used by history navigation)."""
        self.buffer.text = text
        self.buffer.cursor_position = len(text)

    def move_to(self, position: int) -> None:
        self.buffer.cursor_position = max(0, min(position, len(self.buffer.text)))

    def history_prev(self) -> bool:
        """Navigate to the previous command in history.

        The cursor goes to the command's end, as in a shell, so what is typed
        next follows it. Setting the buffer's text alone keeps the cursor where
        it was: at the start, after the empty line Enter leaves (#117).
        """
        entry = self.history.get_previous()
        if entry is None:
            return False
        self.set_text(entry)
        return True

    def history_next(self) -> bool:
        """Navigate to the next command in history, the cursor at its end."""
        entry = self.history.get_next()
        if entry is None:
            return False
        self.set_text(entry)
        return True

    def peek_history_prev(self) -> str | None:
        return self.history.peek_previous()

    def peek_history_next(self) -> str | None:
        return self.history.peek_next()

    # ------------------------------------------------------------------
    # Completion
    # ------------------------------------------------------------------
    def complete_command(self, prefix: str) -> str | None:
        """Complete the leading command word; inserts into buffer if found."""
        prefix = self.buffer.text.split(None, 1)[0] if self.buffer.text else ""
        completed = self.completer.complete_command(prefix)
        if completed is not None:
            self.buffer.insert_text(completed[len(prefix):])
        return completed

    def complete_url(self, prefix: str) -> str | None:
        completed = self.completer.complete_url(prefix)
        if completed is not None:
            self.buffer.insert_text(completed[len(prefix):])
        return completed

    # ------------------------------------------------------------------
    # Parsing & validation
    # ------------------------------------------------------------------
    def parse(self, text: str) -> ParsedCommand:
        """Parse a raw line of input into a :class:`ParsedCommand`."""
        raw = text.strip()
        if not raw:
            return ParsedCommand(raw="", command="", args=[])

        if _is_bare_url(raw):
            first = raw.split()[0]
            return ParsedCommand(raw=raw, command="download", args=[first], is_bare_url=True)

        parts = raw.split(None, 1)
        cmd = parts[0].lower()
        cmd = ALIASES.get(cmd, cmd)
        args = parts[1].split() if len(parts) > 1 else []
        return ParsedCommand(raw=text.strip(), command=cmd, args=args)

    def validate(self, parsed: ParsedCommand) -> str | None:
        """Structural validation only. Returns an error string or None.

        Semantic checks (unknown download id, etc.) are the executor's job.
        The error is Rich markup, so the typed text in it is escaped (#48).
        """
        if parsed.command not in COMMANDS:
            return f"Unknown command: '{escape(parsed.raw)}' (type 'help' for commands)"
        if parsed.command in ("download", "info", "pause", "resume", "cancel", "retry", "verify"):
            if not parsed.args:
                return f"No argument provided for '{parsed.command}'"
        return None

    # ------------------------------------------------------------------
    # Submission
    # ------------------------------------------------------------------
    def submit(self) -> CommandFeedback | None:
        """Parse, validate, and (if valid) submit the current buffer.

        The buffer text is cleared on a successful submit. Returns the
        executor's feedback on success (the command itself when there is no
        executor) or an error feedback on failure. Returns None when the
        buffer was empty, or when the executor runs the command on and gives
        its feedback later.
        """
        raw = self.buffer.text.strip()
        if not raw:
            self.buffer.text = ""
            return None

        parsed = self.parse(raw)
        error = self.validate(parsed)
        if error:
            feedback = CommandFeedback(error, style="red")
            self._add_feedback(error, style="red")
            self.buffer.text = ""
            return feedback

        self.history.add(raw)
        self.history.reset()

        result = CommandFeedback(escape(raw))
        if self.executor is not None:
            try:
                result = self.executor.submit(parsed, self)
            except Exception as exc:  # pragma: no cover - defensive
                # The input line stays usable. The error is the command's
                # feedback; the traceback is logged at debug level (the app
                # shows its warnings in the same output area).
                logger.debug("Submitting %s failed", parsed.command, exc_info=True)
                result = CommandFeedback(
                    f"[red]Executor error:[/] {escape(str(exc))}", "red"
                )

        self.buffer.text = ""
        return result

    def peek_feedback(self) -> list[CommandFeedback]:
        return list(self._feedback)

    def _add_feedback(self, text: str, style: str | None = None) -> None:
        self._feedback.append(CommandFeedback(text, style))
