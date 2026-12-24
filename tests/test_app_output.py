"""What the interactive app's commands print, as its screen shows it (#58).

Each command's feedback goes through the app's own path: the executor returns
it, :meth:`InteractiveDashboard._emit_feedback` stores it, and
:meth:`InteractiveDashboard._render` draws it. The tests read the drawn text.
The service is a stand-in that answers with one download's record.
"""

from __future__ import annotations

import logging
from pathlib import Path

import pytest

import forgedl.api as api
from forgedl.interactive.app import (
    CommandExecutor,
    InteractiveDashboard,
    _FeedbackLogHandler,
)
from forgedl.interactive.app_state import AppState
from forgedl.interactive.command_interface import ParsedCommand

# A download saved as ``back\`` that failed before its size came.
RECORD = {
    "id": 1,
    "url": "http://127.0.0.1:9/a.bin",
    "output_path": "/downloads/back\\",
    "status": "failed",
    "downloaded_bytes": 0,
    "total_bytes": None,
    "error": "Destination exists: /downloads/back\\",
}


class Producer:
    """Stands in for the app's producer: its API answers from ``record``."""

    def __init__(self, record: dict) -> None:
        async def send(method: str, params: dict):
            if method == "LIST_DOWNLOADS":
                return True, {"downloads": [record]}, None
            if method == "GET_DOWNLOAD":
                return True, {"download": record}, None
            if method == "ADD_DOWNLOAD":
                return True, {"download_id": 2, "status": "pending"}, None
            if method == "PAUSE_DOWNLOAD":
                refusal = {"code": 400, "message": "Cannot pause back\\"}
                return True, {"error": refusal}, None
            return False, None, "Unexpected method"

        self.api = api.AsyncServiceAPI(send)


@pytest.fixture
def run():
    """Run commands in the app; return the lines its output area shows."""

    async def run(*commands: str, record: dict = RECORD) -> list[str]:
        dashboard = InteractiveDashboard(app_state=AppState())
        executor = CommandExecutor(Producer(record))
        for text in commands:
            command, *args = text.split()
            parsed = ParsedCommand(raw=text, command=command, args=args)
            dashboard._emit_feedback(await executor.execute(parsed, None))
        drawn = dashboard._render(dashboard.state.snapshot).plain.splitlines()
        return drawn[drawn.index("Output:") + 1 :]

    return run


class TestABackslashAtTheEnd:
    """A value that ends in a backslash prints with one, as in the CLI (#44)."""

    async def test_info(self, run) -> None:
        shown = await run("info 1")

        assert "  Destination: /downloads/back\\" in shown
        assert "  Error: Destination exists: /downloads/back\\" in shown

    async def test_list(self, run) -> None:
        shown = await run("list")

        row = next(line for line in shown if line.startswith("  #1:"))
        assert row.startswith("  #1: back\\ ")
        assert "back\\\\" not in row

    async def test_download_from_a_url_file(self, run, tmp_path: Path) -> None:
        urls = tmp_path / "urls\\"
        urls.write_text("http://127.0.0.1:9/b.bin\n")

        shown = await run(f"download -i {urls}")

        assert shown == [f"Added 1 download(s) from {urls}."]

    async def test_a_styled_line_ending_in_the_value(self, run) -> None:
        """A refusal is red to its end, so the value is its last text."""
        shown = await run("pause 1")

        assert shown == ["Error pause download #1: Cannot pause back\\"]

    def test_a_warning(self) -> None:
        dashboard = InteractiveDashboard(app_state=AppState())
        handler = _FeedbackLogHandler(dashboard)
        record = logging.LogRecord(
            "forgedl", logging.WARNING, __file__, 1, "Skipped %s", ("back\\",), None
        )

        handler.emit(record)

        assert dashboard._feedback[-1].plain == "Skipped back\\"
        drawn = dashboard._render(dashboard.state.snapshot).plain
        assert drawn.splitlines()[-1] == "Skipped back\\"


class TestTheTotalInList:
    """``list`` gives a total the service does not know as Unknown, as the
    CLI's ``info`` does, never as None."""

    async def test_an_unknown_total(self, run) -> None:
        shown = await run("list")

        row = next(line for line in shown if line.startswith("  #1:"))
        assert row.endswith(" 0/Unknown bytes")
        assert "None" not in row

    async def test_a_known_total(self, run) -> None:
        record = {**RECORD, "downloaded_bytes": 5, "total_bytes": 10}

        shown = await run("list", record=record)

        row = next(line for line in shown if line.startswith("  #1:"))
        assert row.endswith(" 5/10 bytes")
