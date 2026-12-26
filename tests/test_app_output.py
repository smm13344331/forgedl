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
from forgedl.interactive.app_state import AppSnapshot, AppState, DownloadView
from forgedl.interactive.command_interface import COMMANDS, ParsedCommand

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
    """Stands in for the app's producer: its API answers from ``record``, and
    with what ``answers`` holds for a method, if any (``ok``, the result and the
    error, as the socket gives them)."""

    def __init__(self, record: dict, answers: dict | None = None) -> None:
        async def send(method: str, params: dict):
            if answers and method in answers:
                return answers[method]
            if method == "LIST_DOWNLOADS":
                return True, {"downloads": [record]}, None
            if method == "GET_DOWNLOAD":
                return True, {"download": record}, None
            if method == "ADD_DOWNLOAD":
                return True, {"download_id": 2, "status": "pending"}, None
            if method == "PAUSE_DOWNLOAD":
                refusal = {"code": 400, "message": "Cannot pause back\\"}
                return True, {"error": refusal}, None
            if method == "RETRY_DOWNLOAD":
                return True, {"error": {"code": 400}}, None
            if method == "VERIFY_DOWNLOAD":
                return True, {"download_id": record["id"]}, None
            return False, None, "Unexpected method"

        self.api = api.AsyncServiceAPI(send)


@pytest.fixture
def run():
    """Run commands in the app; return the lines its output area shows."""

    async def run(
        *commands: str, record: dict = RECORD, answers: dict | None = None
    ) -> list[str]:
        dashboard = InteractiveDashboard(app_state=AppState())
        executor = CommandExecutor(Producer(record, answers))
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


class TestClear:
    """A typed ``clear`` empties the output area, as Ctrl+L does; it added
    ``Output cleared.`` under the answers it left (#66)."""

    @staticmethod
    def screen(dashboard: InteractiveDashboard) -> str:
        return dashboard._render(dashboard.state.snapshot).plain

    @staticmethod
    async def dashboard_after_list() -> InteractiveDashboard:
        dashboard = InteractiveDashboard(
            app_state=AppState(), executor=CommandExecutor(Producer(RECORD))
        )
        listed = ParsedCommand(raw="list", command="list", args=[])
        dashboard._emit_feedback(await dashboard.command.executor.execute(listed, None))
        assert "Downloads:" in TestClear.screen(dashboard)
        return dashboard

    async def test_after_list(self) -> None:
        dashboard = await self.dashboard_after_list()
        empty = self.screen(InteractiveDashboard(app_state=AppState()))

        dashboard.command.set_text("clear")
        dashboard._on_enter(None)

        assert self.screen(dashboard) == empty
        assert "Output" not in self.screen(dashboard)
        assert dashboard.command.text == ""
        assert dashboard.command.history.list() == ["clear"]

    async def test_as_ctrl_l(self) -> None:
        typed = await self.dashboard_after_list()
        keyed = await self.dashboard_after_list()

        typed.command.set_text("clear")
        typed._on_enter(None)
        keyed._clear_output()

        assert self.screen(typed) == self.screen(keyed)

    def test_after_a_refused_command(self) -> None:
        dashboard = InteractiveDashboard(app_state=AppState())
        dashboard.command.set_text("config")
        dashboard._on_enter(None)
        assert "Unknown command" in self.screen(dashboard)

        dashboard.command.set_text("clear")
        dashboard._on_enter(None)

        assert "Unknown command" not in self.screen(dashboard)
        assert dashboard.command.peek_feedback() == []


class TestExit:
    """``exit``, ``quit`` and ``q``, in any case, leave the app, as their answer
    says; ``q``, ``EXIT`` and ``Quit`` said so and stayed (#80)."""

    @staticmethod
    def enter(typed: str) -> InteractiveDashboard:
        dashboard = InteractiveDashboard(
            app_state=AppState(), executor=CommandExecutor(None)
        )
        dashboard.command.set_text(typed)
        dashboard._on_enter(None)
        return dashboard

    @pytest.mark.parametrize("typed", ["exit", "quit", "q", "Q", "EXIT", "Quit", " q "])
    def test_leaves(self, typed: str) -> None:
        dashboard = self.enter(typed)

        assert dashboard._should_exit
        assert TestClear.screen(dashboard).splitlines()[-1] == "Exiting dashboard..."

    @pytest.mark.parametrize("typed", ["exits", "qq", "help q", "list"])
    def test_another_command_stays(self, typed: str) -> None:
        dashboard = self.enter(typed)

        assert not dashboard._should_exit
        assert "Exiting dashboard..." not in TestClear.screen(dashboard)


class TestHelp:
    """``help`` names every command and key, and shows ``help [cmd]`` as
    written; ``help CMD`` shows only CMD's rows. It left out ``clear``,
    ``download -o`` and ``q``, showed ``help`` and a gap, and ``help verify``
    showed the whole help (#80)."""

    async def test_the_whole_help(self, run) -> None:
        shown = await run("help")
        usages = [line.split("  ")[1] for line in shown if line.startswith("  ")]

        assert usages[0] == "help [cmd]"
        for usage in ("clear", "exit, quit, q", "download -o PATH <URL>", "Ctrl+L"):
            assert usage in usages
        assert "Ctrl+C / exit" not in usages

    @pytest.mark.parametrize("command", sorted(COMMANDS))
    async def test_each_command(self, run, command: str) -> None:
        """Each command has its rows, which the whole help shows."""
        shown = await run(f"help {command}")
        whole = await run("help")

        assert shown
        assert all(line.startswith(f"  {command}") for line in shown)
        assert all(line in whole for line in shown)

    async def test_one_command(self, run) -> None:
        shown = await run("help verify")

        assert [line.split() for line in shown] == [
            ["verify", "<ID>", "Verify", "a", "completed", "download"]
        ]

    async def test_every_form_of_a_command(self, run) -> None:
        shown = await run("help download")

        assert [line.split("  ")[1] for line in shown] == [
            "download <URL>",
            "download -o PATH <URL>",
            "download -i FILE",
        ]

    @pytest.mark.parametrize("alias", ["q", "Quit", "EXIT"])
    async def test_an_alias(self, run, alias: str) -> None:
        assert await run(f"help {alias}") == await run("help exit")

    async def test_an_unknown_command(self, run) -> None:
        shown = await run("help config [x]")

        assert shown == [
            "Unknown command: 'config' (type 'help' for commands)",
            "Unknown command: '[x]' (type 'help' for commands)",
        ]


class TestNoNone:
    """An answer with no reason or no outcome says so, never ``None`` (#66)."""

    async def test_a_refusal_with_no_message(self, run) -> None:
        assert await run("retry 1") == ["Error retry download #1: unknown error"]

    async def test_a_verify_with_no_outcome(self, run) -> None:
        assert await run("verify 1") == ["verify #1: no confirmation"]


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


class TestBracketedText:
    """Text in square brackets prints as written: ``list`` showed no status, as
    Rich read ``[downloading ]`` as a tag, and a file name, an error text or a
    typed argument lost its ``[..]`` parts (#48)."""

    NAME = "[hd] clip.mp4"
    DOWNLOADING = {
        **RECORD,
        "output_path": f"/downloads/{NAME}",
        "status": "downloading",
        "error": None,
    }

    @staticmethod
    def screen(dashboard: InteractiveDashboard) -> list[str]:
        return dashboard._render(dashboard.state.snapshot).plain.splitlines()

    @staticmethod
    def with_download(output_path: str) -> InteractiveDashboard:
        state = AppState()
        view = DownloadView(
            id=1,
            url="http://127.0.0.1:9/clip.mp4",
            output_path=output_path,
            status="downloading",
            downloaded_bytes=50,
            total_bytes=100,
            error=None,
            progress=50.0,
            speed_bytes_per_sec=0.0,
        )
        state.publish(AppSnapshot(downloads=(view,)))
        return InteractiveDashboard(app_state=state)

    def test_a_download_row(self) -> None:
        dashboard = self.with_download(f"/downloads/{self.NAME}")

        row = next(line for line in self.screen(dashboard) if line.startswith("  #1"))

        assert row.startswith(f"  #1    {self.NAME:<30} downloading ")
        assert "50.0%" in row

    @pytest.mark.parametrize(
        "name", ["back\\", "back\\\\", "b" * 29 + "\\", "b" * 28 + "\\\\"]
    )
    def test_a_download_row_ending_in_a_backslash(self, name: str) -> None:
        """The closing tag after the name stays a tag; a name of 30 cells, the
        row's whole name column, has no padding between them (#117)."""
        dashboard = self.with_download(f"/downloads/{name}")

        row = next(line for line in self.screen(dashboard) if line.startswith("  #1"))

        assert row.startswith(f"  #1    {name:<30} downloading ")
        assert "[/]" not in row

    async def test_a_list_line(self, run) -> None:
        shown = await run("list", record=self.DOWNLOADING)

        assert shown[1:] == [
            f"  #1: {self.NAME:<30} [downloading ] 0/Unknown bytes"
        ]

    @pytest.mark.parametrize("status", ["pending", "paused", "completed", "failed"])
    async def test_each_status_in_list(self, run, status: str) -> None:
        shown = await run("list", record={**RECORD, "status": status})

        assert f" [{status:<12}] " in shown[1]

    async def test_an_error_line(self, run) -> None:
        record = {**RECORD, "error": "HTTP 403 [x] from the server"}

        shown = await run("info 1", record=record)

        assert "  Error: HTTP 403 [x] from the server" in shown

    async def test_a_refusal(self, run) -> None:
        refusal = {"error": {"code": 400, "message": "Cannot pause [x]"}}

        shown = await run("pause 1", answers={"PAUSE_DOWNLOAD": (True, refusal, None)})

        assert shown == ["Error pause download #1: Cannot pause [x]"]

    @pytest.mark.parametrize("command", ["list", "info 1", "pause 1", "flush"])
    async def test_a_request_that_failed(self, run, command: str) -> None:
        failure = (False, None, "connection [x] reset")
        answers = dict.fromkeys(
            ["LIST_DOWNLOADS", "GET_DOWNLOAD", "PAUSE_DOWNLOAD"], failure
        )

        shown = await run(command, answers=answers)

        assert len(shown) == 1
        assert shown[0].startswith("Error")
        assert shown[0].endswith(": connection [x] reset")

    async def test_a_url_file_that_cannot_be_read(self, run, tmp_path: Path) -> None:
        missing = tmp_path / "[x]-urls.txt"

        shown = await run(f"download -i {missing}")

        assert len(shown) == 1
        assert shown[0].startswith("Error reading URL file: ")
        assert str(missing) in shown[0]

    async def test_an_invalid_id(self, run) -> None:
        assert await run("pause [x]") == ["Invalid download ID '[x]'"]

    @pytest.mark.parametrize("note", ["saved as [hd] b\\", "saved as [hd] b\\\\"])
    async def test_a_note_ending_in_a_backslash(self, run, note: str) -> None:
        """The note is yellow to its end, then its closing tag."""
        added = {"download_id": 2, "status": "pending", "note": note}

        shown = await run(
            "download http://127.0.0.1:9/b",
            answers={"ADD_DOWNLOAD": (True, added, None)},
        )

        assert shown == ["Added 1 download(s).", note]

    def test_a_typed_unknown_command(self) -> None:
        dashboard = InteractiveDashboard(app_state=AppState())
        dashboard.command.set_text("[x] clip")

        dashboard._on_enter(None)

        assert self.screen(dashboard)[-1] == (
            "Unknown command: '[x] clip' (type 'help' for commands)"
        )

    def test_the_reason_the_service_is_disconnected(self) -> None:
        dashboard = InteractiveDashboard(app_state=AppState())
        dashboard.state.set_connection(
            service_connected=False, last_error="[Errno 111] [x] refused"
        )

        assert "Service: DISCONNECTED ([Errno 111] [x] refused)" in self.screen(
            dashboard
        )
