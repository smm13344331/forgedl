"""Tests for the client API (``forgedl.api``) that the CLI and the app share.

The requests run against a fake transport and the service's lifecycle against
a fake one, so no service starts here. The import checks run in a fresh
interpreter, so they see what an import loads and leave this run's modules
alone.
"""

from __future__ import annotations

import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

import forgedl.api as api
from forgedl.interactive.app import CommandExecutor
from forgedl.interactive.app_state import AppState
from forgedl.interactive.command_interface import ParsedCommand
from forgedl.interactive.producer import ServiceProducer

# A meta path finder that refuses the named top-level packages, so an import
# of one of them fails at once.
_BLOCKER = """
import sys

BLOCKED = {blocked!r}


class Refuse:
    def find_spec(self, name, path=None, target=None):
        if name.split(".")[0] in BLOCKED:
            raise ImportError(f"{{name}} is not to be imported here")
        return None


sys.meta_path.insert(0, Refuse())
"""


def _run_isolated(blocked: set[str], body: str) -> subprocess.CompletedProcess:
    script = _BLOCKER.format(blocked=sorted(blocked)) + textwrap.dedent(body)
    return subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=60,
    )


class TestImports:
    def test_the_service_imports_without_typer(self) -> None:
        """#6: the service imported cli.py for three helpers, and so Typer."""
        result = _run_isolated(
            {"typer"},
            """
            assert "typer" not in sys.modules
            import forgedl.service
            assert "typer" not in sys.modules
            assert "forgedl.cli" not in sys.modules
            """,
        )
        assert result.returncode == 0, result.stderr

    def test_the_api_imports_no_front_end(self) -> None:
        result = _run_isolated(
            {"typer", "rich", "prompt_toolkit"},
            """
            import forgedl.api
            for name in ("typer", "rich", "prompt_toolkit", "forgedl.cli"):
                assert name not in sys.modules, name
            """,
        )
        assert result.returncode == 0, result.stderr


class Wire:
    """A fake transport: answers each method from a table, records each request."""

    def __init__(self, **answers) -> None:
        self.answers = answers
        self.sent: list[tuple[str, dict]] = []

    def __call__(self, method: str, params: dict):
        self.sent.append((method, params))
        return self.answers.get(method, (False, None, f"no answer for {method}"))


def ok(result):
    return True, result, None


RECORD = {
    "id": 1,
    "url": "https://example.com/a.bin",
    "output_path": "/d/a.bin",
    "status": "completed",
    "downloaded_bytes": 10,
    "total_bytes": 10,
    "error": None,
    "created_at": 1,
    "updated_at": 2,
    "chunks": [],
    "sha256": "abc",
}


class TestRequests:
    def test_add_names_the_path(self) -> None:
        wire = Wire(ADD_DOWNLOAD=ok({"download_id": 7, "status": "pending"}))
        added = api.ServiceAPI(wire).add("https://example.com/a.bin", Path("x/a.bin"))
        assert added == api.Added(7, "https://example.com/a.bin", Path("x/a.bin"))
        assert wire.sent == [
            ("ADD_DOWNLOAD", {"url": "https://example.com/a.bin", "output_path": "x/a.bin"})
        ]

    def test_add_without_a_path_names_none(self) -> None:
        wire = Wire(ADD_DOWNLOAD=ok({"download_id": 7}))
        api.ServiceAPI(wire).add("https://example.com/a.bin")
        assert wire.sent == [("ADD_DOWNLOAD", {"url": "https://example.com/a.bin"})]

    def test_default_output_path_is_the_urls_file_name(self) -> None:
        assert api.default_output_path("https://example.com/d/a%20b.iso") == Path("a b.iso")
        assert api.default_output_path("https://example.com/") == Path("download.bin")

    @pytest.mark.parametrize(
        ("answer", "error", "message"),
        [
            ((False, None, "Connection failed"), api.RequestFailed, "Connection failed"),
            (ok(None), api.UnexpectedReply, "Unknown error"),
            (ok({"error": {"code": 400, "message": "Missing URL"}}), api.ServiceRefused, "Missing URL"),
        ],
    )
    def test_add_errors(self, answer, error, message) -> None:
        with pytest.raises(error) as raised:
            api.ServiceAPI(Wire(ADD_DOWNLOAD=answer)).add("https://example.com/a.bin")
        assert str(raised.value) == message

    def test_list_and_info_are_typed(self) -> None:
        wire = Wire(
            LIST_DOWNLOADS=ok({"downloads": [RECORD]}),
            GET_DOWNLOAD=ok({"download": RECORD}),
        )
        service = api.ServiceAPI(wire)
        (listed,) = service.list_downloads()
        assert listed == service.info(1)
        assert (listed.id, listed.status, listed.sha256, listed.verified_at) == (
            1, "completed", "abc", None,
        )

    def test_a_list_without_downloads_is_unexpected(self) -> None:
        with pytest.raises(api.UnexpectedReply, match="Failed to retrieve download list"):
            api.ServiceAPI(Wire(LIST_DOWNLOADS=ok({}))).list_downloads()

    def test_info_of_an_unknown_download(self) -> None:
        wire = Wire(GET_DOWNLOAD=ok({"error": {"code": 404, "message": "nope"}}))
        with pytest.raises(api.DownloadNotFound):
            api.ServiceAPI(wire).info(9)

    def test_changes_give_the_status_or_the_refusal(self) -> None:
        wire = Wire(
            PAUSE_DOWNLOAD=ok({"status": "paused"}),
            RESUME_DOWNLOAD=ok(None),
            RETRY_DOWNLOAD=ok({"error": {"code": 409, "message": "file exists"}}),
        )
        service = api.ServiceAPI(wire)
        assert service.pause(3) == api.Changed(3, "paused")
        assert service.resume(3) == api.Changed(3, None)
        with pytest.raises(api.ServiceRefused) as raised:
            service.retry(3)
        assert (raised.value.code, raised.value.message) == (409, "file exists")
        assert wire.sent[0] == ("PAUSE_DOWNLOAD", {"download_id": 3})

    def test_verify(self) -> None:
        wire = Wire(VERIFY_DOWNLOAD=ok({"verified": False, "verification_error": "size"}))
        result = api.ServiceAPI(wire).verify(4, "ff")
        assert wire.sent == [("VERIFY_DOWNLOAD", {"download_id": 4, "expected_sha256": "ff"})]
        assert (result.verified, result.verification_error) == (False, "size")
        queued = api.Verification.from_reply(4, {"verification_in_progress": True})
        assert queued.in_progress and queued.verified is None
        assert api.Verification.from_reply(4, None).verified is None

    def test_bulk_results_and_their_counts(self) -> None:
        wire = Wire(
            BULK_PAUSE_DOWNLOADS=ok(
                {
                    "results": [
                        {"download_id": 1, "status": "paused"},
                        {"download_id": 2, "status": "skipped"},
                    ],
                    "summary": {"eligible": 2, "paused": 1, "skipped": 1},
                }
            )
        )
        outcome = api.ServiceAPI(wire).pause_all()
        assert [item.status for item in outcome.items] == ["paused", "skipped"]
        assert outcome.items[1].reason == "unknown"
        assert (outcome.summary.paused, outcome.summary.failed) == (1, 0)
        assert api.BulkResult.from_reply(None) == api.BulkResult()

    def test_flush_finds_and_deletes(self) -> None:
        wire = Wire(
            LIST_DOWNLOADS=ok({"downloads": [RECORD]}),
            GET_HISTORY=ok({"downloads": []}),
            DELETE_HISTORY=ok({"deleted": 1}),
        )
        service = api.ServiceAPI(wire)
        assert [d.id for d in service.flushable(delete_all=True)] == [1]
        assert service.flushable() == []
        assert service.delete((1,)) == 1
        assert wire.sent[1] == ("GET_HISTORY", {"statuses": list(api.FLUSHABLE_STATUSES)})
        assert wire.sent[2] == ("DELETE_HISTORY", {"download_ids": [1]})
        assert api.ServiceAPI(Wire()).flushable() == []  # no reply: nothing to delete

    def test_health(self) -> None:
        wire = Wire(HEALTH=ok({"running": True, "pid": 5, "lock_fd": 3}))
        assert api.ServiceAPI(wire).health() == api.Health(True, 5, True, 0)

    def test_the_default_transport_needs_a_running_service(self, monkeypatch) -> None:
        monkeypatch.setattr(api, "get_lifecycle", lambda: FakeLifecycle(running=False))
        with pytest.raises(api.RequestFailed, match="Service is not running"):
            api.ServiceAPI().pause(1)


class FakeLifecycle:
    """Stands in for ServiceLifecycle; records starts and shutdowns."""

    def __init__(self, running: bool = True, start=(True, None), stops: bool = True):
        self.running = running
        self.start = start
        self.stops = stops
        self.starts: list[dict] = []
        self.shutdowns = 0
        self.socket_path = Path("/nonexistent/forgedl.sock")

    def is_service_running(self) -> bool:
        return self.running

    def start_detached_service(self, **kwargs):
        self.starts.append(kwargs)
        self.running = self.start[0]
        return self.start

    def send_shutdown(self, timeout: float = 5.0) -> bool:
        self.shutdowns += 1
        if self.stops:
            self.running = False
        return True


class TestTheService:
    def test_ensure_service_starts_one_that_is_stopped(self) -> None:
        running = FakeLifecycle()
        assert api.ensure_service(running) is False and running.starts == []
        stopped = FakeLifecycle(running=False)
        assert api.ensure_service(stopped) is True
        assert stopped.starts == [{}]

    def test_a_failed_start_says_why(self) -> None:
        lifecycle = FakeLifecycle(running=False, start=(False, "port in use"))
        with pytest.raises(api.ServiceStartFailed, match="port in use"):
            api.ensure_service(lifecycle)
        with pytest.raises(api.ServiceStartFailed, match="port in use"):
            api.start_service(3.0, lifecycle)
        assert lifecycle.starts[-1] == {"socket_timeout": 3.0}

    def test_start_service_when_running(self) -> None:
        assert api.start_service(lifecycle=FakeLifecycle()) is False

    def test_stop_service(self) -> None:
        assert api.stop_service(lifecycle=FakeLifecycle(running=False)) is False
        lifecycle = FakeLifecycle()
        assert api.stop_service(1.0, lifecycle) is True
        assert lifecycle.shutdowns == 1
        with pytest.raises(api.StopTimeout):
            api.stop_service(0.0, FakeLifecycle(stops=False), grace=0.05)

    def test_a_refused_shutdown(self) -> None:
        lifecycle = FakeLifecycle()
        lifecycle.send_shutdown = lambda timeout=5.0: False
        with pytest.raises(api.ShutdownFailed):
            api.stop_service(lifecycle=lifecycle)

    def test_status(self, monkeypatch) -> None:
        stopped = api.service_status(FakeLifecycle(running=False))
        assert not stopped.running and stopped.health is None

        monkeypatch.setattr(api, "send_ipc_request", Wire(HEALTH=ok({"running": True})))
        healthy = api.service_status(FakeLifecycle())
        assert healthy.health == api.Health(running=True)
        assert healthy.socket_exists is None

        monkeypatch.setattr(api, "send_ipc_request", Wire())
        silent = api.service_status(FakeLifecycle())
        assert silent.health is None
        assert silent.error == "no answer for HEALTH"
        assert silent.socket_exists is False


class ScriptedClient:
    """Stands in for IPCClient."""

    def __init__(self, connected: bool = True, subscribe_error=None) -> None:
        self.connected = connected
        self.subscribe_error = subscribe_error
        self.requests: list[tuple[str, dict]] = []
        self.answer = ({"status": "paused"}, None)

    def connect(self, timeout: float = 5.0) -> bool:
        return self.connected

    def disconnect(self) -> None:
        self.connected = False

    def is_connected(self) -> bool:
        return self.connected

    def subscribe(self, timeout: float = 5.0):
        return self.subscribe_error

    def clear_events(self) -> None:
        pass

    def read_event(self, timeout: float = 1.0):
        return None

    def send_request(self, method, params, timeout=30.0):
        self.requests.append((method, params))
        return self.answer


class TestEventStream:
    def test_send(self) -> None:
        client = ScriptedClient()
        stream = api.EventStream(client)
        assert stream.send("PAUSE_DOWNLOAD", {"download_id": 1}) == (
            True, {"status": "paused"}, None,
        )
        client.answer = (None, "Request timeout")
        assert stream.send("HEALTH", {}) == (False, None, "Request timeout")
        client.connected = False
        assert stream.send("HEALTH", {}) == (False, None, api.NOT_CONNECTED)

    def test_a_refused_subscription_raises(self) -> None:
        stream = api.EventStream(ScriptedClient(subscribe_error="Could not subscribe"))
        with pytest.raises(api.RequestFailed, match="Could not subscribe"):
            stream.subscribe()

    def test_open_with_no_service(self, tmp_path: Path) -> None:
        with pytest.raises(api.ServiceNotRunning):
            api.EventStream.open(tmp_path / "none.sock", connect_timeout=0.1)


class TestTheAppUsesTheAPI:
    """#6: the app's commands and its service start go through the API."""

    class Producer:
        def __init__(self, wire: Wire) -> None:
            self.api = api.ServiceAPI(wire)

    def _run(self, wire: Wire, text: str):
        command, *args = text.split()
        parsed = ParsedCommand(raw=text, command=command, args=args)
        return CommandExecutor(self.Producer(wire)).execute(parsed, None)

    def test_commands(self) -> None:
        wire = Wire(
            PAUSE_DOWNLOAD=ok({"status": "paused"}),
            ADD_DOWNLOAD=ok({"download_id": 2}),
            LIST_DOWNLOADS=ok({"downloads": [RECORD]}),
            GET_DOWNLOAD=ok({"download": RECORD}),
        )
        assert "Pause download #3" in self._run(wire, "pause 3").plain
        assert "Added 1 download(s)" in self._run(wire, "download https://example.com/b.bin").plain
        assert "a.bin" in self._run(wire, "list").plain
        assert "Download #1" in self._run(wire, "info 1").plain
        assert wire.sent[:2] == [
            ("PAUSE_DOWNLOAD", {"download_id": 3}),
            ("ADD_DOWNLOAD", {"url": "https://example.com/b.bin"}),
        ]

    def test_errors(self) -> None:
        wire = Wire(
            CANCEL_DOWNLOAD=ok({"error": {"code": 404, "message": "Download 5 not found"}}),
            GET_DOWNLOAD=ok({"error": {"code": 404, "message": "nope"}}),
        )
        assert "Download 5 not found" in self._run(wire, "cancel 5").plain
        assert "Download #5 not found" in self._run(wire, "info 5").plain
        assert "no answer for LIST_DOWNLOADS" in self._run(wire, "list").plain

    def test_the_producer_sends_on_its_connection(self) -> None:
        client = ScriptedClient()
        producer = ServiceProducer(AppState(), FakeLifecycle(), client)
        assert not hasattr(producer, "submit")
        assert producer.api.pause(1) == api.Changed(1, "paused")
        assert client.requests == [("PAUSE_DOWNLOAD", {"download_id": 1})]

    def test_the_producer_starts_the_service_through_the_api(self) -> None:
        lifecycle = FakeLifecycle(running=False, start=(False, "no"))
        producer = ServiceProducer(AppState(), lifecycle, ScriptedClient())
        assert producer.ensure_service() is False
        assert lifecycle.starts == [{}]
