"""Tests for the client API (``forgedl.api``) that the CLI and the app share.

The requests run against a fake transport and the service's lifecycle against
a fake one, so no service starts here. The import checks run in a fresh
interpreter, so they see what an import loads and leave this run's modules
alone.
"""

from __future__ import annotations

import inspect
import subprocess
import sys
import textwrap
import time
from importlib import metadata
from pathlib import Path

import pytest

import forgedl.api as api
from forgedl.interactive.app import CommandExecutor
from forgedl.interactive.app_state import AppState
from forgedl.interactive.command_interface import ParsedCommand
from forgedl.interactive.producer import ServiceProducer

if sys.version_info >= (3, 11):
    import tomllib
else:
    import tomli as tomllib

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
    def test_add_names_a_relative_path_in_this_folder(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The service runs in a folder of its own: a relative path goes
        resolved against the sender's (#37)."""
        monkeypatch.chdir(tmp_path)
        wire = Wire(ADD_DOWNLOAD=ok({"download_id": 7, "status": "pending"}))
        added = api.ServiceAPI(wire).add("https://example.com/a.bin", Path("x/a.bin"))
        assert added == api.Added(7, "https://example.com/a.bin", tmp_path / "x/a.bin")
        assert wire.sent == [
            (
                "ADD_DOWNLOAD",
                {"url": "https://example.com/a.bin", "output_path": f"{tmp_path}/x/a.bin"},
            )
        ]

    def test_add_from_a_deleted_folder_says_the_folder_is_gone(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """#90: a relative path from a folder deleted under the process names
        nothing: ``os.getcwd`` fails, and the ``FileNotFoundError`` reached the
        caller as it was. It is a :class:`~forgedl.api.FolderGone` that says
        so, a :class:`~forgedl.api.ServiceError`, and nothing is sent; an
        absolute path still goes."""
        gone = tmp_path / "x"
        gone.mkdir()
        monkeypatch.chdir(gone)
        gone.rmdir()
        wire = Wire(ADD_DOWNLOAD=ok({"download_id": 7}))
        for relative in (Path("."), Path("a.bin"), Path("~tmp.bin")):
            with pytest.raises(api.FolderGone, match="^The current folder no longer exists"):
                api.ServiceAPI(wire).add("https://example.com/a.bin", relative)
        assert issubclass(api.FolderGone, api.ServiceError)
        assert wire.sent == []
        added = api.ServiceAPI(wire).add("https://example.com/a.bin", tmp_path / "a.bin")
        assert added.output_path == tmp_path / "a.bin"

    def test_add_names_an_absolute_path_as_given(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        wire = Wire(ADD_DOWNLOAD=ok({"download_id": 7}))
        added = api.ServiceAPI(wire).add("https://example.com/a.bin", Path("/d/../a.bin"))
        assert added.output_path == Path("/d/../a.bin")
        assert wire.sent == [
            ("ADD_DOWNLOAD", {"url": "https://example.com/a.bin", "output_path": "/d/../a.bin"})
        ]

    def test_add_names_a_home_path_in_the_home_folder(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A leading ``~`` is the home folder, not a folder named ``~`` in
        this one."""
        home = tmp_path / "home"
        monkeypatch.setenv("HOME", str(home))
        monkeypatch.chdir(tmp_path)
        wire = Wire(ADD_DOWNLOAD=ok({"download_id": 7}))
        added = api.ServiceAPI(wire).add("https://example.com/a.bin", Path("~/x.bin"))
        assert added.output_path == home / "x.bin"
        assert wire.sent == [
            ("ADD_DOWNLOAD", {"url": "https://example.com/a.bin", "output_path": f"{home}/x.bin"})
        ]

    def test_add_names_a_tilde_name_of_no_user_in_this_folder(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A ``~name`` that names no user is kept as written, as the shell
        keeps it: ``Path.expanduser`` raised and nothing was sent."""
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        monkeypatch.chdir(tmp_path)
        wire = Wire(ADD_DOWNLOAD=ok({"download_id": 7}))
        added = api.ServiceAPI(wire).add("https://example.com/a.bin", Path("~tmp.bin"))
        assert added.output_path == tmp_path / "~tmp.bin"
        assert wire.sent == [
            (
                "ADD_DOWNLOAD",
                {"url": "https://example.com/a.bin", "output_path": f"{tmp_path}/~tmp.bin"},
            )
        ]

    async def test_the_async_add_names_a_relative_path_in_this_folder(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        sent: list[tuple[str, dict]] = []

        async def wire(method: str, params: dict):
            sent.append((method, params))
            return True, {"download_id": 7}, None

        added = await api.AsyncServiceAPI(wire).add("https://example.com/a.bin", "a.bin")
        assert added.output_path == tmp_path / "a.bin"
        assert sent == [
            (
                "ADD_DOWNLOAD",
                {"url": "https://example.com/a.bin", "output_path": f"{tmp_path}/a.bin"},
            )
        ]

    def test_add_without_a_path_names_none(self) -> None:
        wire = Wire(ADD_DOWNLOAD=ok({"download_id": 7}))
        api.ServiceAPI(wire).add("https://example.com/a.bin")
        assert wire.sent == [("ADD_DOWNLOAD", {"url": "https://example.com/a.bin"})]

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

    def test_add_gives_the_file_the_service_saves_to(self) -> None:
        # A folder given gets the URL's file name in it, and the reply names
        # that file (#54).
        wire = Wire(ADD_DOWNLOAD=ok({"download_id": 7, "output_path": "/d/a.bin"}))
        added = api.ServiceAPI(wire).add("https://example.com/a.bin", Path("/d"))
        assert added == api.Added(7, "https://example.com/a.bin", Path("/d/a.bin"))

    def test_add_gives_the_services_note(self) -> None:
        # Another download holds the URL's file name: the service saves under a
        # free one and says so (#41).
        note = "/d/a.bin is already the destination of download 6 (pending): saved as a (1).bin"
        wire = Wire(
            ADD_DOWNLOAD=ok({"download_id": 7, "output_path": "/d/a (1).bin", "note": note})
        )
        added = api.ServiceAPI(wire).add("https://example.com/a.bin", Path("/d"))
        assert added == api.Added(7, "https://example.com/a.bin", Path("/d/a (1).bin"), note)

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
        assert result.size_mismatch is False
        larger = api.Verification.from_reply(4, {"verified": False, "size_mismatch": True})
        assert larger.size_mismatch is True
        assert (result.sha256_changed, result.stored_sha256) == (False, None)
        changed = api.Verification.from_reply(
            4, {"verified": False, "sha256_changed": True, "stored_sha256": "ee"}
        )
        assert (changed.sha256_changed, changed.stored_sha256) == (True, "ee")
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

    def test_a_bulk_verify_names_each_failure(self) -> None:
        """#36: verify --all's size and stored SHA-256 failures, and their count."""
        wire = Wire(
            BULK_VERIFY_DOWNLOADS=ok(
                {
                    "results": [
                        {
                            "download_id": 1,
                            "verified": False,
                            "size_mismatch": True,
                            "expected_size": 10,
                            "size": 6,
                            "error": "Size mismatch: expected 10 bytes, the file has 6",
                        },
                        {
                            "download_id": 2,
                            "verified": False,
                            "sha256_changed": True,
                            "sha256": "aa",
                            "stored_sha256": "bb",
                        },
                    ],
                    "summary": {"size_mismatches": 1, "invalid_checksums": 1},
                }
            )
        )
        outcome = api.ServiceAPI(wire).verify_all()
        size, changed = outcome.items
        assert (size.size_mismatch, size.expected_size, size.size) == (True, 10, 6)
        assert size.error == "Size mismatch: expected 10 bytes, the file has 6"
        assert (changed.sha256_changed, changed.stored_sha256) == (True, "bb")
        assert not (size.sha256_changed or changed.size_mismatch)
        assert (outcome.summary.size_mismatches, outcome.summary.invalid_checksums) == (
            1,
            1,
        )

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

    def test_a_delete_the_service_refused_is_an_error(self) -> None:
        """#50: a download the delete cancelled did not stop in time, and no
        record was deleted; that is not 0 records deleted."""
        refused = {"error": {"code": 503, "message": "Download 1 did not stop"}}
        wire = Wire(DELETE_HISTORY=ok(refused))
        with pytest.raises(api.ServiceRefused, match="Download 1 did not stop"):
            api.ServiceAPI(wire).delete((1,))

    @pytest.mark.parametrize("delete_all", [False, True])
    def test_a_failed_read_of_the_flush_list_is_an_error(self, delete_all) -> None:
        """#35: a list the service could not read was an empty one, so flush
        said there was nothing to delete."""
        no_list = Wire(LIST_DOWNLOADS=ok(None), GET_HISTORY=ok(None))
        with pytest.raises(api.UnexpectedReply, match="Failed to retrieve"):
            api.ServiceAPI(no_list).flushable(delete_all=delete_all)
        with pytest.raises(api.RequestFailed):
            api.ServiceAPI(Wire()).flushable(delete_all=delete_all)  # no reply

    def test_health(self) -> None:
        wire = Wire(HEALTH=ok({"running": True, "pid": 5, "lock_fd": 3}))
        assert api.ServiceAPI(wire).health() == api.Health(True, 5, True, 0)

    def test_the_default_transport_needs_a_running_service(self, monkeypatch) -> None:
        monkeypatch.setattr(api, "get_lifecycle", lambda: FakeLifecycle(running=False))
        with pytest.raises(api.RequestFailed, match="Service is not running"):
            api.ServiceAPI().pause(1)


def _public(cls) -> dict[str, object]:
    return {
        name: member
        for name, member in vars(cls).items()
        if callable(member) and not name.startswith("_")
    }


# Each request of the API with answers that give a result, a refusal or none.
_CASES = [
    ("add", ("https://example.com/a.bin", Path("x/a.bin")), {"ADD_DOWNLOAD": ok({"download_id": 7})}),
    ("add", ("https://example.com/a.bin",), {"ADD_DOWNLOAD": ok(None)}),
    ("add", ("https://example.com/a.bin",), {"ADD_DOWNLOAD": ok({"error": {"code": 400, "message": "no"}})}),
    ("list_downloads", (), {"LIST_DOWNLOADS": ok({"downloads": [RECORD]})}),
    ("list_downloads", (), {"LIST_DOWNLOADS": ok({})}),
    ("history", (["failed"],), {"GET_HISTORY": ok({"downloads": [RECORD]})}),
    ("info", (1,), {"GET_DOWNLOAD": ok({"download": RECORD})}),
    ("info", (9,), {"GET_DOWNLOAD": ok({"error": {"code": 404, "message": "nope"}})}),
    ("flushable", (True,), {"LIST_DOWNLOADS": ok({"downloads": [RECORD]})}),
    ("flushable", (), {}),
    ("delete", ((1, 2),), {"DELETE_HISTORY": ok({"deleted": 2})}),
    ("delete", ((1,),), {"DELETE_HISTORY": ok({"error": {"code": 503, "message": "no"}})}),
    ("pause", (3,), {"PAUSE_DOWNLOAD": ok({"status": "paused"})}),
    ("resume", (3,), {"RESUME_DOWNLOAD": ok(None)}),
    ("cancel", (3,), {"CANCEL_DOWNLOAD": ok({"status": "cancelled"})}),
    ("retry", (3,), {"RETRY_DOWNLOAD": ok({"error": {"code": 409, "message": "file exists"}})}),
    ("verify", (4, "ff"), {"VERIFY_DOWNLOAD": ok({"verified": True, "sha256": "ff"})}),
    ("pause_all", (), {"BULK_PAUSE_DOWNLOADS": ok({"results": [{"download_id": 1}]})}),
    ("resume_all", (), {"BULK_RESUME_DOWNLOADS": ok({"summary": {"resumed": 1}})}),
    ("retry_all", (), {"BULK_RETRY_DOWNLOADS": ok({"error": {"code": 500, "message": "x"}})}),
    ("verify_all", (), {"BULK_VERIFY_DOWNLOADS": ok({"summary": {"verified": 2}})}),
    ("health", (), {"HEALTH": ok({"running": True, "pid": 5})}),
    ("health", (), {}),
]


class TestTheAsyncForm:
    """#7: the async API asks and answers as the sync one does."""

    def test_every_request_has_an_async_form_with_its_parameters(self) -> None:
        sync, async_ = _public(api.ServiceAPI), _public(api.AsyncServiceAPI)
        assert set(sync) == set(async_)
        for name, method in sync.items():
            assert inspect.iscoroutinefunction(async_[name]), name
            assert inspect.signature(async_[name]).parameters.keys() == (
                inspect.signature(method).parameters.keys()
            ), name

    def test_every_request_is_in_the_cases(self) -> None:
        assert {name for name, _, _ in _CASES} == set(_public(api.ServiceAPI))

    @pytest.mark.parametrize(("name", "args", "answers"), _CASES)
    async def test_the_same_request_and_answer(self, name, args, answers) -> None:
        def outcome(call):
            try:
                return "returned", call()
            except api.ServiceError as exc:
                return type(exc).__name__, str(exc)

        sync_wire, async_wire = Wire(**answers), AsyncWire(**answers)
        expected = outcome(lambda: getattr(api.ServiceAPI(sync_wire), name)(*args))
        try:
            got = "returned", await getattr(api.AsyncServiceAPI(async_wire), name)(*args)
        except api.ServiceError as exc:
            got = type(exc).__name__, str(exc)
        assert got == expected
        assert async_wire.sent == sync_wire.sent


class FakeLifecycle:
    """Stands in for ServiceLifecycle; records starts and shutdowns."""

    def __init__(self, running: bool = True, start=(True, None), stops: bool = True):
        self.running = running
        self.start = start
        self.stops = stops
        self.starts: list[dict] = []
        self.shutdowns = 0
        self.shutdown_timeouts: list[float] = []
        self.socket_path = Path("/nonexistent/forgedl.sock")

    def is_service_running(self) -> bool:
        return self.running

    def is_service_alive(self) -> bool:
        return self.is_service_running()

    def start_detached_service(self, **kwargs):
        self.starts.append(kwargs)
        self.running = self.start[0]
        return self.start

    def send_shutdown(self, timeout: float = 5.0) -> bool:
        self.shutdowns += 1
        self.shutdown_timeouts.append(timeout)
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
        assert lifecycle.starts[-1] == {"socket_timeout": 3.0, "log_level": None}
        with pytest.raises(api.ServiceStartFailed, match="port in use"):
            api.start_service(3.0, lifecycle, log_level="debug")
        assert lifecycle.starts[-1] == {"socket_timeout": 3.0, "log_level": "debug"}

    def test_start_service_when_running(self) -> None:
        assert api.start_service(lifecycle=FakeLifecycle()) is False

    @pytest.mark.parametrize("timeout", [0.0, -1.0, float("nan"), float("inf")])
    def test_a_start_with_no_time_to_start_is_not_made(self, timeout) -> None:
        """#69: a start given 0 s or less, or nan, failed at once and stopped
        the service it had started; one given inf could wait for ever."""
        lifecycle = FakeLifecycle(running=False)
        with pytest.raises(ValueError, match="a number of seconds, more than 0"):
            api.start_service(timeout, lifecycle)
        assert lifecycle.starts == []

    def test_stop_service(self) -> None:
        assert api.stop_service(lifecycle=FakeLifecycle(running=False)) is False
        lifecycle = FakeLifecycle()
        assert api.stop_service(1.0, lifecycle) is True
        assert lifecycle.shutdowns == 1
        with pytest.raises(api.StopTimeout):
            api.stop_service(0.0, FakeLifecycle(stops=False), grace=0.05)

    def test_stop_service_sends_its_timeout_and_waits_it_out(self) -> None:
        """#39: the timeout goes to the service, which waits that long for its
        downloads; the stop waits for it that long and the grace more."""
        lifecycle = FakeLifecycle()
        api.stop_service(lifecycle=lifecycle)
        assert lifecycle.shutdown_timeouts == [api.SHUTDOWN_TIMEOUT]

        class Slow(FakeLifecycle):
            """A service that goes 0.5 s after the shutdown: its wait of
            0.4 s, then its own stop."""

            def send_shutdown(self, timeout: float = 5.0) -> bool:
                self.gone_at = time.monotonic() + timeout + 0.1
                return super().send_shutdown(timeout)

            def is_service_running(self) -> bool:
                gone_at = getattr(self, "gone_at", None)
                return gone_at is None or time.monotonic() < gone_at

        slow = Slow(stops=False)
        started = time.monotonic()
        assert api.stop_service(0.4, slow, grace=0.5) is True
        assert slow.shutdown_timeouts == [0.4]
        assert time.monotonic() - started >= 0.5

    def test_a_refused_shutdown(self) -> None:
        lifecycle = FakeLifecycle()
        lifecycle.send_shutdown = lambda timeout=5.0: False
        with pytest.raises(api.ShutdownFailed):
            api.stop_service(lifecycle=lifecycle)

    @pytest.mark.parametrize("timeout", [float("inf"), float("nan"), -1.0])
    def test_a_timeout_the_service_would_refuse_is_not_sent(self, timeout) -> None:
        """#69: the stop says why, instead of the service's refusal."""
        lifecycle = FakeLifecycle()
        with pytest.raises(ValueError, match="a number of seconds, 0 or more"):
            api.stop_service(timeout, lifecycle)
        assert lifecycle.shutdowns == 0 and lifecycle.running

    def test_status(self, monkeypatch) -> None:
        stopped = api.service_status(FakeLifecycle(running=False))
        assert not stopped.running and stopped.health is None

        monkeypatch.setattr(api, "send_ipc_request", Wire(HEALTH=ok({"running": True})))
        healthy = api.service_status(FakeLifecycle())
        assert healthy.health == api.Health(running=True)
        assert not healthy.health.stopping
        assert healthy.socket_exists is None

        monkeypatch.setattr(
            api,
            "send_ipc_request",
            Wire(HEALTH=ok({"running": False, "stopping": True, "stop_in": 27.5})),
        )
        stopping = api.service_status(FakeLifecycle())
        assert stopping.health == api.Health(running=False, stop_in=27.5)
        assert stopping.health.stopping
        assert stopping.error is None and stopping.socket_exists is None

        monkeypatch.setattr(api, "send_ipc_request", Wire())
        silent = api.service_status(FakeLifecycle())
        assert silent.health is None
        assert silent.error == "no answer for HEALTH"
        assert silent.socket_exists is False


PROJECT = Path(__file__).resolve().parent.parent


def _pyproject_version() -> str:
    with open(PROJECT / "pyproject.toml", "rb") as file:
        return tomllib.load(file)["project"]["version"]


class TestOneVersion:
    """#18: the version is written only in pyproject.toml; the code reads it
    from the installed package's metadata."""

    def test_client_version_is_the_one_in_pyproject(self) -> None:
        assert api.client_version() == _pyproject_version()

    def test_status_reports_it(self) -> None:
        status = api.service_status(FakeLifecycle(running=False))
        assert status.client_version == _pyproject_version()

    def test_unknown_when_the_package_is_not_installed(self, monkeypatch) -> None:
        def not_installed(name: str) -> str:
            raise metadata.PackageNotFoundError(name)

        monkeypatch.setattr(metadata, "version", not_installed)
        assert api.client_version() == "unknown"

    def test_no_source_file_writes_the_version(self) -> None:
        version = _pyproject_version()
        for path in sorted((PROJECT / "src" / "forgedl").rglob("*.py")):
            text = path.read_text(encoding="utf-8")
            assert "__version__" not in text, path
            assert f'"{version}"' not in text and f"'{version}'" not in text, path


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


class AsyncWire(Wire):
    """:class:`Wire` as an async transport."""

    async def __call__(self, method: str, params: dict):
        return super().__call__(method, params)


class AsyncScriptedClient(ScriptedClient):
    """Stands in for AsyncIPCClient."""

    async def send_request(self, method, params, timeout=30.0):
        return super().send_request(method, params, timeout)


class TestTheAppUsesTheAPI:
    """#6: the app's commands and its service start go through the API; #7:
    the API's async form, on the app's loop."""

    class Producer:
        def __init__(self, wire: AsyncWire) -> None:
            self.api = api.AsyncServiceAPI(wire)

    async def _run(self, wire: AsyncWire, text: str):
        command, *args = text.split()
        parsed = ParsedCommand(raw=text, command=command, args=args)
        return await CommandExecutor(self.Producer(wire)).execute(parsed, None)

    async def test_commands(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.chdir(tmp_path)
        wire = AsyncWire(
            PAUSE_DOWNLOAD=ok({"status": "paused"}),
            ADD_DOWNLOAD=ok({"download_id": 2}),
            LIST_DOWNLOADS=ok({"downloads": [RECORD]}),
            GET_DOWNLOAD=ok({"download": RECORD}),
        )
        assert "Pause download #3" in (await self._run(wire, "pause 3")).plain
        added = await self._run(wire, "download https://example.com/b.bin")
        assert "Added 1 download(s)" in added.plain
        assert "a.bin" in (await self._run(wire, "list")).plain
        assert "Download #1" in (await self._run(wire, "info 1")).plain
        assert wire.sent[:2] == [
            ("PAUSE_DOWNLOAD", {"download_id": 3}),
            (
                "ADD_DOWNLOAD",
                {"url": "https://example.com/b.bin", "output_path": str(tmp_path)},
            ),
        ]

    async def test_download_names_the_file_in_the_apps_folder(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """#37: the app's download sends an absolute path in the folder it runs
        in, not the service's: with no -o that folder, where the service saves
        under the URL's file name, a relative -o resolved there, an absolute
        one as given, a ``~/`` one in the home folder, a ``~name`` that names
        no user as a name there; and -i sends the folder for each URL."""
        home = tmp_path / "home"
        monkeypatch.setenv("HOME", str(home))
        monkeypatch.chdir(tmp_path)
        (tmp_path / "urls.txt").write_text(
            "https://example.com/c.bin\nhttps://example.com/d/e.bin\n"
        )
        wire = AsyncWire(ADD_DOWNLOAD=ok({"download_id": 2}))
        for text in (
            "download https://example.com/b.bin",
            "download https://example.com/b.bin -o sub/rel.bin",
            "download https://example.com/b.bin -o /abs/x.bin",
            "download https://example.com/b.bin -o ~/x.bin",
            "download https://example.com/b.bin -o ~tmp.bin",
            "download -i urls.txt",
        ):
            assert "Added" in (await self._run(wire, text)).plain
        assert [params["output_path"] for _, params in wire.sent] == [
            str(tmp_path),
            f"{tmp_path}/sub/rel.bin",
            "/abs/x.bin",
            f"{home}/x.bin",
            f"{tmp_path}/~tmp.bin",
            str(tmp_path),
            str(tmp_path),
        ]

    async def test_download_from_a_deleted_folder_says_the_folder_is_gone(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """#90: the app run from a folder deleted under it showed
        ``Executor error: [Errno 2] No such file or directory`` for a download
        without -o or with a relative one; it says the folder is gone, sends
        nothing, and an absolute -o still goes.

        #104: it says so once, as the CLI's download does: ``download -i FILE``
        of 7 URLs printed the line once per URL, up to 5 times, under
        ``Added 0 download(s) from FILE.``."""
        urls = tmp_path / "urls.txt"
        urls.write_text("".join(f"https://example.com/{n}.bin\n" for n in range(7)))
        gone = tmp_path / "x"
        gone.mkdir()
        monkeypatch.chdir(gone)
        gone.rmdir()
        wire = AsyncWire(ADD_DOWNLOAD=ok({"download_id": 2}))
        for text in (
            "download https://example.com/b.bin",
            "download https://example.com/b.bin -o rel.bin",
            "download https://example.com/b.bin https://example.com/c.bin",
            f"download -i {urls}",
            f"download -i {urls} -o rel",
        ):
            shown = (await self._run(wire, text)).plain  # the markup the app prints
            assert shown.splitlines() == [f"[red]Error:[/] {api.FOLDER_GONE}"]
        assert wire.sent == []
        shown = await self._run(wire, f"download https://example.com/b.bin -o {tmp_path}/b")
        assert "Added 1 download(s)." in shown.plain

    async def test_errors(self) -> None:
        wire = AsyncWire(
            CANCEL_DOWNLOAD=ok({"error": {"code": 404, "message": "Download 5 not found"}}),
            GET_DOWNLOAD=ok({"error": {"code": 404, "message": "nope"}}),
        )
        assert "Download 5 not found" in (await self._run(wire, "cancel 5")).plain
        assert "Download #5 not found" in (await self._run(wire, "info 5")).plain
        assert "no answer for LIST_DOWNLOADS" in (await self._run(wire, "list")).plain

    async def test_the_producer_sends_on_its_connection(self) -> None:
        client = AsyncScriptedClient()
        producer = ServiceProducer(AppState(), FakeLifecycle(), client)
        assert not hasattr(producer, "submit")
        assert not hasattr(producer, "run_on_pool")
        assert await producer.api.pause(1) == api.Changed(1, "paused")
        assert client.requests == [("PAUSE_DOWNLOAD", {"download_id": 1})]

    def test_the_producer_starts_the_service_through_the_api(self) -> None:
        lifecycle = FakeLifecycle(running=False, start=(False, "no"))
        producer = ServiceProducer(AppState(), lifecycle, ScriptedClient())
        assert producer.ensure_service() is False
        assert lifecycle.starts == [{}]
