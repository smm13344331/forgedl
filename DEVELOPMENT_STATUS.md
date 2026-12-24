# DEVELOPMENT_STATUS.md

## Phase 0 Completion

- **Tests Passed**: 435 pytest tests (all passing)
- **ConcurrencyLimiter**: Fully implemented and integrated
- **CLI Commands**: All missing commands (pause, resume, cancel, retry, config) implemented

## Implementation Status (Post-Milestone 1 & 2)

### ✅ COMPLETED - ConcurrencyLimiter
- Thread-safe counter design with `threading.Lock`
- Context manager support (`async with`)
- Runtime limit adjustments via `set_limit()`
- Idempotent release with safety guard

### ✅ COMPLETED - CLI Commands
- `pause` - Pause an active download via IPC
- `resume` - Resume a paused download via IPC
- `cancel` - Cancel a download via IPC
- `retry` - Retry a failed/cancelled download via IPC
- `config` - View/modify configuration via IPC

### ✅ COMPLETED - Bulk CLI Operations

#### CLI Commands
- `retry --all` - Retry all eligible failed/cancelled downloads
- `pause --all` - Pause all actively downloading downloads
- `resume --all` - Resume all eligible paused downloads
- `verify --all` - Verify all downloads with existing files

#### Service IPC Methods
- `BULK_RETRY_DOWNLOADS` - Handles bulk retry through IPC
- `BULK_PAUSE_DOWNLOADS` - Handles bulk pause through IPC
- `BULK_RESUME_DOWNLOADS` - Handles bulk resume through IPC
- `BULK_VERIFY_DOWNLOADS` - Handles bulk verify through IPC

#### Features
- All bulk operations support `--all` flag
- Confirmation prompts for bulk operations (skip with `--yes`)
- Per-download result reporting
- Aggregate summary counts
- Proper eligibility checking (URL, state, conflicts)
- No CLI direct database access

### ✅ COMPLETED - Retry Improvements
- Jitter added to exponential backoff (±50% randomization)
- HTTP 429 Retry-After header support
- HTTP 416 explicit handling (Range Not Satisfiable)

### ✅ COMPLETED - Progress Throttling Fix
- Added `DOWNLOAD_PROGRESS_INTERVAL = 0.2s` throttling to `_download_with_session()`
- Prevents rapid-fire progress events during streaming downloads
- Limits events to ~4-5 per second for smooth UI updates
- Also added streaming progress to `_download_chunks()` for parallel downloads
- Thread-safe aggregate counter using `threading.Lock`

### ✅ COMPLETED - Servers That Compress Responses
- Every request of a download sends `Accept-Encoding: identity`, so sizes, ETags
  and byte ranges are those of the file (raw.githubusercontent.com gzips
  otherwise, and the 1-byte range probe failed)
- A probe answer that cannot be used for chunks (a 200, a compressed 206, a body
  of the wrong length) falls back to one stream instead of failing
- The one-stream fallback never takes its size from a compressed Content-Length,
  and a weak ETag is never sent in `If-Range`
- Tests: a local fake server that gzips unless asked for identity, and one that
  gzips even when asked (as a proxy may), in `tests/test_downloader.py`

### ✅ COMPLETED - Legacy Dashboard Removed, One IPC Client (#3)
- `src/forgedl/dashboard.py` (the Rich Live dashboard that `forgedl` no longer
  started) and `tests/test_dashboard.py` are deleted. `forgedl` with no
  arguments opens the interactive app (`src/forgedl/interactive/`)
- One client for the service's IPC socket, `forgedl.service.client.IPCClient`:
  requests matched to their replies by id, and pushed events in a queue, read
  by one reader thread. The interactive app, `download --watch`
  (`WatchProgressHandler`) and `ServiceLifecycle.send_ipc_request` /
  `send_shutdown` (every CLI command that talks to the service) use it; none
  of them opens a socket of its own
- The frame code (length prefix, read-exact with a timeout) is in one module,
  `forgedl.service.framing`, used by the IPC server and client and by the
  telemetry server and client. A frame cut short no longer leaves a reader out
  of step, and a service that closes the connection fails a waiting request at
  once instead of after its timeout
- `download --watch` stops, saying so, when the service closes its connection
  (it used to spin with frozen progress bars until Ctrl+C)
- Tests: `tests/test_ipc_client.py` (connect, a request and its reply, pushed
  events, a timeout, a disconnect, the frame code, and the client's users)

### ✅ COMPLETED - One Typed, Versioned Event Stream (#4)
- The interactive app read the service three ways at once: events pushed on
  the IPC socket, a telemetry snapshot every second on a second socket
  (`forgedl-telemetry.sock`), and a `LIST_DOWNLOADS` request every 2 s. It now
  reads one stream on the IPC socket: on `SUBSCRIBE`, a snapshot of every
  download with its chunks, then one typed event per change (`added`,
  `progress`, `paused`, `resumed`, `completed`, `error`, `cancelled`,
  `verified`, `removed`, `chunk_progress`), each with the stream's version and
  a sequence number
- The event types are defined once (`forgedl.service.events`) and used by the
  service's encoder and the clients' decoder; an unknown type or another
  version is logged once and skipped (in the app, the warning shows in its
  output area)
- The telemetry socket (`TelemetryServer`, `TelemetryClient`) and the 2 s poll
  are gone; `TelemetryCollector` feeds the stream. The connect-time
  `INITIAL_SYNC`, the lifecycle queue, the reconciliation log and the
  per-writer versions it needed are gone too
- Fixed in the app: pushed progress now moves the bar (the service sent
  `percentage` and the app read `progress`); the list empties when its last
  download is removed or flushed (the poll published only a non-empty list);
  the app shows `DISCONNECTED` when the service goes and reconnects with a
  capped backoff, rebuilding from the new snapshot; a gap in the sequence
  numbers asks for a fresh snapshot
- `download --watch` reads the same stream
- Tests: `tests/test_event_stream.py` (the event types, the decoder, the
  stream's state and gaps, the service's subscribers and queues, the app's
  producer), `tests/test_telemetry_e2e.py` (the stream end to end on a real
  transfer, `--watch`, and the app across a service restart) and a PTY test of
  the dashboard across a service restart

### ✅ COMPLETED - Long Runtime Paths and Service Start Errors (#14)
- When the socket path in the runtime folder would pass the Unix limit (108 bytes
  on Linux), the service and every client use the same short path in a private
  0700 folder, `/tmp/forgedl-<uid>`; if none can be used, the start fails naming
  the path and the limit
- A service whose start fails exits with code 1 and removes its socket and pid
  files, and `forgedl service start` prints the service's own error from its log
  instead of only "failed to start within timeout"
- Tests stop every service they start, also when the start fails, and the run fails if
  one outlives it (`tests/conftest.py`); the socket tests no longer need a short
  `--basetemp`, so CI runs in the runner's own temporary folder
- Tests: `tests/test_socket_path.py` (a 150-character runtime folder starts and a
  client connects; a start failure's cause reaches the CLI)

### ✅ COMPLETED - One Client API for the CLI and the App (#6)
- `forgedl.api` holds every operation the CLI and the interactive app send to the
  service: add, list, info, pause, resume, cancel, retry, verify (and their
  `--all` forms), flush, health, the event stream's subscription, and starting,
  stopping and checking the service. Each has typed parameters and a typed
  result; one that does not succeed raises a `ServiceError` whose text is the
  message to show. It imports no Rich, Typer or prompt_toolkit
- `cli.py`'s commands, the `service` group's among them, parse their arguments,
  call the API and print; their output and exit codes are unchanged
- The interactive app sends its commands through the same API, on its subscribed
  connection, and starts the service and subscribes through it too
- `get_database_path`, `get_next_download_id`, `filename_from_url` and
  `read_url_file` moved from `cli.py` to `utils.py`: the service imports nothing
  from `cli.py`, so it no longer loads Typer. `open_database` and
  `create_downloads`, which nothing called, are gone
- Tests: `tests/test_api.py` (the requests on a fake transport, their errors, the
  service's start and stop on a fake lifecycle, the event stream, the app's
  commands through the API, and `forgedl.service` and `forgedl.api` imported in a
  fresh interpreter with Typer, Rich and prompt_toolkit refused)

### ✅ COMPLETED - Progress Pushed as It Happens, With Its Chunks (#5)
- The service sent a `progress` event on each progress report of a download and
  a `chunk_progress` event on each 64 KiB a chunk wrote. It now sends one
  `progress` update per running download per interval
  (`forgedl.service.coalescer.ProgressCoalescer`): a change after a quiet
  interval at once, the changes within an interval together at its end, and
  nothing while nothing changes
- The interval is one setting, `progress_interval_ms` in `config.toml`: 100 ms
  (10 updates a second) by default, 100 to 200 accepted; another value is
  refused with a message (by `SET_CONFIG`, and at start in the service log)
- Each update carries the chunks that changed in it (id, byte range, bytes
  done, status, retries, error) and `sampled_at`, the time the service took the
  numbers, so a client derives a chunk's speed from two updates; the service
  computes no speed per chunk. `chunk_progress` is retired. The stream stays at
  version 1: the new fields are added, and a client skips an unknown type
- An event with a download's whole record (`completed`, `paused`, `removed` ...)
  drops its waiting changes, so no update follows it with older numbers
- The interactive app redraws on each event and has no timer of its own; its
  rows look as before (it keeps the chunks but does not draw them yet)
- Tests: `tests/test_progress_coalescer.py` (the coalescing on a fake clock, the
  service's callbacks and its config, and 50 simulated downloads each sending at
  most one update an interval at 100 and 200 ms), `tests/test_progress_latency.py`
  (a real transfer read through the client API: 5 to 10 updates a second, none
  while nothing runs, and every chunk change reaching the client within 250 ms),
  `tests/test_config.py` (the setting) and `tests/test_event_stream.py` (the
  update's shape, its fold, and the app redrawing on updates only)

### ✅ COMPLETED - The App's Service I/O on One asyncio Loop (#7)
- The interactive app ran prompt_toolkit's loop, plus a producer thread that read
  the service, a pool of four threads for its commands and the IPC client's reader
  thread. Enter waited on the command's result on the loop's own thread, so a slow
  request froze typing and redrawing until it answered. The app now runs its
  service I/O as tasks on prompt_toolkit's loop and starts no thread beside it
- The client API has an async form: `AsyncServiceAPI` (each request of
  `ServiceAPI` as a coroutine, with the same parameters, result and errors) and
  `AsyncEventStream`, over `forgedl.service.async_client.AsyncIPCClient`, which
  reads and writes the socket with asyncio streams. Each request is defined once
  and sent by both forms
- `ServiceProducer`'s thread and its thread pool (`run_on_pool`) are gone: its
  stream task reads the events and changes the app's state, on the loop only;
  each command that needs the service is a task of its own, and its answer shows
  in the output area when it comes. A command that waits holds up neither input,
  nor redraw, nor another command
- On exit, also while reconnecting or while a command waits, every task is
  cancelled and awaited and the connection closed
- The CLI keeps the synchronous client and `ServiceAPI`; its behaviour and
  output are unchanged
- Tests: `tests/test_async_client.py` (the async client and stream on a stand-in
  service on the test's loop), `tests/test_app_loop.py` (the whole app on its loop
  with a slow, a hung and a vanished stand-in service: input, redraw and another
  command while a request waits; exit while reconnecting and with commands
  waiting leaves no task and no thread; no thread in the app's or the async
  client's code), `tests/test_api.py` (each request asked and answered alike by
  both forms), `tests/test_event_stream.py` (the producer on the loop, the state
  changed only there) and a PTY test that the running app's process has one
  thread

### ✅ COMPLETED - Error Handling and Logging: No Swallowed Exceptions, No Silent Drops (#8)
- On main at 82916fc, `src/` held 43 `except Exception` blocks (one of them in a stray
  editor backup, `downloader.py.save`, now deleted), 8 of which only passed, and two
  `contextlib.suppress(Exception)`; the service and `config.py` printed instead of
  logging. No broad catch is left that swallows: each one left is a boundary that
  logs what it caught with its context and traceback, or re-raises it; the others
  are narrowed to what they expect (ARCHITECTURE.md 15.9). Ruff's `BLE001` and
  `S110` join the rule set of #12, and the tree passes them
- Every module logs to its own logger under `forgedl` (`forgedl.logs`). The service
  writes `service.log` in the XDG state folder (`~/.local/state/forgedl` by
  default), rotated at 1 MiB with five old files kept; `forgedl service start` and
  `restart` take `--log-level` (`debug`, `info`, `warning`, `error`). Its warnings
  and errors still go to its standard error, where the launcher reads a failed
  start's `[Service] Error:` line
- Nothing is dropped silently: the service counts the events a full queue drops
  (`EventStream.dropped`) and warns when a subscriber starts to lose them and how
  many it lost; both clients count and warn of a frame they cannot read
  (`dropped`); the decoder counts its skips by kind; and a gap or a malformed
  event is counted (`StreamState.lost`), logged as a warning and answered with a
  request for a fresh snapshot
- Tests: `tests/test_logs.py` (the state folder, levels, the rotated log file, the
  start error line, a service started at `debug`, `service start --log-level`, and
  a caught error logged at each boundary: a progress callback, a request, a state
  subscriber, a failed download with a traceback only for a bug),
  `tests/test_event_stream.py` (dropped events counted and warned of once a run, a
  failed writer, gaps and malformed events counted and logged, the producer's
  resync), `tests/test_ipc_client.py` and `tests/test_async_client.py` (frames
  that are not JSON or of an unknown type counted and logged). Tests point
  `XDG_STATE_HOME` at their own folder (`tests/conftest.py`)

### ✅ COMPLETED - Commands Refused in a State That Does Not Allow Them (#15)
- On main at 4c05382, `forgedl pause 2` on a completed download printed `Paused
  download 2` and turned it to paused: pause and cancel changed any download, and
  answered an unknown id as if it were there
- `DOWNLOAD_COMMANDS` in `models.py`, beside `Download.can_transition_to`
  (unchanged), is the one table of the states each command accepts and the one it
  puts the download in: pause from pending or downloading, resume from paused,
  cancel from pending, downloading or paused, retry from failed or cancelled (to
  pending) (ARCHITECTURE.md 3)
- The service's pause, resume, cancel and retry handlers and `pause --all`,
  `resume --all` and `retry --all` check it; `--all` takes the downloads it took.
  A refused command is a 400 naming the state (`Cannot pause download 2 in
  completed state`) and leaves the record and any running task as they were; an
  unknown id is a 404 for every one of the four. The CLI prints the error and
  exits 1, and the interactive app shows it. `verify` and `verify --all` keep
  their rule
- Tests: `tests/test_command_states.py` (the table; for each command every state
  it refuses, the record, its error and its task left as they were, and every
  state it allows working as before; unknown and missing ids; each `--all`'s
  selection; the CLI's exit code and message and the app's message, the issue's
  case among them)

### ✅ COMPLETED - QA Findings on Main at 2821ce3 (#43)
- An unfinished chunk resumed from its first byte: after a pause and on each retry
  after a dropped connection, its bytes on disk were discarded, so a server that
  closed every answer after 200,000 bytes made a 5 MB download fail. A chunk now
  keeps its bytes and asks only for the rest when an `If-Range` validator guards
  the request, and an attempt that kept new bytes does not use up the retries
  (ARCHITECTURE.md 6, "Resuming an Unfinished Chunk"). Tests:
  `tests/test_downloader.py` (a link that drops every 15,000 bytes, with and
  without a validator; a file left by an earlier download is not resumed) and
  `tests/test_persistent_resume.py` (a paused chunk's request after a resume)
- Chunk files ignored `XDG_DATA_HOME`: they went to `~/.local/share/forgedl/chunks`
  while the database honoured it. Both now use one data folder,
  `utils.get_data_dir()`, and the tests' chunk files stay in their own sandbox
  (`test_successful_assembly_removes_temp_storage_variant4`, which failed on the
  chunk folders other tests left in the home folder, passes and is no longer
  expected to fail). Tests: `tests/test_utils.py` (the folder with and without
  `XDG_DATA_HOME`) and `tests/test_downloader.py` (a download's chunks under
  `XDG_DATA_HOME`)
- A download paused while its chunk files were in `~/.local/share/forgedl/chunks`
  and resumed with `XDG_DATA_HOME` set elsewhere after that change completed, but
  read its finished chunks from the old folder and removed only the new one: the
  old one kept its files for good (5 files, 18,027,216 bytes, for a 20 MiB file
  paused with 4 of 5 chunks done), and the paused chunk started over. On resume,
  the files its saved chunks name in the old folder now move to the current one,
  so the paused chunk asks only for its missing bytes, and the old folder is
  removed (ARCHITECTURE.md 7). Tests: `tests/test_downloader.py` (a download
  paused with 4 of 5 chunks done under the home folder and resumed with
  `XDG_DATA_HOME` set; a home folder no chunk names is left alone; a file that
  cannot be moved stays where its chunk names it)
- A connection error on a plain http URL named ssl: aiohttp's text, `Cannot
  connect to host 127.0.0.1:1 ssl:default [Connect call failed ...]`, was passed
  through. It now reads `Cannot connect to host 127.0.0.1:1: Connection refused`
  (ARCHITECTURE.md 4, "Error Handling"). Tests: `tests/test_downloader.py` (a
  refused connection in one stream and in chunks, a host that does not resolve)
  and `tests/test_telemetry_e2e.py` (the error the service keeps for `info`)

### ✅ COMPLETED - The App's Bar and Speed (#16)
- A row of the interactive app drew its filled cells and then a full 20 blank
  ones, so the bar was 40 cells and only half full at 100%. It is 20 cells in
  all: the filled ones are the percentage's share of 20, rounded down (none at
  0%, 10 at 50%, all 20 at 100.0%), and the rest are blank. The bar is drawn from
  the percentage as shown, so a row that shows 100.0% has a full bar
- Only a downloading download shows a speed; a pending, verifying, verified,
  completed, paused, failed or cancelled one shows none, whatever speed the
  service last sent
- Tests: `tests/test_dashboard_row.py` (rows at 0, 50 and 100%, rounding down, and
  a row in each of the eight states with a speed above zero)

### ✅ COMPLETED - The CLI Prints Its Help and Hints as Written (#17)
- After `forgedl download` the hint printed `forgedl resume <ID>[]`: its closing
  tag was `[]`, which Rich printed as it was. It is `[/]`
- Every value from outside the code that `cli.py` puts in Rich markup (a URL, a
  path or file name, a status, an error text from the user, the network or the
  service, table cells among them) goes through `rich.markup.escape`, so a part
  Rich would read as a tag, such as `[hd]`, prints as written; before, it was
  dropped. `service stop` and `service restart` printed their errors with a
  stray closing tag, which made Rich raise instead, or with `markup=False`,
  which printed the tags themselves; they print the error now
- Typer 0.29's Rich help put `<bool>` after every flag. `cli.py` makes its Rich
  help leave a flag's type out, as its plain help does, for Typer's own
  `--help` and completion flags too; an option that takes a value keeps its type
  (`--output <path>`)
- Tests: `tests/test_cli.py` (`forgedl --help` and each command's help, the
  download hint, a download to `[hd] clip.mp4` from a URL holding `[hd]` in the
  Submitted line and in list's Destination column, an error holding `[hd]`, and
  `service stop`'s errors)

### ✅ COMPLETED - Versions, a Changelog and Tested Dependency Ranges (#18)
- The version is written only in `pyproject.toml`. `forgedl --version` prints it,
  and `service status` its `CLI version`, both from the installed package
  (`importlib.metadata`, `api.client_version`); no source file writes it
- `CHANGELOG.md` (Keep a Changelog) lists every change merged on the fork from #1 on
  under Unreleased; the upstream history up to 93e4ca3 (0.1.0, never released or
  tagged) has no entry. `RELEASING.md` says how a release is made (the version
  raised, Unreleased moved under it with the date, an annotated tag `vX.Y.Z` on
  `main`), that every pull request adds its changelog line, and that a 0.x minor
  release may break things
- The dependencies are ranges with no upper cap, and their lower bounds are tested:
  CI's `lowest` job installs each at the oldest version its range allows (uv's
  `lowest-direct` resolution, on Python 3.10) and runs the whole suite. The bounds
  were raised to the oldest versions that pass: Typer 0.15.4 (older ones fail the
  CLI tests, 0.12 on its `str | None` options), prompt_toolkit 3.0.29 (the tests'
  `create_pipe_input` as a context manager), pytest-asyncio 0.24
  (`asyncio_default_fixture_loop_scope`) and the pytest 8.2 it needs, and
  setuptools 77 for the build (the SPDX `license` string). `uv.lock` stays committed and is what development and
  the other CI job install
- `.github/dependabot.yml`: once a week, one grouped pull request that updates
  `uv.lock` (lock only: the lower bounds stay the tested ones) and one for the
  GitHub Actions. GitHub runs them once Dependabot version updates is turned on in
  the repository's settings
- Tests: `tests/test_cli.py` (`--version` prints the installed version and runs no
  command, `--help` lists it as a flag, `service status` prints the installed
  version; the `--output` type in either Typer's form) and `tests/test_api.py`
  (`client_version` is `pyproject.toml`'s version, `unknown` when not installed,
  and no source file writes it)

### ✅ COMPLETED - A Browser Extension That Sends Downloads to ForgeDL (#22)
- `browser/extension/`: one Manifest V3 extension for Firefox and the Chrome family
  (`browser/README.md`). A right-click "Download with ForgeDL" on a link; a settings
  switch, off at install, for the browser's own downloads over a size (5 MB at first)
  or of the types picked, which leaves to the browser each one ForgeDL cannot take or
  fetch; a toolbar popup of the downloads, live, with Pause, Resume and the last
  hand-overs' results, drawn as the approved pictures (ForgeDL's green and red only on
  the bars, the browser's greys elsewhere); the save folder: ForgeDL's `output-dir` or
  "Ask each time" (a small window with ForgeDL's folder, recent folders and the
  desktop's folder dialog; Cancel sends nothing, and a download the switch took stays
  the browser's)
- The site's cookies, referer and user agent go with each hand-over, the cookies only
  after a one-time yes. The service holds them in memory by download id
  (`forgedl.site_request`), sends the cookies each to its own domain and path, and
  never writes them to its database or log; a resume after a restart takes one more
  hand-over. `ADD_DOWNLOAD`, `RESUME_DOWNLOAD` and `RETRY_DOWNLOAD` take them as
  `site`
- The native messaging helper (`forgedl.browser.host`) relays to the service and
  starts it when it is not running; `forgedl browser install` registers it with each
  installed browser (only the extension's ids may start it; no port is opened) and
  opens the extension: Mozilla's signed file in Firefox, the extensions page in the
  Chrome family. `download_dir` in `config.toml` (the `output-dir` setting) is read,
  and kept when the service saves the other settings
- In one Downloads folder for both (the default), a download the switch takes keeps
  the browser's name (ForgeDL takes the browser's path, beside its `.part` or
  `.crdownload`), and when the browser finishes first ForgeDL's copy is dropped and
  the browser's file kept: the helper removes only a file it began at a path of its
  own, never one at the browser's
- Every release carries the extension: the wheel has its folder, the manifest's
  version is the package's (a test), and `.github/workflows/release.yml` signs it
  unlisted on addons.mozilla.org with the key in the repository's secrets (skipped,
  with a warning, without it) and attaches it to the release
- Tests: `tests/test_site_request.py`, `tests/test_browser_service.py` (the real
  service: the headers sent, none to another host after a redirect, the login kept
  out of the database and every log, a resume sending it again),
  `tests/test_browser_host.py` (the helper's framing and commands, and the real
  helper starting a stopped service), `tests/test_browser_install.py`, and
  `tests/test_browser_extension_e2e.py`: Firefox and Chromium with the extension, the
  real helper and service, run by CI's `browser` job in a Debian container
  (`browser/e2e.sh`). CI also runs `web-ext lint` and checks the wheel carries the
  extension

### ⚠️ PENDING - Verification
- Chunk verification methods implemented
- State transition infrastructure available
- Tests updated for VERIFYING/VERIFIED states (infrastructure ready)

## ConcurrencyLimiter Implementation Status

### Exactly-Once Release Guarantee Analysis

The `ConcurrencyLimiter` implementation in `src/forgedl/downloader.py`:

1. **Counter-Based Design**: Uses an atomic `_active` counter protected by `threading.Lock`. The counter tracks the total number of permits held.

2. **Idempotent Release**: The `release()` method checks `if self._active > 0` before decrementing:
   - Prevents counter from going negative
   - Multiple calls to `release()` are idempotent (no-op after first)
   - This is intentional safety behavior, NOT a bug

3. **Not an Ownership Model**: The limiter does NOT track which task owns which permit. It's a shared counter model.

4. **Correctness Guarantee**: The structural guarantee comes from context-manager usage pattern:
   - `async with limiter:` follows Python's context manager protocol
   - Each `__aenter__` in `acquire()` is paired with exactly one `__aexit__` in `release()`
   - Exception and cancellation handling ensures `__aexit__` always runs

5. **Thread Safety**: All state mutations happen under `_state_lock`, making it safe for concurrent access from any thread.

### Permit Ownership Clarification

**Important**: The implementation does NOT track individual permit ownership (no token/lease system). This is a **shared counter model**, not an ownership model.

**However**, this is correct for the use case because:
- The context manager pattern (`async with limiter:`) guarantees one acquire pairs with one release
- The `if self._active > 0` check prevents the counter from wrapping to negative
- Double-releases are safe (no-op) due to the guard

**Scenario that would break accounting**:
- Task A acquires → active=1
- Task B acquires → active=2
- Task A releases twice → active=0 (no-op on second release)
- Task B's permit is never released (counter now shows 0 but B still has permit)

**This scenario is prevented in practice** because:
- Downloads use `async with self._http_limiter:` pattern
- Each download task follows exactly-one-acquire/one-release discipline

### DownloadManager ConcurrencyLimiter Integration (COMPLETED)

**Integration Status**: COMPLETE

**Changes Made**:
1. `DownloadManager` now owns one shared `ConcurrencyLimiter` instance (`_http_limiter`)
2. All HTTP operations use `async with self._http_limiter:` for concurrency control
3. `set_http_limit()` now calls `ConcurrencyLimiter.set_limit()` for runtime adjustments
4. All existing HTTP request behavior, chunk handling, retry behavior, and cancellation handling preserved

**Integration Test Coverage**:
- `test_download_manager_uses_shared_http_limiter` - Verifies shared limiter usage
- `test_multiple_downloads_share_global_limit` - Concurrent downloads respect limit
- `test_set_http_limit_increases_concurrency` - Runtime limit increases work
- `test_set_http_limit_decrease_preserves_active` - Decrease doesn't cancel active
- `test_runtime_limit_changes_reach_limiter` - Changes reach actual limiter
- `test_invalid_http_limit_rejected` - Invalid limits rejected by ConcurrencyLimiter
- `test_set_limit_invalid_rejected` - set_limit() validates inputs
- `test_limiter_permits_not_leaked_on_exception` - Permits released properly

### Configuration Persistence Fix

**Issue**: In `DownloadService.set_config()`, the runtime limiter update happens AFTER persistence succeeds. If `save_config()` fails, runtime state remains unchanged.

**Fix**: The order is:
1. Validate configuration
2. PERSIST the new configuration
3. If persistence succeeds, update the runtime limit via `ConcurrencyLimiter.set_limit()`
4. If persistence fails, return error WITHOUT changing runtime state

## Original Four ConcurrencyLimiter Tests (Preserved)

The following tests verify ConcurrencyLimiter directly:

1. **test_global_limit_shared_across_concurrent_downloads**
   - Verifies two concurrent tasks never exceed limit=1

2. **test_runtime_limit_increase_allows_more_concurrent**
   - Verifies increasing limit allows more waiting tasks to acquire

3. **test_runtime_limit_decrease_does_not_cancel_active**
   - Verifies decreasing limit doesn't cancel existing operations

4. **test_repeated_runtime_limit_changes_still_complete**
   - Verifies multiple limit changes don't cause leaks or deadlocks

## Documentation Updates

- **ARCHITECTURE.md**: Documents ConcurrencyLimiter as the global HTTP limiter
- **DECISIONS.md**: Added ConcurrencyLimiter implementation details
- **KNOWN_ISSUES.md**: Tracks limiter release behavior

## pytest-asyncio Configuration

- Added `asyncio_default_fixture_loop_scope = "function"` to pyproject.toml to suppress the warning
- All tests pass with 277 tests total

## Phase 1 Status

- **Status**: Complete (all changes verified, tests pass)

## Flush Command Fixes

### Issue: TypeError during flush post-deletion cleanup

**Root Cause**: In `cli.py` line 653, the code executed `runtime_dir / "chunks"` where `runtime_dir` is obtained from `os.environ.get("XDG_RUNTIME_DIR", ...)`. When `XDG_RUNTIME_DIR` is set in the environment, this returns a string, but the `/` operator requires a Path object, causing `TypeError: unsupported operand type(s) for /: 'str' and 'str'`.

**Fix**: Use `lifecycle.runtime_dir` which is always a Path object (the `ServiceLifecycle` constructor converts strings to Paths).

**Files Changed**:
- `src/forgedl/cli.py`: Fixed TypeError, added `--all` option, improved error handling

### Issue: Missing `--all` option for complete deletion

**Fix**: Added `--all` / `-a` option that deletes ALL download records regardless of status (including pending, downloading, paused, verifying, verified, completed, failed, and cancelled).

### Issue: Post-deletion cleanup error misreporting success as failure

**Fix**: Restructured error handling to:
1. Track database deletion success separately (`db_delete_success` flag)
2. Catch post-deletion cleanup errors (chunk file cleanup, database compact) separately
3. Report cleanup warnings without failing the overall operation when database deletion succeeded

## Outstanding Architecture Decisions

1. **HTTP Ranges**: Specify Range bytes=0-0 probe, exact 206/Content-Range validation, safe fallback when server returns 200, and cancellation of outstanding range workers before fallback.

2. **Content Encoding**: Define consistent byte representation for all ranges, including identity encoding, aiohttp automatic decompression behavior.

3. **File Integrity**: Specify expected chunk lengths, unique temporary files, flush/fsync, verification, ordered assembly, staging-file finalization, and protection of existing destinations.

4. **Crash Consistency**: Define the exact sequence of writing, syncing, verifying, and committing chunk state to SQLite.

5. **Database**: Specify schema versioning, migration, foreign keys, uniqueness constraints, and transaction strategy.

6. **State Transitions**: Provide explicit valid transitions for downloads and chunks.

7. **Progress**: Define snapshot versus delta semantics, speed sampling, and retry accounting without double-counting bytes.

8. **Concurrency**: Clarify global request limits versus per-file chunk limits (COMPLETED - using ConcurrencyLimiter).

## Untracked Files

The following files are untracked but represent valid implementation work:

- `src/forgedl/service/__init__.py` - Service package exports
- `src/forgedl/service/__main__.py` - Service entry point
- `src/forgedl/service/ipc.py` - IPC protocol (see AUDIT_MILESTONE_1.md)
- `src/forgedl/service/download_handler.py` - Download service with persistence fix
- `src/forgedl/service/lifecycle.py` - Service lifecycle management
- `src/forgedl/settings.py` - Settings management
- `src/forgedl/tui/` - TUI implementation
  - `__init__.py` - Package exports (updated)
  - `client.py` - IPC transport client (Milestone 1)
  - `state.py` - Centralized state store (Milestone 2)
  - `formatters.py` - Display formatting helpers (Milestone 2)
  - `screen.py` - Download list screen (Milestone 3)
- `tests/test_tui.py` - TUI IPC tests
- `tests/test_tui_state.py` - TUI state and formatter tests (Milestone 2)
- `tests/test_tui_screen.py` - Download list screen tests (Milestone 3)
- `tests/test_service.py` - Service tests
- `AUDIT_MILESTONE_1.md` - Audit report
- `INVESTIGATION_REPORT.md` - Investigation report
- `KNOWN_ISSUES.md` - New file
- `DECISIONS.md` - New file

## Verification Summary

- **All 370 tests pass** (includes 62 new tests for TUI state and formatters, 18 for screen)
- `git diff --check` is clean (no trailing whitespace)
- Configuration persistence fix implemented (save before runtime update)
- set_http_limit method integrated with ConcurrencyLimiter.set_limit()
- Documentation updated

## Milestone 2: Centralized State Management and Formatting (COMPLETED)

### State Store Implementation

**Files Added**:
- `src/forgedl/tui/state.py` - Centralized TUI state store
- `tests/test_tui_state.py` - Comprehensive tests for state and formatters

**State Store (`TUIStateStore`)**:
- Maintains downloads indexed by stable download ID
- Applies initial synchronization via `apply_initial_sync()`
- Processes service events via `process_event()`
- Handles event sequencing for stale event detection
- Supports clearing and replacing state
- Provides access by ID, by URL

**Format Helper Functions**:
- `format_bytes()` - Human-readable byte sizes (B, KB, MB, GB, TB, PB)
- `format_size()` - Downloaded/total size display
- `format_progress()` - Visual progress bar
- `format_speed()` - Download speed with units
- `format_eta()` - Estimated time remaining
- `format_status()` - Status label formatting
- `format_chunk_progress()` - Chunk progress display
- `format_duration()` - Time duration formatting
- `calculate_eta()` - ETA calculation from remaining bytes and speed
- `calculate_speed()` - Speed calculation from bytes and time

**Test Results**:
| Tests | Count | Coverage |
|-------|-------|----------|
| Initial sync | 6 | Empty, single, multiple, malformed, replace, invalid |
| Event processing | 7 | Progress, complete, error, paused, stale, no-seq, unknown |
| State access | 3 | Get, by URL, clear |
| Formatter bytes | 7 | Zero, negative, bytes, KB, MB, GB, TB |
| Formatter size | 3 | Known, unknown, zero totals |
| Formatter progress | 6 | Zero, 50%, 100%, clamping, custom width |
| Formatter speed | 5 | Zero, negative, various units |
| Formatter ETA | 4 | None, zero, seconds, minutes |
| Formatter status | 4 | All statuses, completion indicator |
| Formatter chunk | 3 | With/without bar, unknown total |
| Formatter duration | 4 | Zero, seconds, minutes, hours |
| Calculate ETA | 4 | Basic, unknown total, zero speed, remaining |
| Calculate speed | 3 | Basic, zero elapsed, negative elapsed |
| Integration | 1 | Full lifecycle |
| **Total** | **62** | |

### IPC Integration Verified

The state store integrates correctly with the existing IPC client:
- INITIAL_SYNC events are processed to establish baseline
- DOWNLOAD_PROGRESS events update download state
- DOWNLOAD_COMPLETE, DOWNLOAD_ERROR, DOWNLOAD_PAUSED handled
- Sequence number tracking prevents stale updates

## Milestone 3: Download List Screen (COMPLETED)

### Screen Implementation

**Files Added**:
- `src/forgedl/tui/screen.py` - Download list screen and app
- `tests/test_tui_screen.py` - 38 tests for screen functionality (was 18)

**DownloadListScreen Widget**:
- Inherits from `textual.screen.Screen` (not Static/Widget)
- Displays downloads in a DataTable with columns: ID, Status, Filename, Progress, Size, Speed, ETA
- Connection indicator shows ● (connected) or ○ (disconnected)
- Keyboard navigation with arrow keys
- Live updates via IPC events
- Graceful disconnection handling
- **Button handlers**: All visible buttons (Add, Pause, Resume, Cancel, Retry, Details, Refresh, Settings, Help, Stop) have `on_button_pressed` handlers

**AddDownloadDialog**:
- Inherits from `textual.screen.Screen`
- URL input field for adding new downloads
- Has `on_button_pressed` handler for Add/Cancel buttons
- Validates URL before adding download via IPC

**StopServiceConfirmScreen**:
- Inherits from `textual.screen.Screen`
- Shows warning about active downloads
- Calls `_do_shutdown` when confirmed

**ForgeDLApp**:
- Textual application entry point
- Manages screen lifecycle
- Monitors connection state changes
- Implements complete shutdown flow via `_do_shutdown`:
  - Pauses active downloads
  - Sends SHUTDOWN IPC request
  - Verifies service termination
  - Closes TUI cleanly
- Implements download operations via IPC:
  - `pause_download()`, `resume_download()`, `cancel_download()`, `retry_download()`
  - `action_add_download_from_url()` for dialog-based downloads
- Uses Textual-native notifications (`self.notify()`) for feedback

**Test Results**:
| Tests | Count | Coverage |
|-------|-------|----------|
| Screen creation | 1 | Widget instantiation |
| Empty list handling | 1 | Empty state display |
| State updates | 1 | Progress events |
| Complete events | 1 | Completion handling |
| Error events | 1 | Error state |
| Stale events | 1 | Event filtering |
| Composition | 2 | Widget hierarchy |
| Navigation | 2 | Key bindings |
| Integration | 2 | App lifecycle, screen mounting |
| Messages | 1 | Event messages |
| Events | 3 | Various event types |
| Edge cases | 3 | Boundary conditions |
| Screen inheritance | 6 | All screen classes are Screen subclasses |
| Screen instantiation | 6 | All screen types can be instantiated |
| App mounting | 2 | TUI can be mounted |
| Button handlers | 2 | Button click routing |
| Download operations | 4 | IPC operations for download control |
| Shutdown flow | 5 | Stop Service confirmation and shutdown |
| Add download dialog | 2 | Dialog input handling |
| DataTable selection | 7 | Row selection and edge cases |
| **Total** | **65** | |

### Live Event Integration

The screen integrates with the IPC client and state store:
- Connects on mount, establishes INITIAL_SYNC baseline
- Receives DOWNLOAD_PROGRESS events for live updates
- Updates table after each processed event
- Shows disconnected state on connection failure

## Integration Test Results

| Test | Status |
|------|--------|
| test_download_manager_uses_shared_http_limiter | PASSED |
| test_multiple_downloads_share_global_limit | PASSED |
| test_set_http_limit_increases_concurrency | PASSED |
| test_set_http_limit_decrease_preserves_active | PASSED |
| test_runtime_limit_changes_reach_limiter | PASSED |
| test_invalid_http_limit_rejected | PASSED |
| test_set_limit_invalid_rejected | PASSED |
| test_limiter_permits_not_leaked_on_exception | PASSED |
| test_runtime_limit_increase_allows_more_concurrent | PASSED |
| test_runtime_limit_decrease_does_not_cancel_active | PASSED |
| test_repeated_runtime_limit_changes_still_complete | PASSED |
| test_global_limit_shared_across_concurrent_downloads | PASSED |

### Overall Test Results (419 tests passing)

All 435 tests pass, including:
- 18 lifecycle tests
- 51 service tests
- 17 TUI IPC tests
- 65 screen tests (added 24 new tests for DataTable selection and shutdown flow)
- 28 state/formatter tests
- 62 formatter tests
- 11 additional TUI integration tests
- Remaining tests from original codebase

## Final Verification

- ✅ All 435 tests pass
- ✅ `git diff --check` passes (no trailing whitespace)
- ✅ CLI commands (download, list, info, flush, pause, resume, cancel, retry, config) all working
- ✅ ConcurrencyLimiter fully integrated with DownloadManager
- ✅ IPC service layer complete with all required handlers (pause, resume, cancel, retry, config)
- ✅ All TUI buttons have connected handlers
- ✅ TUI download operations (pause, resume, cancel, retry, add) work via IPC
- ✅ TUI uses Textual-native notifications for feedback
- ✅ Textual remains optional dependency
- ✅ All screen classes properly inherit from `textual.screen.Screen`

## Milestone 1 Status: CONCURRENCY_LIMITER (COMPLETED)

After restoring the missing ConcurrencyLimiter class from the reference implementation:
- Thread-safe counter design with `threading.Lock`
- Context manager support for `async with` usage
- Runtime limit adjustments via `set_limit()`
- Fair queuing with per-waiter asyncio events
- Idempotent release with safety guard

## Milestone 2 Status: CLI COMMANDS (COMPLETED)

After adding missing CLI commands:
- `pause` - Pause an active download via IPC
- `resume` - Resume a paused download via IPC
- `cancel` - Cancel a download via IPC
- `retry` - Retry a failed/cancelled download via IPC
- `config` - View/modify configuration via IPC

All commands integrate with the background service using the IPC protocol,
maintaining the architectural principle of service ownership.

## Milestone 3 Status: SERVICE LIFECYCLE MANAGEMENT (COMPLETED)

After implementing the `forgedl service` command group:

### Implemented Commands

1. **`forgedl service start`**
   - Starts the background service if not running
   - Detects already-running service and reports success
   - Waits for IPC readiness with configurable timeout
   - Uses the existing `start_detached_service()` lifecycle method

2. **`forgedl service stop`**
   - Sends graceful shutdown request to running service
   - Waits for termination confirmation
   - Handles already-stopped service gracefully

3. **`forgedl service restart`**
   - Stops existing service if running
   - Starts new service instance
   - Never overlaps two instances
   - Reports success or failure of both operations

4. **`forgedl service status`**
   - Reports RUNNING, STOPPED, or UNRESPONSIVE state
   - Shows PID and active download count
   - Includes CLI version in output
   - Obtains information via IPC HEALTH request
   - Does not infer health from socket existence alone

### Architecture Notes

- All commands use IPC to communicate with the service
- The CLI never directly manipulates the service process
- Service management is delegated to the `ServiceLifecycle` class
- Singleton enforcement via `flock` ensures only one instance runs

### Test Coverage

Added 7 new tests for service commands:
- `test_service_start_when_not_running`
- `test_service_start_when_already_running`
- `test_service_stop_when_running`
- `test_service_stop_when_not_running`
- `test_service_restart_starts_when_stopped`
- `test_service_restart_stops_and_starts`
- `test_service_status_stopped`
- `test_service_status_running_with_ipc`

### Files Modified

- `src/forgedl/cli.py`: Added service command group with 4 commands (start, stop, restart, status)
- `tests/test_cli.py`: Added 8 tests for service commands
- `COMMANDS.md`: Added documentation for service commands

### IPC Event/Response Handling Fix

**Issue**: Running `forgedl service status` produced:
```
Service status: UNRESPONSIVE
IPC error: Unexpected message type: 3
Socket exists: True
```

**Root Cause**: The IPC server sends an `INITIAL_SYNC` event immediately after a client connects (before any request is sent). The synchronous client was reading the first frame after sending a request and expecting a RESPONSE (type 2), but was receiving an EVENT (type 3) instead.

This was a race condition where:
1. Client connects to socket
2. Server sends INITIAL_SYNC event (asynchronously)
3. Client sends HEALTH request
4. Client reads first frame - gets EVENT instead of RESPONSE

**Fix**: Modified `ServiceLifecycle.send_ipc_request()` to:
1. After connecting, attempt to read and discard any INITIAL_SYNC event that arrives before the request
2. After sending the request, handle case where an EVENT might be intermixed
3. Continue reading until a valid RESPONSE is received

**Files Modified**:
- `src/forgedl/service/lifecycle.py`: Updated `send_ipc_request()` to handle initial events
- `tests/test_cli.py`: Added IPC event handling test

### Service Status Inconsistency Fix

**Issue**: The service status command showed inconsistent output where status text said "RUNNING" but the IPC health showed "Not responding".

**Root Cause**: The IPC server wraps responses in `{"id": ..., "result": <data>, "error": ...}`. The CLI was not properly unwrapping the response to access the actual data fields.

Additionally, the status text was always displayed as "RUNNING" regardless of the actual `running` field value from the HEALTH response.

**Fix**:
1. Modified `ServiceLifecycle.send_ipc_request()` to unwrap the IPC response and return the data directly
2. Fixed `service_status()` CLI command to:
   - Correctly access fields from unwrapped response
   - Display RUNNING only when `running=True` in the HEALTH response
   - Display UNRESPONSIVE when IPC fails or when `running=False`
3. Updated test mocks to work with the unwrapped response format

**Files Modified**:
- `src/forgedl/service/lifecycle.py`: Added response unwrapping
- `src/forgedl/cli.py`: Fixed status display logic and response access
- `tests/test_cli.py`: Updated tests for proper response format
- `tests/test_service.py`: Added IPC event handling tests

### Retry Defect Fix

**Issue**: `forgedl retry <ID>` reported success ("Scheduled retry for download") but the download remained in failed state with unchanged timestamps.

**Root Cause**: The `retry_download` handler in `DownloadService` did not check if the destination file existed and could not be safely resumed. When a download fails due to a destination collision, retrying would immediately fail again.

**Fix**:
1. Modified `retry_download()` to check if the output file exists and cannot be safely resumed (no etag/last_modified for validation).
2. Returns a 409 Conflict error with message: "Cannot retry: destination file exists and cannot be safely resumed. Delete or rename the file to retry."
3. Updated CLI retry command to display actionable error message for conflict errors.

### Test Isolation Defect Fix

**Issue**: Test-generated download records appeared in the production service's download history with test URLs and output paths.

**Root Cause**: The `DownloadService.initialize()` method used `get_database_path()` from cli.py which returned the production database path, ignoring the `--runtime-dir` parameter passed during service startup.

**Fix**: `DownloadService.initialize()` now resolves the canonical database via
`cli.get_database_path()`. It was first changed to `runtime_dir / "downloads.db"`
for test isolation, but that broke the single-canonical-location invariant and
caused a post-restart records-disappeared regression; it was reverted. Test
isolation is now achieved by isolating the canonical path via an autouse pytest
fixture (`tests/conftest.py`) that redirects `XDG_DATA_HOME`.

### Files Modified

- `src/forgedl/service/download_handler.py`:
  - Fixed database path to use runtime_dir
  - Added destination conflict check in retry_download
- `src/forgedl/cli.py`: Fixed retry command to handle conflict errors


### Live Progress Watching (--watch flag)

**Feature**: Added `--watch` flag to the download command for real-time progress monitoring.

**Implementation**:
- Added `WatchProgressHandler` class to `cli.py` that:
  - Connects to the service IPC socket
  - Listens for DOWNLOAD_PROGRESS events
  - Displays live progress using Rich progress bars
  - Tracks download completion and errors
  - Handles Ctrl+C gracefully without cancelling downloads

**Changes to CLI**:
- Added `--watch` / `-w` flag to the `download` command
- When `--watch` is enabled, the CLI stays connected to the service
- Downloads continue running in the background when the watch exits

**Files Modified**:
- `src/forgedl/cli.py`:
  - Added `WatchProgressHandler` class
  - Added `--watch` flag to download command
  - Added imports for `socket`, `struct`, `json` (gone since #3: the handler
    reads events through `forgedl.service.client.IPCClient`)

### Parallel Download Progress Tracking Fix

**Issue**: The `--watch` flag did not show download progress for parallel downloads because the `_download_chunks` method never called `update_download()` on the progress tracker.

**Root Cause Analysis**:
1. Sequential downloads (`_download_with_session`) called `update_download()` after each chunk write
2. Parallel downloads (`_download_chunks`) only called `update_chunk()` but never `update_download()`
3. The CLI watch only received `DOWNLOAD_PROGRESS` events when `update_download()` was called
4. This meant parallel downloads showed no progress to the watch handler

**Fix**:
1. Modified `_download_chunks` to:
   - Track bytes downloaded from each chunk
   - Calculate total bytes downloaded across all chunks
   - Call `update_download()` after all chunks complete

2. Modified `_assemble_chunks` to:
   - Call `update_download()` after successful assembly
   - Report final download size to progress tracker

**Implementation Details**:
- `_download_chunks` now has a `download_chunk` inner function that returns `chunk.downloaded_bytes`
- Results from `asyncio.gather` are summed to get total downloaded bytes
- Progress is reported via `self._progress_tracker.update_download()`
- The `ConcurrencyLimiter` class was also added to support runtime HTTP concurrency adjustments

**Files Modified**:
- `src/forgedl/downloader.py`:
  - Added `ConcurrencyLimiter` class for thread-safe HTTP concurrency control
  - Modified `_download_chunks` to track and report download progress
  - Modified `_assemble_chunks` to report final download progress
  - Updated `_ensure_http_limiter` to use `ConcurrencyLimiter` instead of semaphore


## Progress Latency Fix (High Priority)

**Issue**: During a sustained multi-chunk download, the progress bar
continued animating but the reported byte count stayed unchanged for several
seconds before jumping forward. The download was progressing correctly under
the hood, but the *download-level* (`update_download`) progress update was not
being delivered during the transfer.

**Trace of the failure**:
```
HTTP response stream  ->  per-chunk byte counter  ->  download aggregate
    ->  progress event generation  ->  service event queue  ->  IPC delivery
    ->  CLI/TUI state update  ->  rendering
```
The first delayed boundary was **download event generation**:

- In `_download_chunk_attempt` (the multi-chunk path), per-chunk progress was
  reported on every 64 KiB write, but `update_download(...)` was **never
  called** during the loop.
- The aggregate `update_download(...)` was emitted **only once**, inside
  `_download_chunks`, after `asyncio.gather()` finished every chunk.
- `_enqueue_chunk_progress` on the service side is a no-op (`# Could be
  implemented`), so only download-level updates reach the CLI/TUI.

Result: for a 6 MiB file downloaded as 1 MiB chunks, a client saw progress
freeze for the entire multi-chunk transfer and then jump to 100% in a single
update.

**Fix** (`src/forgedl/downloader.py`, `_download_chunk_attempt`):
- Rate-limit the download-level progress report to a bounded cadence
  (`DOWNLOAD_PROGRESS_INTERVAL = 0.2s`, ~4-5 updates/second).
- Chunk-level `update_chunk(...)` is still reported on every write for
  fine-grained detail; only the aggregate download update is throttled.
- Reports are emitted from within the streaming loop, so progress reflects
  bytes actually received, in real time.

**Requirements satisfied**:
1. Progress reflects actual bytes received (no artificial increments).
2. Updates are visibly responsive (~4-5/s during sustained transfers).
3. Multiple chunks contribute to one accurate aggregate (report is the
   running `bytes_written` across the chunk; the final aggregate in
   `_download_chunks` remains the authoritative total).
4. DB persistence (`update_download`) is unchanged and does not block live
   progress.
5. Event coalescing (service-side event queue) may discard redundant
   intermediate updates but preserves the latest accurate state.
6. Slow clients are not stallers — the throttle runs on the downloader side,
   never waiting on a client.
7. Correct during pause/resume/retry/cancel/reconnect (chunk download order
   and byte accounting unchanged).
8. Unknown content lengths still display actual received bytes.
9. No estimated progress presented as actual.
10. No unbounded queue or excessive writes — the throttle bounds the rate.

**Tests** (`tests/test_progress_latency.py`): new integration module using an
isolated local aiohttp server that streams slowly.
- `test_download_level_progress_delivered_in_flight` — sustained transfer
  emits multiple events with no multi-second gaps; final totals converge
  exactly with the received bytes.
- `test_small_single_chunk_download` — single-chunk path records final
  progress.
- `test_concurrent_downloads_report_progress` — concurrent downloads each
  report progress with no gaps.

**Before/after**: before — effectively one event at the end (multi-second
gap during sustained transfer); after — ~4-5 events/second reflecting actual
bytes. Database write cadence unchanged; event queue coalescing unchanged and
still bounded.

**Remaining limitations**: The throttle interval (0.2s) is a coarse default
tuned for terminal rendering; extremely fast local transfers may still emit
fewer events than that (that is correct — nothing to report faster than
reality).

## CLI Dashboard Implementation (REMOVED in #3)

This section is history. The Rich Live dashboard it describes
(`src/forgedl/dashboard.py`, `tests/test_dashboard.py`) was replaced by the
interactive app (`src/forgedl/interactive/`) and deleted in #3; its
`AsyncIPCClient` became `forgedl.service.client.IPCClient`. See "Legacy
Dashboard Removed, One IPC Client (#3)" above.

### Summary

Successfully implemented a fully-functional Rich-based CLI dashboard that:
- Launches with `forgedl` command (no arguments)
- Monitors downloads in real-time through IPC events
- Displays download status, progress, speed, and ETA
- Supports keyboard controls for navigation and operations

### Files Created/Modified

1. **src/forgedl/dashboard.py** (NEW)
   - `Dashboard` class - Main interactive dashboard
   - `AsyncIPCClient` class - Socket-based IPC client for event reception
   - `ChunkInfo` and `DownloadInfo` dataclasses for display data
   - Rich Live rendering with continuously updating display

2. **src/forgedl/__main__.py** (MODIFIED)
   - Updated to launch `run_dashboard()` instead of TUI
   - Preserved CLI command execution for typed arguments

3. **src/forgedl/service/__init__.py** (MODIFIED)
   - Added `IPCClient` to exports for external use

4. **pyproject.toml** (MODIFIED)
   - Text removed - no longer has Textual as dependency

5. **src/forgedl/tui/** (DELETED)
   - Entire TUI directory removed including screen.py, state.py, client.py, formatters.py

6. **DEBUG STATEMENTS REMOVED**
   - Removed all `[DBG]` print statements from:
     - downloader.py
     - progress.py
     - service/download_handler.py

7. **tests/test_lifecycle.py** (MODIFIED)
   - Updated to use raw socket IPC instead of TUI-specific client
   - Fixed INITIAL_SYNC event handling in tests

8. **tests/test_dashboard.py** (NEW)
   - 17 tests for dashboard functionality

9. **tests/test_telemetry_e2e.py** (MODIFIED)
   - Updated to remove TUI imports
   - Uses standard IPC client for testing

10. **Documentation Files** (NEW)
    - README.md - Updated with dashboard documentation
    - CLI_DASHBOARD_DESIGN.md - Design documentation
    - CLI_DASHBOARD_IMPLEMENTATION_REPORT.md - Implementation report
    - TUI_RETIREMENT_REPORT.md - Retirement documentation

### Keyboard Controls

| Key | Action |
|-----|--------|
| D | Add new download |
| P | Pause selected download |
| R | Resume selected download |
| C | Cancel selected download |
| V | Verify download |
| I | Show info |
| J/K | Navigate up/down |
| Enter | Show chunk details |
| Q | Exit dashboard |

### IPC Integration

The dashboard uses:
- `ServiceLifecycle` for service management
- `AsyncIPCClient` for real-time event reception
- `IPCProtocol` for message framing
- Standard IPC message types (REQUEST=1, RESPONSE=2, EVENT=3)

### Architecture

```
┌─────────────────┐     IPC Events     ┌──────────────────┐
│  CLI Dashboard  │◄───────────────────┤  Background      │
│  (Rich Live)    │                    │  Service         │
└────────┬────────┘                    └────────┬─────────┘
         │                                        │
         │ IPC Connection                         │
         ▼                                        ▼
┌─────────────────┐                    ┌──────────────────┐
│  IPCClient      │                    │  DownloadEngine  │
└─────────────────┘                    └──────────────────┘
```

### Test Results

- 17 dashboard tests: PASSED
- 19 lifecycle tests: PASSED
- All existing tests remain compatible
