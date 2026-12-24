# Forge-DL Architecture Specification

## 1. Overview

Forge-DL is being redesigned as a robust asynchronous HTTP/HTTPS download manager with **true parallel chunk downloading**. The system will divide large files into independently managed HTTP byte ranges downloaded concurrently while also supporting concurrent downloads of multiple separate files.

## 2. Core Principles

1. **Data Integrity**: Verify checksums and HTTP validators (ETag/Last-Modified)
2. **Reliable Recovery**: Resume after interruptions or restarts
3. **Correct Concurrency**: Global limits on HTTP requests and file operations
4. **Security**: Validate URLs, redirects, and content encoding
5. **Accurate Progress**: Per-chunk and aggregate progress tracking
6. **Performance**: Efficient scheduling and I/O
7. **Maintainability**: Clear separation of concerns

## 3. Domain Models

### Download
```python
@dataclass
class Download:
    id: int                        # Unique identifier
    url: str                       # Source URL
    output_path: Path             # Destination path
    total_bytes: int | None       # Content-Length (may be unknown)
    content_type: str | None      # MIME type from headers
    content_encoding: str | None  # Content-Encoding (gzip, etc.)
    etag: str | None              # Entity tag
    last_modified: str | None      # Last-Modified header
    created_at: int                # Timestamp
    updated_at: int                # Last update timestamp
    status: DownloadStatus        # Current state
    error: str | None             # Last error message
```

### Chunk
```python
@dataclass
class Chunk:
    id: int                        # Unique identifier
    download_id: int               # Parent download
    start_byte: int                # Inclusive start
    end_byte: int                  # Exclusive end
    downloaded_bytes: int          # Bytes received
    temporary_path: Path          # Temp file path
    status: ChunkStatus            # Current state
    error: str | None             # Last error message
    retries: int                   # Retry count
```

### ChunkStatus (Enum)
- `PENDING`: Not started
- `DOWNLOADING`: In progress
- `COMPLETED`: Successfully downloaded
- `FAILED`: Permanent failure
- `CANCELLED`: User cancelled
- `VERIFYING`: Checksum verification
- `VERIFIED`: Passed verification

### DownloadStatus (Enum)
- `PENDING`: Not started
- `DOWNLOADING`: Active
- `COMPLETED`: All chunks done
- `FAILED`: Unrecoverable error
- `PAUSED`: User paused
- `CANCELLED`: User cancelled
- `VERIFYING`: Final verification
- `VERIFIED`: Ready for finalization

### The commands on a download
`DOWNLOAD_COMMANDS` in `models.py` is the one table of the state changes a
user's command (`DownloadCommand`) allows, beside `Download.can_transition_to`,
which lists the changes the downloader may make:

| Command | Accepts a download that is | Puts it in |
|---------|----------------------------|------------|
| `pause` | pending, downloading | paused |
| `resume` | paused | downloading |
| `cancel` | pending, downloading, paused | cancelled |
| `retry` | failed, cancelled | pending |

The service's handlers of these commands and of their `--all` forms check it
(`Download.allows`). A command given a download in another state is refused
with a 400 naming the state (`Download.refusal`: `Cannot pause download 2 in
completed state`), and changes nothing: not the state, not its error text,
not a running task. An unknown id is a 404. `--all` takes what it always has:
`pause --all` the downloading ones, `resume --all` the paused ones, `retry
--all` the failed and cancelled ones. `verify` and `verify --all` keep their
own rule (`DownloadService.verify_download`).

## 4. HTTP Transport Layer

### Capability Detection
1. **HEAD Request** (preferred for metadata)
   - Content-Length
   - Accept-Ranges
   - ETag
   - Last-Modified
   - Content-Type
   - Content-Encoding

2. **Fallback to GET** if HEAD fails or returns 405

### Content Encoding
Every request of a download sends `Accept-Encoding: identity`: the HEAD size
request and its GET fallback, the 1-byte range probe, every chunk and the
one-stream GET. A server that compresses its answers (raw.githubusercontent.com
gzips unless asked for identity) would otherwise report the compressed size and
a weak ETag, and serve byte ranges of the compressed stream instead of the file.

- The one-stream GET takes its expected size, ETag and Last-Modified only from
  an identity answer. A compressed answer (a server or proxy that compresses
  anyway) leaves the size unknown and keeps no validator, so an interrupted
  stream starts over rather than resuming.
- A weak ETag (`W/...`) is never sent in `If-Range`, since it never matches
  there; Last-Modified stands in when known, else no `If-Range` is sent.

### Range Support
- The 1-byte probe (`Range: bytes=0-0`) decides between chunks and one stream
- When its answer cannot be used for chunks (a 200 to the range request, a
  `Content-Encoding` other than identity, a body of the wrong length) → the
  file downloads in one stream from the start; it fails only if that fails
- A malformed 206 otherwise (missing or wrong `Content-Range`) → protocol error
- If response is 416 → invalid range
- If server ignores Range header → sequential fallback

### Error Handling
- 200: Full content (may be sequential fallback)
- 206: Partial content
- 416: Invalid range
- 3xx: Follow redirects (with limit)
- 4xx/5xx: Classify as retryable or fatal
- A connection that cannot be made: its text (a download's `error`, shown by
  `forgedl info`) names the host, the port and the cause, as
  `Cannot connect to host 127.0.0.1:1: Connection refused`
  (`downloader.describe_failure`). aiohttp's own text names its TLS setting
  (`ssl:default`) even for a plain http URL, so it is not passed through; a TLS
  failure keeps it.

## 5. Chunk Planning and Scheduling

### Chunk Strategy
- **Minimum file size**: 1MB before chunking
- **Default chunk size**: 4MB
- **Minimum chunk size**: 1MB
- **No arbitrary maximum chunks** – allow many chunks for large files

### Scheduling Algorithm
1. Calculate optimal chunks based on file size
2. Enforce global HTTP request limit (default: 8 concurrent)
3. Enforce per-file chunk limit (default: 4 concurrent)
4. Use priority queue for chunk scheduling
5. Implement backoff for retries

### Concurrency Control

The system uses a custom `ConcurrencyLimiter` class (defined in `downloader.py`) instead of `asyncio.Semaphore` to allow runtime-adjustable limits via `set_limit()`.

**Key Design Points:**

- **Single Authority**: One `ConcurrencyLimiter` instance is the sole authority over the global HTTP concurrency limit (a maximum/cap on concurrent operations)
- **Thread-Safe**: Uses `threading.Lock` to guard the active count and limit, allowing mutation from any thread
- **FIFO Queuing**: Waiters are queued in FIFO order using per-waiter `asyncio.Event` objects
- **Runtime Changes**: `set_limit()` atomically updates the limit and wakes all waiters
- **Decrease Safety**: Decreasing the limit doesn't revoke existing permits; waiters re-check the limit before acquiring
- **Exactly-Once Release**: The `release()` method is idempotent (safe to call multiple times); the context-manager pattern ensures each `acquire` has exactly one matching `release`

```python
limiter = ConcurrencyLimiter(max_http_requests)

async with limiter:
    # HTTP request - limiter is a shared maximum, not individual permit ownership
```

**Note**: The limiter uses a shared counter model, not individual permit ownership tracking. The active counter alone does not provide ownership-safe protection against arbitrary duplicate releases; correctness is ensured through the structural guarantee of one `__aenter__` per `__aexit__` in context-manager usage.

**Convergence Invariant**: For a single download:
`actual concurrency <= min(global limit, per-download limit)`

For multiple simultaneous downloads:
`actual concurrency <= min(global limit, sum of active per-download limits)`

## 6. File Writing Strategy

### Approach: Separate Temporary Files Per Chunk

**Rationale**:
- Simple to implement
- Clear isolation between chunks
- Explicit verification ensures data correctness

**Implementation**:
1. Create unique temp file for each chunk
2. Write chunk data sequentially to temp file
3. Verify checksum (SHA-256) of chunk
4. Concatenate verified chunks to staging file
5. Final file verification
6. Atomic finalization to destination
7. Clean up temp files

**Safety Measures**:
- Unique temporary paths
- Verify Content-Range matches byte offsets
- Checksum verification before concatenation
- Atomic finalization prevents partial writes
- Protection against accidental overwriting

**Note**: Local SHA-256 checksum does not prove authenticity without a trusted expected checksum. Used for recovery and detecting local inconsistencies.

### Resuming an Unfinished Chunk
A chunk's temp file holds its first bytes, in order. A retry after a dropped
connection, and a resume after a pause (its chunk `PAUSED` or `FAILED`), keep
those bytes and ask only for the rest (`Range: bytes=<start + kept>-<end>`),
appending to the file:
- Only when an `If-Range` validator (a strong ETag, else Last-Modified) guards
  the request: a changed file then answers 200 and the download fails instead
  of mixing two versions. With no validator a chunk starts over from its first
  byte.
- A file that is not shorter than its chunk, a completed chunk whose file is
  wrong, and any file left in the chunk folder when a new chunk plan is made
  start over from the chunk's first byte.
- An attempt that kept new bytes does not count against `retry_attempts`, so a
  link that drops every few hundred kilobytes still finishes a 4 MiB chunk; one
  that brings nothing new gives up after `retry_attempts` retries.
- A short chunk body with no connection error is a dropped transfer too, and is
  retried; a longer one than asked for is the server's error.

## 7. Persistence Layer

### Database Location
- The database is resolved through `utils.get_database_path()` and is the *only* canonical location.
- Both the CLI (`list`, `info`, `verify`) and the background service use it, so a service restart always preserves access to existing records.
- The service must **not** resolve its database relative to the runtime dir; doing so opens an empty database after a restart and makes existing records invisible.
- The database and the chunk files share one data folder, `utils.get_data_dir()`: `$XDG_DATA_HOME/forgedl`, by default `~/.local/share/forgedl`. A download's unfinished chunks are in its `chunks/download_<id>_<output path>/`.
- Chunk files were kept in `~/.local/share/forgedl/chunks` whatever `XDG_DATA_HOME` said. A download paused then and resumed now first moves the files its saved chunks name there into its current chunk folder, keeping their bytes, and removes that old folder (`DownloadManager._adopt_home_chunk_files`); the cleanup after assembly removes only the current one.

### Database Schema
```sql
CREATE TABLE downloads (
    id INTEGER PRIMARY KEY,
    url TEXT NOT NULL,
    output_path TEXT NOT NULL,
    total_bytes INTEGER,
    content_type TEXT,
    content_encoding TEXT,
    etag TEXT,
    last_modified TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    status TEXT NOT NULL,
    error TEXT
);

CREATE TABLE chunks (
    id INTEGER PRIMARY KEY,
    download_id INTEGER NOT NULL,
    start_byte INTEGER NOT NULL,
    end_byte INTEGER NOT NULL,
    downloaded_bytes INTEGER NOT NULL DEFAULT 0,
    temporary_path TEXT,
    status TEXT NOT NULL,
    error TEXT,
    retries INTEGER NOT NULL DEFAULT 0,
    FOREIGN KEY (download_id) REFERENCES downloads(id)
);
```

### Recovery Procedure
1. Load all downloads with status != COMPLETED, FAILED, CANCELLED
2. For each download:
   - Re-validate HTTP metadata (ETag/Last-Modified)
   - Check existing chunks
   - Requeue incomplete chunks
3. Resume from most recent consistent state

## 8. Progress System

### Progress Events
```python
@dataclass
class ProgressEvent:
    download_id: int
    chunk_id: int | None
    bytes_transferred: int
    speed: float          # bytes/sec
    status: str
    error: str | None
    timestamp: int
```

### Aggregation Logic
- Calculate per-chunk progress: `(downloaded_bytes / chunk_size) * 100`
- Calculate file progress: `(sum(downloaded_bytes) / total_bytes) * 100`
- Calculate ETA: `remaining_bytes / average_speed`
- Emit events via async queue for non-blocking updates
- On the service's event stream a download's changes, its chunks' with them,
  go out as one `progress` update per interval, 100 ms by default (9.2,
  `coalescer.py`)

## 9. Module Structure

```
src/forgedl/
├── __init__.py
├── cli.py              # CLI interface (Typer): parses arguments, prints
├── api.py              # Client API: the CLI's and the app's way to the service (9.3)
├── utils.py            # Shared helpers: database path, next id, URLs
├── logs.py             # Logging: the service's log file and its level (15.9)
├── models.py           # Domain models
├── transport.py        # HTTP transport layer
├── scheduler.py        # Chunk scheduling
├── writer.py           # File writing logic
├── verifier.py         # Checksum verification
├── persistence.py      # SQLite operations
├── progress.py         # Progress tracking
├── engine.py           # Core download engine
└── tui/                # Terminal UI components
    ├── __init__.py     # Package exports
    ├── client.py       # IPC transport client
    ├── state.py        # Centralized state store
    ├── formatters.py   # Display formatting helpers
    └── screen.py       # Download list screen
```

## 9.1 TUI Architecture

The TUI package provides a terminal-based interface for monitoring and managing downloads. It consists of three layers:

### IPC Transport Layer (`client.py`)
- **Responsibility**: Pure wire protocol communication
- **No Textual dependency**: Uses only stdlib and service IPC protocol
- **Single reader task**: Ensures deterministic event delivery
- **Events**: INITIAL_SYNC, DOWNLOAD_PROGRESS, DOWNLOAD_COMPLETE, etc.

### State Store (`state.py`)
- **Responsibility**: Client-side synchronized state
- **Indexed by download ID**: Fast lookup and iteration
- **Sequence tracking**: Staleness detection via event sequence numbers
- **Event processing**: Applies INITIAL_SYNC and lifecycle events
- **Authoritative source**: The service (state store is a cache)

### Display Layer (`screen.py`)
- **Responsibility**: Textual-based presentation layer
- **DownloadListScreen**: Main TUI screen (inherits from `textual.screen.Screen`)
- **HelpScreen**: Help display screen (inherits from `textual.screen.Screen`)
- **DetailScreen**: Download detail view screen (inherits from `textual.screen.Screen`)
- **SettingsScreen**: Settings configuration screen (inherits from `textual.screen.Screen`)
- **AddDownloadDialog**: URL input dialog screen (inherits from `textual.screen.Screen`)
- **StopServiceConfirmScreen**: Shutdown confirmation screen (inherits from `textual.screen.Screen`)
- **ForgeDLApp**: Textual application entry point
- **Live updates**: Reacts to state store changes via IPC events
- **Keyboard navigation**: Support for row selection and movement

### Formatters (`formatters.py`)
- **Responsibility**: Presentation-ready value formatting
- **Byte size formatting**: Human-readable with appropriate units
- **Progress calculation**: Percentages, bars, ETA, speed
- **Status formatting**: Labels and indicators
- **No TUI coupling**: Pure functions, easily tested

### Architecture Invariants
1. IPC client owns only transport (socket, reader task, pending map)
2. State store owns download state (no SQLite access)
3. Formatters own display logic (no Textual imports)
4. Service remains authoritative; TUI is a view layer
5. All TUI screens inherit from `textual.screen.Screen` for proper integration with `push_screen()`

## 9.2 Service IPC (`src/forgedl/service/`)

The background service listens on one Unix socket in the runtime directory, the
IPC socket (`forgedl.sock`). It carries requests and their replies, and, to a
connection that subscribes, the service's event stream.

- **`framing.py`** - the one frame format of the socket: a 4-byte big-endian
  payload length, a 4-byte little-endian message type, then a JSON payload. It
  encodes frames and reads them whole (read-exact with a timeout), for the IPC
  server and client and the event stream. A frame cut short is an error that
  ends the connection, never a reader left out of step.
- **`ipc.py`** - the message types (REQUEST=1, RESPONSE=2, EVENT=3), `IPCProtocol`
  and the asyncio `IPCServer`. A connection that has not subscribed is closed
  after 5 s without a request; a subscribed one stays open while the client
  keeps it.
- **`events.py`** - the event stream's typed events, defined once and used by
  the service's encoder and every client's decoder (the stream's version is
  `STREAM_VERSION`, one integer raised only by a breaking change). Each event is
  one EVENT frame: `{"v": 1, "seq": N, "type": ..., "data": ...}`. The types:
  - `snapshot`: every download with its chunks; the first thing a subscriber
    gets;
  - `added`, `paused`, `resumed` (a resume or a retry), `completed`, `error`,
    `cancelled`, `verified`: the download's whole record after the change;
  - `progress`: what changed in a running download in one interval (see
    `coalescer.py`): its bytes, `progress` (a percentage), speed and status;
    `chunks`, each chunk that changed since its last update, whole (id, byte
    range, bytes done, status, retries, error); and `sampled_at`, when the
    service took these numbers, in seconds on its monotonic clock. A client
    derives a chunk's speed from two updates that carry it; the service
    computes none. A chunk's change rides only here (the `chunk_progress`
    event of #4 is retired);
  - `removed`: the ids of downloads whose records were deleted (`flush`).

  `EventDecoder` skips what it cannot read (an unknown type, another version, a
  malformed body), counts every skip by kind (`skipped`) and logs each kind
  once, as a warning; it never raises. `StreamState` folds a subscriber's
  events into its downloads and checks the numbers: a skipped `seq` means an
  event was lost, and so does a malformed event (the change it carried is
  missing), so the client counts them (`lost`), logs a warning, stops
  applying events and subscribes again for a fresh snapshot. An unknown type
  is skipped and takes its number, as the stream allows: it is not a gap.
- **`stream.py`** - `EventStream`, the service's side: a client sends
  `SUBSCRIBE` and gets a snapshot, then every event the service publishes,
  numbered per connection. Each subscriber has a bounded queue and its own
  writer task, so one that does not read holds up no one; when its queue is
  full an event is dropped but its number is used, and the client sees the gap.
  Every dropped event is counted (`EventStream.dropped`); a warning says when a
  subscriber starts to lose events, and another how many it lost once it
  resyncs or goes, so a client that stopped reading does not write one warning
  per event. Subscribing again on the same connection empties the queue and
  sends a fresh snapshot first.
- **`client.py`** - `IPCClient`, the synchronous client of the IPC socket, the
  CLI's. One reader thread reads every frame: a reply goes to the request with its
  `id`, an event to a queue (`read_event`). Requests may come from several threads;
  when the service closes the connection, waiting requests fail at once. Its users:
  - the client API's `EventStream` (9.3), the connection of `download --watch`
    (`cli.WatchProgressHandler`);
  - `ServiceLifecycle.send_ipc_request` and `send_shutdown`, which the client
    API's requests from the CLI go through.

  `client.py` is also the one place a synchronous client opens a Unix socket
  (`open_unix_socket`, and `socket_accepts` for the lifecycle's is-it-running
  check).

  A frame the reader cannot hand on (not JSON, or of a type it does not know)
  is dropped, counted (`IPCClient.dropped`) and logged as a warning, and the
  next frame is read; a dropped event leaves a gap in the numbers, so the
  stream's reader asks for a fresh snapshot at the next event. The async
  client does the same.
- **`async_client.py`** - `AsyncIPCClient`, the same client on an asyncio loop:
  the same frames, requests, replies and events, read and written with asyncio
  streams (`asyncio.open_unix_connection`). Each connection has one reader task: a
  reply resolves the future of the request with its `id`, an event goes to the
  connection's queue. When the service closes the connection, waiting requests
  fail at once, and `read_event` returns the events that came before, then None.
  It starts no thread and runs nothing in an executor. Its user is the client
  API's `AsyncEventStream` (9.3), the interactive app's connection.
- **`telemetry.py`** - `TelemetryCollector`, the live numbers of the running
  downloads from the progress callbacks. It feeds the stream: the service builds
  its `progress` updates from it and lays it over the database's records in a
  snapshot.
- **`coalescer.py`** - `ProgressCoalescer`: a running download reports every
  64 KiB a chunk writes, far more often than a client can use. The progress
  callbacks mark which downloads and which of their chunks changed; once an
  interval the coalescer sends one `progress` update per download that changed,
  built from the telemetry as it is then, with the chunks that changed in it.
  - The interval is the config's `progress_interval_ms`: 100 ms (10 updates a
    second) by default, 100 to 200 accepted; another value is refused with a
    message (by `SET_CONFIG`, and at start in the service log). A change
    applies at once.
  - A change after a quiet interval goes out at once; those within the interval
    after it go out together at its end, so a change reaches a client within
    one interval. Each download sends at most one update an interval.
  - Nothing changes, nothing is sent: no timer runs while no change waits.
  - An event that carries a download's whole record (`completed`, `paused`,
    `removed` ...) drops its waiting changes, which the record holds, so no
    update follows it with older numbers.
  - A download in chunks reports its own bytes when a chunk ends; until it
    first does, its updates carry the numbers of its database record.

The interactive app (`src/forgedl/interactive/`) is what `forgedl` opens with no
arguments; the Textual `tui/` package of 9.1 was retired before it. It runs on
one asyncio loop, prompt_toolkit's, and starts no thread beside it:

- `ServiceProducer` (`interactive/producer.py`) owns the app's service I/O, as
  tasks on that loop, through the client API's async form (9.3). Its stream task
  holds one subscription: it publishes each change to the app's state, asks for
  a fresh snapshot after a gap, and when the service goes it shows the app
  disconnected and reconnects with a backoff that doubles from 0.25 s up to 5 s,
  rebuilding the list from the new snapshot.
- Each command that needs the service (`interactive/app.py`, `CommandExecutor`)
  is a task of its own (`ServiceProducer.spawn`), sent on the subscribed
  connection. Enter returns at once and the answer shows in the output area
  when it comes, so a slow or hung request blocks neither typing nor redrawing,
  and commands run side by side. `help`, `clear` and `exit` need no service and
  answer at once.
- The app's state (`AppState`) is changed only on the loop, by the stream task;
  its publish and subscribe drive the redraw.
- The service is started, when it is not running, before the loop starts
  (starting it waits for its socket). Then the producer connects (waiting up to
  2 s for the snapshot) and the prompt_toolkit app runs. On exit, also while it
  reconnects or a command waits, every task of the producer is cancelled and
  awaited and the connection closed, so no task is left pending.

The app redraws when its state is published, so on each event (up to 10
progress updates a second per running download); it has no timer of its own,
and nothing is redrawn while nothing changes. It keeps the chunks each update
carries but does not draw them yet. `download --watch` (`cli.WatchProgressHandler`)
reads the same stream with the synchronous client.

## 9.3 The client API (`src/forgedl/api.py`)

The CLI and the interactive app reach the service only through `forgedl.api`.
It imports no Rich, Typer or prompt_toolkit; what to print is the front end's.

- **`ServiceAPI`** - every request, with typed parameters and a typed result:
  `add`, `list_downloads`, `info`, `pause`, `resume`, `cancel`, `retry`, `verify`,
  their `--all` forms (`pause_all`, `resume_all`, `retry_all`, `verify_all`),
  `flushable` and `delete` (flush), and `health`. It sends through a transport;
  the CLI's sends each request on a connection of its own (`send_ipc_request`).
- **`EventStream`** - a connection subscribed to the event stream (9.2):
  `download --watch` reads it, and subscribes again after a gap.
- **The async forms** - `AsyncServiceAPI` has each request of `ServiceAPI` as a
  coroutine, with the same parameters, result and errors, and `AsyncEventStream`
  is `EventStream` on an asyncio loop (`service/async_client.py`). The interactive
  app uses them on prompt_toolkit's loop: its producer reads the stream and its
  commands send on the subscribed connection (`AsyncEventStream.send`). Each
  request is defined once (its method, parameters and how its result is read)
  and sent by both forms, so the CLI's synchronous path and the app's async one
  ask the same and read the answer alike.
- **The service** - `ensure_service` (the app, and `download`), `start_service`,
  `stop_service`, `is_running` and `service_status` (the `service` commands).
- **Errors** - an operation that does not succeed raises a `ServiceError`, whose
  text is the message to show: `ServiceNotRunning`, `ServiceStartFailed`,
  `RequestFailed` (no reply came), `ServiceRefused` (the service's own error,
  with its `code`), `DownloadNotFound`, `UnexpectedReply`, `ShutdownFailed` and
  `StopTimeout`.

`cli.py` parses arguments, calls the API and prints. The helpers the CLI, the app
and the service share (`get_database_path`, `get_next_download_id`,
`filename_from_url`, `read_url_file`) are in `utils.py`, so the service imports
nothing from `cli.py` and loads no Typer.

`add`, `resume` and `retry` take an optional `site` (9.4): what a browser hands
over with a download.

## 9.4 The browser extension (`browser/`, `src/forgedl/browser/`)

Firefox and the Chrome family send downloads to the service through a browser
extension (#22). A web extension cannot open a Unix socket, so it talks to a
helper program that the browser starts through native messaging, and the helper
talks to the service through the client API (9.3).

```
extension (browser/extension/)  --native messaging (stdin/stdout)-->  helper
  (forgedl.browser.host)  --client API, IPC socket (9.2)-->  service
```

- **The extension** (`browser/extension/`, one Manifest V3 manifest for both
  families; `browser/README.md`). Its background hands a download over from the
  right-click entry "Download with ForgeDL", and, with the settings' switch on,
  each browser download over a size or of a type picked. Its pages: the toolbar
  popup (the downloads, live, with Pause and Resume, and the last hand-overs), the
  settings, the "Ask each time" folder window, and the one-time question before a
  site's login (its cookies) is first passed. A hand-over waiting for one of those
  windows is kept in `storage.session`, so it goes on when the browser stopped the
  background meanwhile. The wheel carries the folder as
  `forgedl/browser/extension/` (`pyproject.toml`), and its manifest's version is
  the package's.
- **The helper** (`forgedl.browser.host`). Each message is a 32-bit length in the
  machine's byte order, then UTF-8 JSON. Its commands: `hello`, `add`, `pause`,
  `resume` (a failed download is retried), `downloads`, `watch` (the downloads,
  then again on each change of the service's event stream, at most five times a
  second), `choose_folder` (zenity or kdialog) and `withdraw`. Each command that
  needs the service starts it first when it is not running
  (`api.start_service`). `add` picks the path: the folder given, else ForgeDL's
  `output-dir` (`download_dir` in `config.toml`, else the desktop's Downloads
  folder), the name the browser suggests or the URL's, numbered when taken. A
  browser download the switch took names its file (`browser_path`); saved in
  that file's folder (as by default, when ForgeDL's folder and the browser's
  are the desktop's Downloads folder), ForgeDL takes that very path while
  nothing is there yet (the Chrome family writes `NAME.crdownload`) or only
  Firefox's empty placeholder (beside `NAME.part`), so the file keeps the
  browser's name. A paused, failed or cancelled download of the same URL in the
  same folder is resumed with the new `site` instead of added again. With
  `confirm` (a browser download the switch took), it waits on the event stream
  until ForgeDL fetches the file; when the download fails, or its size is not
  the browser's, it takes the download back (cancelled, its record deleted) and
  says why, and the browser goes on with its own. When the browser finishes
  first, the extension sends `withdraw`, which takes ForgeDL's copy back the
  same way. Either removes only a file ForgeDL began at a path of its own: a
  file at the browser's path is the browser's (it moves its finished file
  there), whatever ForgeDL wrote before, and without `browser_path` no file is
  removed.
- **Its registration** (`forgedl.browser.install`, `forgedl browser install`): a
  manifest in each installed browser's folder for native messaging hosts names
  the helper (a script in the data folder that runs this forgedl's Python) and
  allows only the extension's id (`forgedl.browser.GECKO_ID`, and `CHROME_ID`,
  which the manifest's `key` fixes). No network port is opened. The command then
  opens the extension: the signed file in Firefox (from the wheel, the data
  folder, or the release's assets), the extensions page in the Chrome family.
- **The site request** (`forgedl.site_request.SiteRequest`): the site's cookies,
  the referring page and the user agent of one download. `ADD_DOWNLOAD`,
  `RESUME_DOWNLOAD` and `RETRY_DOWNLOAD` take it as `site`; a malformed one is
  refused with 400 and changes nothing. The service keeps it in memory by
  download id (`DownloadService._sites`), never in the database or the log, and
  drops it when the download completes, is cancelled or deleted; a resume or
  retry without one uses the one held. The download's HTTP session
  (`downloader.http_session`) sends the referer and user agent with every
  request, and the cookies from a cookie jar of their own, each to the domain
  and path the browser keeps it for, so a redirect to another host gets none.
  Its `repr` names no value. After a service restart the logins are gone, so a
  download that needs one resumes after one more hand-over.

## 10. Testing Architecture

### Test Infrastructure
- Local aiohttp web servers
- Controlled failure injection
- Checksum verification
- Concurrent write testing
- Service cleanup (`tests/conftest.py`): every process a test starts inherits a mark of
  that test in its environment; when the test ends, each live `forgedl.service` process
  that carries it is stopped by its pid (SIGTERM, then SIGKILL), also when its start
  failed. At the end of the session any service still carrying the run's mark is stopped
  and the run fails.

### Key Test Cases
1. **Parallel Downloads**: Verify multiple chunks download concurrently
2. **Out-of-Order Completion**: Test chunks finishing in random order
3. **Server Limitations**: Simulate servers that ignore Range headers
4. **Partial Failures**: Verify retry logic and chunk recovery
5. **Concurrency Limits**: Ensure global HTTP request limits
6. **Data Integrity**: Verify checksums match expected values
7. **Recovery**: Test resume after process restart

## 11. Implementation Plan

**Milestone 1: IPC Transport Client**
- Deliverables: `tui/client.py` with TUIIPCClient
- Completion: ✅ COMPLETE - Async transport with event delivery

**Milestone 2: Centralized State Management and Formatting**
- Deliverables: `tui/state.py`, `tui/formatters.py`, tests
- Completion: ✅ COMPLETE - State store with sequence-aware event processing
- Tests: 62 new tests covering state, events, and formatters

**Milestone 3: Download List Screen**
- Deliverables: `tui/screen.py` with DownloadListScreen and ForgeDLApp
- Completion: ✅ COMPLETE - Textual-based download list with live updates
- Tests: 18 new tests covering screen, events, navigation, and integration
- Features: Table display, connection status, keyboard navigation, live updates

**Phase 3: HTTP transport and capability detection**
- Deliverables: transport.py with HEAD/GET logic
- Completion: HTTP tests pass

**Phase 4: Parallel chunk engine and file writing**
- Deliverables: engine.py, writer.py
- Completion: Parallel download tests pass

**Phase 5: Persistence, resume and crash recovery**
- Deliverables: persistence.py
- Completion: Recovery tests pass

**Phase 6: Progress/event system**
- Deliverables: progress.py
- Completion: Progress tracking tests pass

**Phase 7: CLI/TUI integration**
- Deliverables: cli.py updates
- Completion: CLI tests pass

**Phase 8: Integration testing, hardening, performance and documentation**
- Deliverables: Full test suite, docs
- Completion: All tests pass

## 12. Migration Path

- Preserve existing CLI interface
- Maintain database schema compatibility
- Provide clear upgrade instructions
- Ensure backward compatibility with existing download records

## 13. Technical Decisions

### 1. HTTP Ranges
- Use a real Range bytes=0-0 probe to detect server support for range requests.
- Validate the response with exact 206/Content-Range headers.
- Implement a safe fallback to sequential download when the server returns 200.
- Cancel outstanding range workers before falling back to sequential mode to avoid resource waste.

### 2. Content Encoding
- Ensure consistent byte representation for all ranges by normalizing content encoding.
- Use identity encoding as the default and validate responses.
- Leverage aiohttp's automatic decompression for gzip and deflate encodings.
- Validate that the Content-Encoding header matches the expected encoding and handle mismatches gracefully.

### 3. File Integrity
- Specify expected chunk lengths and validate them during download.
- Use unique temporary files for each chunk to ensure isolation.
- Flush and fsync each chunk after writing to ensure durability.
- Verify checksums (SHA-256) for each chunk before concatenation.
- Assemble chunks in order and finalize the staging file atomically.
- Protect existing destination files by verifying they are not corrupted before overwriting.

### 4. Crash Consistency
- Write chunks to temporary files first, then sync them to disk before updating the database.
- Verify each chunk's checksum before updating its status in the database.
- Commit the chunk state to SQLite only after successful verification and disk sync.
- In case of inconsistencies, recover by re-validating HTTP metadata and requeuing incomplete chunks.

### 5. Database
- Implement schema versioning to handle database migrations.
- Use foreign keys with uniqueness constraints to maintain referential integrity.
- Enforce transactions for all database operations to ensure atomicity.
- Validate the database schema on startup and migrate if necessary.

### 6. State Transitions
- Define explicit valid transitions for downloads and chunks:
  - Downloads: PENDING → DOWNLOADING → (COMPLETED|FAILED|PAUSED|CANCELLED)
  - Chunks: PENDING → DOWNLOADING → (COMPLETED|FAILED|CANCELLED|VERIFYING|VERIFIED)
- Allow retries for failed chunks up to a maximum limit.
- Support pause and resume functionality for downloads.
- Ensure cancellation propagates to all associated chunks.

### 7. Progress
- Use snapshot semantics for progress events to avoid race conditions.
- Sample speed over a sliding window to smooth outliers.
- Account for retries by resetting the speed calculation when a chunk is retried.
- Avoid double-counting bytes by tracking downloaded bytes per chunk accurately.

### 8. Concurrency
- Clarify global request limits (default: 8 concurrent HTTP requests) vs per-file chunk limits (default: 4 concurrent chunks).
- Use ConcurrencyLimiter (custom class) for global HTTP limits with runtime-adjustable `set_limit()` method; use asyncio.Semaphore for per-file chunk limits.
- Prioritize chunk scheduling based on download progress and chunk size.

## 14. Repository Inventory

The repository includes the following key files:

- `tests/test_utils.py`: Contains utility functions for testing.
- Intentional RAR test files: Used for testing specific file formats and edge cases.

## 15. Application Lifecycle

### 15.1 Automatic Service Startup

When the user runs `forgedl` without arguments:

1. The CLI checks if a background service is already running via the Unix socket IPC protocol
2. If no service exists or the socket is stale, it starts a detached service process using `subprocess.Popen`
3. The service is started with `stdin=subprocess.DEVNULL` to prevent blocking on stdout/stdout
4. The process is detached using `start_new_session=True` to survive terminal closure

### 15.2 Service Detection

Service detection uses multiple methods:

1. **Socket-based check**: Test if the Unix socket exists and accepts connections
2. **IPC health check**: Send a HEALTH request via IPC to verify the service is responsive
3. **Singleton lock**: The service acquires a flock-based lock to ensure single instance

### 15.3 TUI Launch

Once the service is confirmed running:

1. The app's client connects via IPC and subscribes to the event stream (9.2)
2. The stream's snapshot establishes the baseline state
3. The download list screen displays current downloads
4. Live updates continue via the stream's events; when the service goes, the app
   shows it is disconnected and reconnects with a capped backoff

### 15.4 TUI Exit vs Service Shutdown

**Important**: These are separate operations:

- **TUI Exit (Q)**: Only closes the TUI interface. The background service continues running.
- **Stop Service (S)**: Sends a SHUTDOWN request to the service, which gracefully pauses downloads and exits.

### 15.5 Explicit Service Shutdown

The TUI provides a **Stop Service** command:

1. User presses `S` or selects Stop Service
2. Confirmation dialog appears if downloads are active
3. User confirms or cancels
4. If confirmed, active downloads are paused via IPC
5. SHUTDOWN request is sent to the service
6. The service gracefully exits

### 15.6 Process Ownership

Process ownership rules ensure safety:

- Only the service owner can clean up runtime files
- PID files are for informational purposes only
- No process is killed based solely on PID
- Unix socket presence does not indicate active service (stale socket check)

### 15.7 Socket Paths

`ServiceLifecycle` resolves the IPC socket's path (`resolve_socket_path`), so the
service and every client (CLI, `download --watch`, interactive app) agree on it:

1. It is in the runtime folder (`$XDG_RUNTIME_DIR`, or `~/.cache/forgedl`), as
   `forgedl.sock`, when its path fits the Unix limit: `sun_path` holds 108 bytes on
   Linux (104 on macOS and the BSDs), the terminating NUL byte included.
2. When it would not fit, it goes to a short fallback folder, `forgedl-<uid>` under
   `/tmp` (under `$TMPDIR` if `/tmp` cannot be used), as `<hash>.sock`, where `<hash>`
   is taken from the runtime folder's real path. The folder is created 0700; an
   existing one must be a real folder (not a link) owned by the user, and is made 0700
   if its mode is anything else.
3. When no fallback folder can be used, `socket_path_error` names the path, its length,
   the limit and why each folder was refused. The launcher reports it without starting a
   service, and the service exits with it.

The lock and pid files, and the service's standard error (`service.log`), stay in the
runtime folder; the service's own log is in the state folder (15.9).

### 15.8 Start Errors

The launcher writes the service's standard output and error to `service.log` in the
runtime folder. The service logs its warnings and errors there as well as in its log
file (15.9), one line each: `[Service] Warning: ...`, `[Service] Error: ...`. A start
that fails logs `[Service] Error: <cause>` and its traceback, removes its socket and
pid files and exits with code 1. The launcher (`start_detached_service`) reads what this
start wrote to that file when the service exits or does not answer in time, and returns
that cause in its error, which `forgedl service start` prints.

### 15.9 Logging and Error Handling

Every module of the library and the service logs to a logger of its own,
`logging.getLogger(__name__)`, under the `forgedl` logger; `print()` is left only for the
CLI's output to its user. Where the records go is up to the program (`forgedl.logs`):

- The service sends every record from its level up to its log file, `service.log` in
  the state folder (`$XDG_STATE_HOME/forgedl`, by default `~/.local/state/forgedl`),
  rotated at 1 MiB with five old files kept, and its warnings and errors also to its
  standard error (15.8). Its level is `info` unless `--log-level` says otherwise
  (`forgedl service start --log-level debug`, and `service restart`); other libraries
  log their warnings and errors only. The file is opened once the service holds its
  lock, so an instance that finds another running writes nothing to the other's log; one
  that cannot open it says so on standard error and goes on.
- The CLI sets nothing up: Python prints a warning or an error on standard error.
- The interactive app shows the `forgedl` warnings in its output area while it runs.

No error is swallowed. A broad `except Exception` is left only at a boundary that must
not end on any error (a download's task, a request of the IPC server, an item of a bulk
command, a progress callback, a subscriber, the service's start) and logs what it caught
with its context and traceback, or re-raises it (a database rollback). The failures a
download expects (`downloader.EXPECTED_FAILURES`: the server's or the network's, a
timeout, the disk's, a refused request) are logged as a warning with their message, any
other with its traceback. Elsewhere the catch names the exceptions it expects. Where the
app or the CLI shows the error to its user (a command's error in the app's output
area, a watch that stopped), its traceback is logged at `debug`. Ruff's `BLE001` and
`S110` hold every broad catch to this.

Nothing is dropped silently: an event the service drops for a client that does not keep
up, a frame a client cannot read, an event a client skips or loses: each is counted and
logged as a warning, and the client asks for a fresh snapshot where the stream allows
(9.2).
