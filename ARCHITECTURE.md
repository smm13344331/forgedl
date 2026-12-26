# ForgeDL architecture

This page describes the code on `main` as it is. What is not built yet is under
[Planned](#14-planned); what is known to be broken is in
[DEVELOPMENT_STATUS.md](DEVELOPMENT_STATUS.md). [COMMANDS.md](COMMANDS.md) describes
the commands as a user sees them.

## 1. Overview

ForgeDL is two front ends and one background service:

```
  forgedl COMMAND                      forgedl (no arguments)
  cli.py: Typer and Rich               interactive/: prompt_toolkit, one asyncio loop
          │ synchronous                          │ asyncio
          └──────────── forgedl.api: the client API ─────────────┘
                                   │
                   Unix socket: requests, replies, the event stream
                                   │
                    python -m forgedl.service (service/)
          DownloadService: the requests, the downloads' tasks, the event stream
                │                                  │
     DownloadManager (downloader.py)      DownloadDatabase (database.py)
          aiohttp, HTTP and HTTPS                 SQLite
```

- The service is one process per user. It owns the database and runs every download
  as an asyncio task on its own loop. It goes on when the front end that started it
  ends.
- The front ends never open the database or run a download. They reach the service
  only through the client API (`forgedl.api`), over the service's Unix socket.
- The service sends every change to a download on its event stream: a snapshot, then
  one event per change. The interactive app and `download --watch` draw from it.

## 2. Entry points

| Entry | Code | What it runs |
|-------|------|--------------|
| `forgedl` | `forgedl.__main__:main` (`[project.scripts]` in `pyproject.toml`) | With no arguments, the interactive app (`interactive.run_interactive`); with any, the Typer app (`cli.app`). |
| `python -m forgedl` | `forgedl/__main__.py` | The same. |
| `python -m forgedl.service [--runtime-dir DIR] [--log-level LEVEL]` | `forgedl/service/__main__.py` | The background service (section 6). The launcher starts it (section 11.1); it is not meant to be run by hand. |
| The browser extension's helper | `forgedl.browser.host:main` | The native messaging helper (section 8, "The browser extension"). A browser starts it, through the script `forgedl browser install` writes; it is not meant to be run by hand. |

## 3. Modules

```
src/forgedl/
├── __main__.py         The entry point (section 2)
├── cli.py              The commands: parse the arguments, call the client API, print (Typer, Rich)
├── api.py              The client API: the front ends' one way to the service (section 8)
├── browser/            The browser extension's side in Python (section 8, "The browser extension")
│   ├── __init__.py         The extension's ids and folder (the wheel carries it as browser/extension/)
│   ├── host.py             The native messaging helper the browser starts
│   └── install.py          forgedl browser install: registers the helper, opens the extension
├── markup.py           escape: the front ends' outside text as Rich markup that prints as written
├── site_request.py     SiteRequest: a browser's cookies, referer and user agent for one download
├── interactive/        The interactive app (section 9)
│   ├── app.py              InteractiveDashboard (the terminal's one owner), CommandExecutor, run_interactive
│   ├── app_state.py        AppState: the downloads as the app shows them, with publish and subscribe
│   ├── command_interface.py  CommandInterface: the prompt's text, history, completion and parsing
│   └── producer.py         ServiceProducer: the app's service I/O, as tasks on its loop
├── service/            The background service (sections 6 and 7)
│   ├── __main__.py         The service's process: start, serve, stop
│   ├── download_handler.py DownloadService: the requests, the downloads' tasks, the events
│   ├── lifecycle.py        ServiceLifecycle: socket path, locks, pid file, launcher, stop
│   ├── ipc.py              IPCServer and the message types
│   ├── framing.py          The socket's one frame format
│   ├── events.py           The event stream's typed events, encoder and decoder
│   ├── stream.py           EventStream: the service's side of the stream
│   ├── coalescer.py        ProgressCoalescer: one progress update per download per interval
│   ├── telemetry.py        TelemetryCollector: the running downloads' live numbers
│   ├── client.py           IPCClient: the synchronous client (threads)
│   └── async_client.py     AsyncIPCClient: the asyncio client
├── downloader.py       DownloadManager: the HTTP downloads (section 5)
├── progress.py         ProgressTracker and ProgressCallbacks: the downloader's progress reports
├── database.py         DownloadDatabase: SQLite (section 10)
├── models.py           Download, Chunk, their states, DownloadConfig, DOWNLOAD_COMMANDS (section 4)
├── config.py           ConfigManager: reads and writes config.toml (section 10.3)
├── logs.py             Where the logs go, at what level (section 11.6)
├── utils.py            Shared helpers: the data folder, the database path, the next ID, file names and free numbered ones, URL files, times
├── settings.py         Friendly names, parsing and formatting of the settings; no command uses it yet
└── theme.py            Rich colour styles; no command uses it yet
```

`settings.py`, `theme.py` and `cli.RichProgressHandler` are used only by their tests.

## 4. The domain model (`models.py`)

### Download and Chunk

A `Download` is one file: `id`, `url`, `output_path`, `status`, `total_bytes` (None
while unknown), `downloaded_bytes`, the server's `etag` and `last_modified`, `error`,
`created_at` and `updated_at` (Unix seconds), its `chunks`, and the results of `verify`:
`actual_size`, `verified_size`, `sha256`, `expected_sha256`, `verified_at` and
`verification_error`.

A `Chunk` is a byte range of one download, half-open: `start_byte` is in it,
`end_byte` is not. It has `id` (1, 2, ... within its download), `downloaded_bytes`,
`status`, `retries`, `error`, `temp_path` (its file), and `checksum`, `etag` and
`last_modified`, which nothing fills yet.

Both have eight states: `pending`, `downloading`, `completed`, `verifying`,
`verified`, `paused`, `cancelled` and `failed`.

- A download is `verified` only by `verify` (section 6.4). Nothing sets `verifying`,
  for a download or a chunk, and no chunk becomes `verified`.
- `Download.can_transition_to` and `Chunk.can_transition_to` list the changes of state
  each allows, and `transition` checks them. The downloader and the service set the
  state directly and do not call them; the commands are checked by the table below.

### The commands on a download

`DOWNLOAD_COMMANDS` is the one table of the changes a user's command
(`DownloadCommand`) allows:

| Command | Accepts a download that is | Puts it in |
|---------|----------------------------|------------|
| `pause` | pending, downloading | paused |
| `resume` | paused | downloading |
| `cancel` | pending, downloading, paused | cancelled |
| `retry` | failed, cancelled | pending |

The service's handlers of these commands and of their `--all` forms check it
(`Download.allows`). A command given a download in another state is refused with a
400 naming the state (`Download.refusal`: `Cannot pause download 2 in completed
state`), and changes nothing: not the state, not its error text, not a running task.
An unknown id is a 404. `--all` takes what it always has: `pause --all` the
downloading ones, `resume --all` the paused ones, `retry --all` the failed and
cancelled ones. `verify` and `verify --all` keep their own rule (section 6.4).

### DownloadConfig

`DownloadConfig` holds the settings of `config.toml`, with their defaults, and checks
them (`validate`). [README.md](README.md#configuration) lists them and what each does.
Of them, `max_concurrent_files`, `min_file_size` and `max_redirects` are read and
checked but not applied (section 14).

## 5. The downloader (`downloader.py`)

`DownloadManager` downloads one file at a time per call, on the caller's asyncio loop,
with aiohttp. The service makes one for its lifetime.

### 5.1 One stream or chunks

`DownloadManager.download(download, config, site, owns_partial_file)`:

1. refuses a URL that is not HTTP or HTTPS, and creates the destination's folder;
2. refuses a destination that is a folder (`IsADirectoryError`, `Destination is a
   folder, not a file`), and one that holds a non-empty file, unless the download has
   a validator (ETag or Last-Modified) to resume it with: `FileExistsError`, `File
   already exists and cannot be safely resumed`. A file the caller says is the
   download's own (`owns_partial_file`, a retry's or a resume's, section 6.3) is not
   refused: with no
   validator it is written over from byte 0 only once the server answers 200 (chunks:
   once they are assembled), so a link that no longer serves leaves it as it was (#69);
3. with `max_concurrent_chunks` above 1, downloads in chunks
   (`download_parallel`); else in one stream. The service sets it from
   `max_concurrent_chunks_per_file` (4), so its downloads take the chunk path.

Either way, with a database, the download's record is written `downloading` before
its first request, so `list` and `info` show it running (#89).

`download_parallel` asks for the first byte (`Range: bytes=0-0`, the probe). When the
answer cannot be used for chunks (a 200 to the range request, a 416 for an empty file,
a compressed answer, a body of the wrong length), the file downloads in one stream
from the start. Otherwise it:

1. reads the file's size, ETag and Last-Modified with a HEAD request, or, when HEAD
   is refused (403, 404, 405, 501) or gives no size, a one-byte GET. Some servers
   refuse HEAD alone: an S3 presigned GET URL answers it 403, as its signature names
   the method. A file that is truly gone fails at that GET (#115);
2. plans the chunks: `chunk_size` (4 MiB) each, the last one shorter
   (`_plan_chunks`);
3. records the plan in the database, each chunk's file
   `chunk_<start>_<end>.tmp` in the download's chunk folder (section 10.2);
4. downloads the chunks, at most `max_concurrent_chunks_per_file` of this file at
   once, each with its own retries (section 5.4);
5. assembles them: reads each chunk's file in order into
   `<destination>.forgedl-staging`, checks each one's size and the total, and renames
   the staging file onto the destination; then removes the chunk folder.

A chunk that fails for good fails the download; when several fail, a permanent error
is reported before a temporary one. The chunk files are kept when a download fails or
is paused, so it can go on from them, until its record is deleted (section 10.2).

The one stream (`_download_with_session`) writes straight to the destination, 64 KiB
at a time. Before its first byte it writes the record with the size and validators
the answer gave, as a pause writes them, since its bytes are written only when it
stops: a crash left it with no total, which `list` showed as its bytes, as if
complete (#103). It checks the length against the expected size at the end, and applies
`bandwidth_limit` when it is set; a download in chunks is not limited. Once complete,
its downloaded bytes are the file's size, and so is its total when the server gave
none (a compressed or a chunked answer); it writes them to the database, as the
assembly of chunks does, before the service records the download completed (#40).
When an attempt fails, the file it left is the download's own: with no validator to
resume it, the next attempt starts it over, on the chunk path's fallback as on the
one-stream path.

Every request, the probe and the HEAD included, waits for a place among
`max_http_requests` (8) requests at once, all downloads together (one
`asyncio.Semaphore`, made at the first download; a different limit needs a restart).
Redirects are followed, up to aiohttp's own limit.

### 5.2 Content encoding

Every request of a download sends `Accept-Encoding: identity`: the HEAD size request
and its GET fallback, the one-byte range probe, every chunk and the one-stream GET. A
server that compresses its answers (raw.githubusercontent.com gzips unless asked for
identity) would otherwise report the compressed size and a weak ETag, and serve byte
ranges of the compressed stream instead of the file.

- The one-stream GET takes its expected size, ETag and Last-Modified only from an
  identity answer. A compressed answer (a server or proxy that compresses anyway)
  leaves the size unknown while it arrives and keeps no validator, so an interrupted
  stream starts over rather than resuming; once complete, its total is the size it
  decompressed to (#40).
- A weak ETag (`W/...`) is never sent in `If-Range`, since it never matches there;
  Last-Modified stands in when known, else no `If-Range` is sent.

### 5.3 Ranges

- The probe (`Range: bytes=0-0`) decides between chunks and one stream. A 200, a
  `Content-Encoding` other than identity, or a body of the wrong length means one
  stream; a 206 with no `Content-Range`, or a wrong one, is a protocol error; another
  status is an error, retried when temporary. A 416 means one stream too: a file with
  no first byte is empty, and a server that takes ranges answers so for it
  (`Content-Range: bytes */0`, RFC 9110) (#89).
- A chunk's answer must be a 206 whose `Content-Range` starts and ends where the
  request asked, and whose body has that length.
- A one-stream resume sends `Range: bytes=<size on disk>-` with `If-Range`; a 206 must
  start there and keep the file's total, ETag and Last-Modified, and a 200 starts the
  file over.

### 5.4 Errors and retries

- HTTP 429, 500, 502, 503 and 504 are temporary, and retried; any other status that is
  not expected is permanent. A connection error and a timeout (`timeout`, for the
  connection and for each read) are retried. A server certificate that fails
  verification (self-signed, expired, another host's, an unknown CA's) is not: no
  retry passes it, so the download, or its chunk, fails at once (`no_retry_passes`).
- A download retries `retry_attempts` (3) times, waiting 1 second, then
  `retry_backoff_base` (1.5) times longer each time, up to `retry_backoff_max` (30).
- A chunk retries on its own, with the same waits. An attempt that kept new bytes does
  not count against `retry_attempts`, so a link that drops every few hundred kilobytes
  still finishes a chunk; one that brings nothing new gives up after `retry_attempts`
  retries. A short chunk body with no connection error is a dropped transfer too, and
  is retried; a longer one than asked for is the server's error.
- A connection that cannot be made: its text (a download's `error`, shown by
  `forgedl info`) names the host, the port and the cause, as
  `Cannot connect to host 127.0.0.1:1: Connection refused` (`describe_failure`).
  aiohttp's own text names its TLS setting (`ssl:default`) even for a plain http URL,
  so it is not passed through; a TLS failure keeps it. A cause with no text is named,
  never left blank. asyncio raises a `ConnectionResetError` with no errno and no text
  when the server closes an https connection in its TLS handshake, as one that speaks
  only plain HTTP may; its cause reads `Connection closed in the TLS handshake (is it
  an HTTPS server?)`.
- The failures a download expects are `EXPECTED_FAILURES`: `DownloadError`, aiohttp's
  errors, a timeout, `OSError` and `ValueError`. Any failure ends the download as
  failed, with its text in `error`; it never ends the caller. A cancellation (a pause,
  a cancel, the service's stop) leaves its copy of the download paused; the service's
  task then records the state the command gave it (section 6.3).

### 5.5 Resuming a download

`download_parallel` given a download that has chunks in the database first moves its
chunk files out of the old home chunk folder, when a pause left them there (section
10.2). It then reads the server's size, ETag and Last-Modified again, and reuses the
chunks only when:

- the size is the one recorded, and
- the ETag is the one recorded, or, when neither has an ETag, the Last-Modified is, and
- a new plan for that size has the same chunks.

Then a completed chunk whose file has its full size is kept; every other chunk is
downloaded again, after the bytes its file kept (below). Such a chunk counts the bytes
it keeps from then on, in its record and in the download's reports, not only once it
starts again: the resume's first report holds every kept byte, so none arrives as new
bytes (a speed many times the real one, section 7.3), and a chunk that waits for a
place among `max_concurrent_chunks_per_file` is not left out of `list` and `info`
(#89). When the chunks cannot be reused, the plan and its files are dropped and the
download starts over, with a new probe.

A chunk's file holds its first bytes, in order. A retry after a dropped connection,
and a resume after a pause, keep those bytes and ask only for the rest
(`Range: bytes=<start + kept>-<end>`), appending to the file:

- Only when an `If-Range` validator (a strong ETag, else Last-Modified) guards the
  request: a changed file then answers 200 and the download fails instead of mixing
  two versions. With no validator a chunk starts over from its first byte.
- A file that is not shorter than its chunk, a completed chunk whose file is wrong,
  and any file left in the chunk folder when a new chunk plan is made start over from
  the chunk's first byte.

### 5.6 Progress reports

The downloader reports through `ProgressTracker` to the `ProgressCallbacks` it was
given; the service's callbacks feed its telemetry and event stream (section 7).

- A chunk reports when it starts, after every 64 KiB it writes, and when it completes,
  fails or is paused (`on_chunk_progress`).
- A download in chunks reports its own bytes, the sum of the bytes its chunks hold,
  as each chunk starts and after every 64 KiB a chunk writes, right after that chunk's
  own report, so its bytes always equal its chunks' (#42); the one stream reports
  after every 64 KiB (`on_download_progress`). Each report carries a speed smoothed
  over the download's recent reports (`SpeedCalculator`); the service measures its
  own (section 7.3).
- A download's end is reported once: `on_download_complete` or `on_download_error`.

`download_many` downloads several files at once, at most `max_concurrent_files`; the
service does not use it.

## 6. The service (`src/forgedl/service/`)

### 6.1 Its process

`python -m forgedl.service` (`service/__main__.py`):

1. sends its warnings and errors to standard error (section 11.6);
2. resolves its socket's path (section 11.4); when no path can be used it logs why and
   exits 1;
3. takes the service's lock, `forgedl-service.lock` in the runtime folder (`flock`);
   when another service holds it, it logs `Another instance is already running,
   exiting` and exits with code 3 (`ALREADY_RUNNING_EXIT_CODE`), and the launcher
   waits for that service (section 11.1);
4. opens its log file, and writes its pid to `forgedl.pid`;
5. sets up: connects the database, takes the database's exclusive lock, marks every
   download that was downloading or verifying (and its chunks) as paused, with the
   bytes its files hold (section 10.1), reads `config.toml`, and makes its
   `DownloadManager` (`DownloadService.initialize`);
6. listens on the socket (`IPCServer`) until SIGTERM, SIGINT or a `SHUTDOWN` request;
7. stops: waits for the running downloads to finish, up to the `SHUTDOWN` request's
   `timeout` (5 seconds when it gives none, and on a signal: `SHUTDOWN_TIMEOUT`), then
   cancels the rest, which leaves them paused; closes the event stream, once each
   subscriber's writer has sent what is queued for it, the `paused` records among
   it, or after 0.5 s (`EventStream.CLOSE_WAIT`, #90); stops
   listening; and removes the socket and pid files (`DownloadService.shutdown`). To
   stop listening (`IPCServer.close`) it removes the socket's file first, so no client
   connects from then on, takes the connections already waiting, then closes the
   server and waits up to 1 s for every connection to close: asyncio makes a
   connection's transport a turn of the loop after accepting it, and one made after
   the close was left half made, which on Python 3.13 printed a `TypeError` from
   `Server._wakeup` in `service.log` (#69). The
   first request or signal sets the wait's deadline (`Shutdown`, `StopDeadline`); a
   later one can bring it closer, never put it off, so a `service stop -t 0` sent
   while a `service stop -t 30` waits stops the service at once. While it waits it
   still answers: `HEALTH` says `running: false`, `stopping: true` and `stop_in`, the
   seconds left until it pauses the rest, and `service status` says `STOPPING`; the
   event stream sends `stopping` when the wait begins, and a snapshot in it says
   `stopping: true`, so the app's header says `STOPPING` too (#104). It
   starts no download then: the wait is for the downloads running when it began, so
   `ADD_DOWNLOAD`, `RESUME_DOWNLOAD`, `RETRY_DOWNLOAD`, `BULK_RESUME_DOWNLOADS` and
   `BULK_RETRY_DOWNLOADS` are refused (503, `DownloadService._stopping`). One started
   in the wait ran on until the service exited under it, and its record was left
   downloading (#69).

A start that fails logs its error and traceback, removes the socket and pid files and
exits 1 (section 11.5).

### 6.2 Its requests

The service answers one request per frame (section 7.1). The request's `method`,
lower-cased, names the `ServiceHandler` method that answers it, which hands it to
`DownloadService`:

| Method | What it does | Sent by |
|--------|--------------|---------|
| `HEALTH` | Running, or stopping and the seconds its stop still waits; pid, lock held, how many downloads run | `service status` |
| `LIST_DOWNLOADS` | Every download record, or those of some states; a running download's with its live numbers, another in chunks with the sum of its chunks' bytes, as the event stream's snapshot | `list`, `flush --all`, the app's `list` and `flush` |
| `GET_DOWNLOAD` | One download record, its numbers as `LIST_DOWNLOADS` gives them | `info`, the app's `info` |
| `ADD_DOWNLOAD` | Record a download and start it; an optional `site` (section 8, "The browser extension") | `download`, the app's `download`, the browser extension's helper |
| `PAUSE_DOWNLOAD`, `RESUME_DOWNLOAD`, `CANCEL_DOWNLOAD`, `RETRY_DOWNLOAD` | The commands of section 4; `RESUME_DOWNLOAD` and `RETRY_DOWNLOAD` take an optional `site` | `pause`, `resume`, `cancel`, `retry`, and the app's; the helper |
| `VERIFY_DOWNLOAD` | Verify one download's file (section 6.4) | `verify`, the app's `verify` |
| `BULK_PAUSE_DOWNLOADS`, `BULK_RESUME_DOWNLOADS`, `BULK_RETRY_DOWNLOADS`, `BULK_VERIFY_DOWNLOADS` | The `--all` forms | `pause --all`, `resume --all`, `retry --all`, `verify --all` |
| `GET_HISTORY` | The records of some states (by default completed, failed, cancelled) | `flush` without `--all` |
| `DELETE_HISTORY` | Delete records by id, and their chunk files (section 10.2); a running or queued download among them is cancelled first, and the records go once its task has ended (section 6.3); publishes `removed` | `flush` |
| `GET_PROGRESS` | One download's numbers from its record | nothing |
| `GET_CONFIG`, `SET_CONFIG` | Read the settings; check and save new ones, and apply `progress_interval_ms` at once. In a running service `SET_CONFIG` fails after saving, before it applies anything (see [DEVELOPMENT_STATUS.md](DEVELOPMENT_STATUS.md)) | nothing |
| `SHUTDOWN` | Stop the service (section 6.1); `timeout`, seconds (0 or more), bounds its wait for running downloads | `service stop`, `service restart` |
| `SUBSCRIBE` | Subscribe the connection to the event stream (section 7) | the app, `download --watch` |

A reply carries `result`, or `error` as `{"code": ..., "message": ...}`: 400 for a
request it refuses (a missing parameter, a state the command does not accept, a bad
checksum), 404 for an unknown download or method, 409 for a retry whose destination
cannot be resumed and for a destination another download holds (section 6.3), 500
for the service's own failure, 503 for a request that would start a download while a
stop waits (section 6.1) and for a delete whose cancelled download did not stop in
time (section 6.3). A handler that raises is
answered with a 500 and its error is logged; the service goes on serving. A handler
that is a coroutine (`DELETE_HISTORY`, which waits for tasks to end) is awaited, and
the other connections are served meanwhile.

### 6.3 The downloads' tasks

`ADD_DOWNLOAD` records the download as pending, gives it the next id (one more than
the highest), and starts it at once as an asyncio task of the service's loop
(`download_tasks`); it publishes `added` and replies with the id and the destination
it recorded (`output_path`). Every download it is given runs at once: no limit applies
to how many (section 14). A destination that names a folder that exists is recorded
as the URL's file name in that folder, so `-o ~/Downloads` saves in it (#54), and a
request with no destination as the URL's file name; it was recorded as `.`, the
service's folder, and failed at once (#53). That name is never itself read as a
folder to save in, so its path's parent is always the service's folder (#84).

A download that is pending, downloading, verifying or paused may still write its file,
so it holds its destination (`database.HOLDING_STATUSES`) and no other download is
given it (#41). The downloader's own check (section 5.1) runs when a download starts,
before either of two such downloads has written, and the one that ended last replaced
the other's file while both were recorded completed. `ADD_DOWNLOAD` compares the
destination with every held one (`held_destinations`), each as
`utils.destination_key` gives it (`~` expanded, made absolute against the service's
folder, links followed), so `same.bin`, `./same.bin` and its absolute path are one. A
destination the request names as a file is refused (409, `PATH is already the
destination of download 3 (pending)`). One taken from the URL's file name (no
destination, or a folder) gets the first numbered name that is neither held nor a
file (`utils.unique_path`: `setup (1).bin`, `a (1).tar.gz`), and the reply's `note`
says so, which `download` and the app print. Requests are handled one at a time on
the service's loop, so nothing takes the destination between the look and the
record. A download that ended holds nothing: its file, if there, is in the way as
section 5.1 says.

- `pause` cancels the download's task and records it as paused; `cancel` does the same
  and records it as cancelled, with the error `Cancelled by user`.
- `resume` and `retry` start a new task for the download; `retry` first sets it back to
  pending, with no verification result (section 6.4), and refuses (409) a destination
  that holds a non-empty file it cannot resume (no ETag or Last-Modified), unless that
  is the download's own partial file, its size the record's `downloaded_bytes`: that
  one the download starts over, as with no file there (`_unresumable_file`, #69). The
  retry leaves the file to the downloader (`owns_partial_file`, section 5.1), which
  writes over it only once the server sends the file: a retry whose link no longer
  serves fails and leaves the file, as it does with a validator. `retry --all` skips
  what `retry` refuses. `resume` and `resume --all` tell the downloader the same of a
  paused download's own partial file, as a pause in one stream leaves it, so it starts
  over too; any other file they leave to the downloader, which refuses it. Both refuse
  (409) a destination another download holds, and their `--all` forms skip such a
  download, naming the other (#41).
- A task that ends records the download as completed (with the bytes and total the
  downloader wrote, section 5.1) or failed (with its error), from the downloader's
  report, then publishes `completed` or `error`.
- A task that is cancelled ends after the command that cancelled it, and records the
  bytes it holds with the state the command gave the download: cancelled, with its
  error, after a `cancel`, then publishes `cancelled`; paused after a `pause` or the
  service's stop, then publishes `paused` (#38).
- Every task runs one coroutine, `_run_download`, whichever command started it. A task
  that a newer one has replaced in `download_tasks` (a `retry` given while it was
  still ending) records nothing when it ends.
- A task leaves `download_tasks` when it ends, unless a newer one has replaced it. One
  cancelled before it first ran, as a `cancel` or `pause` handled in the same turn of
  the loop as the `retry` or `resume` that started it (two requests in one write),
  never enters `_run_download`; its done callback (`_forget_task`) drops it, so it is
  not counted as active nor skipped by `--all` as `already active` (#69).
- `DELETE_HISTORY` (`flush`) stops a download before it deletes its record
  (`_stop_tasks`). Each download among the ids that has a task is cancelled, as
  `cancel` does when its state allows it (its task is cancelled only otherwise), and
  the request waits until every such task has ended, one started meanwhile (a `retry`)
  too, then deletes the records and their chunk files. A record deleted under its
  task was gone at the task's next write: the download failed then, the service
  counted it active until it did, and no command could reach it (#50). When a task
  has not ended within `DELETE_STOP_TIMEOUT` (10 s, inside a client's 30 s wait), no
  record is deleted, and the reply is an error (503) naming the download.

The destination is used as the client sent it. The API sends an absolute path, and the
CLI and the app send their own folder when no `-o` is given (section 8), so the record
holds an absolute path (#37); a relative path, or no destination, from another client
is resolved against the service's own working folder, the folder it was started from.

### 6.4 Verification

`VERIFY_DOWNLOAD` refuses a download that is pending, downloading, paused or verifying
(400), and an expected SHA-256 that is not 64 hexadecimal characters. A paused one's
bytes are in its chunk files, not at its destination: it was failed as `Destination
file does not exist`, and resume then refused it (#69). It checks a failed download's
file, which may be whole, but refuses one whose `error` starts with the downloader's
`DESTINATION_TAKEN` (`File already exists and cannot be safely resumed`), with 409 and
that error, and records nothing (`_wrote_no_file`, #76). The downloader fails so
before its first request when a file it may not write over is at the destination: a
file the download did not write, as another download's or one put there by hand. Taken
as the download's own, that file made it verified with the file's size and SHA-256
(its `total_bytes` unknown, no size check caught it), and retry then refused it as
verified. Otherwise it checks the destination file at once, on the service's loop:

1. the file exists and is a regular file (anything else, as a folder refused as the
   destination, fails as `Destination is not a file: PATH`, before any read, with no
   `actual_size` in the answer), can be read and is not empty, unless the size the
   file must have (step 3's) is 0, as a 200 with `Content-Length: 0` records: that
   empty file is the download's and goes through the steps below (#77);
2. its SHA-256 (read 8 KiB at a time);
3. that its size is the download's `total_bytes`, or when that is unknown the
   `actual_size` its last passing verify recorded: another fails with
   `size_mismatch` in the answer (#35, #36);
4. when an expected SHA-256 is given (and recorded), that it matches
   (`checksum_mismatch`); the record keeps it, even when the check fails, so a later
   request with none checks against it until another is given (#59); when the
   record holds none, that it is the `sha256` its last passing verify recorded, if
   any (`sha256_changed`, with that one as `stored_sha256`) (#36).

Steps 3 and 4 are one function, `_integrity_failure`, that both verify requests use.
A file that passes makes the download verified, with its size, SHA-256 and time; one
that fails makes it failed, with `verification_error`, and keeps its original `error`.
Either is published (`verified` or `error`). A failure writes no size or SHA-256 of
the file into the record: `actual_size` and `sha256` stay the last pass's, the
reference of the next verify, and `downloaded_bytes` never exceeds `total_bytes`
(#35). A verify that passes is written unless it changes no verification value, and
a verify that changes one sets the record's `updated_at` (#69). The pass's own time
is no such change: a repeat pass that finds the file as the last pass recorded it
keeps that pass's `verified_at` and `updated_at`, and writes nothing
(`_persist_verification`, #69). The CLI exits 1 on
any failed verification. A retry, which downloads the file again,
clears `verification_error`, `verified_at`, `sha256` and `actual_size`
(`_clear_verification`), so the new file shows as not verified and is not compared
with the old one's SHA-256 or size; it keeps `expected_sha256` (#69).

`BULK_VERIFY_DOWNLOADS` checks every completed, verified, failed and cancelled
download's file the same way and reports one result for each, its flag and `error`
saying why one failed, and a summary (`size_mismatches` among its counts). A pass and
every failure (a missing, inaccessible, empty or unreadable file, a destination that
is not a file, a failed size or SHA-256 check) are written as verify writes them: a
pass clears an earlier `verification_error`, and a failure goes through the same
`_record_verify_failure` as verify's, with verify's reason (#65). A failed or
cancelled download with no file of its own at its destination (nothing there, as for a 404 or one cancelled before it wrote a
file; a folder; an empty file, as a server that closes before the first byte leaves,
when the download's size is not 0; whatever is there, when it failed as
`DESTINATION_TAKEN`, #76) has nothing to check: it is reported `status: skipped` with a `reason`, counted in
`skipped` and left as it was. One a verify failed is checked, not skipped, when it had
a file of its own: a verify passed it (`verified_at`), or its transfer completed (no
`error`, which a failed transfer always sets) (#65).
The CLI exits 1 when any failed; a skipped one is no failure.

A failed verify replaces an earlier pass (#65). `verified_at`, `sha256` and
`actual_size` stay the last pass's after a failure, as the next verify's reference,
but the CLI's `list` and `info` read `verification_error` first: `list` shows `✗`,
never `✓`, and `info` `Status: FAILED` with the reason, the kept `expected_sha256`
and the last pass's time as `Last passed`, never `VERIFIED` and never that pass's
SHA-256 and size as the file's. `Verification: Not performed` is only for a download
with neither a `verification_error` nor a `verified_at`. The app's `info` shows the
same.

### 6.5 The database's locks

The service guards its database work with `forgedl-db.lock` in the runtime folder
(`flock`), so that another process writing the database would wait for it (none does
today: the front ends go through the service):

- the handlers' list and lifecycle writes and the verification's take it shared
  (`_with_shared_lock`);
- the start's recovery and the stop's wait take it exclusive.

Each waits up to 30 seconds, except the stop's, which counts in the stop's own
timeout. The database runs in WAL mode, so readers do not hold up its writer.

## 7. IPC and the event stream

The background service listens on one Unix socket, the IPC socket (`forgedl.sock`,
section 11.4). It carries requests and their replies, and, to a connection that
subscribes, the service's event stream.

### 7.1 Frames and connections

- **`framing.py`** - the one frame format of the socket: a 4-byte big-endian payload
  length, a 4-byte little-endian message type, then a JSON payload (UTF-8). It encodes
  frames and reads them whole (read-exact with a timeout), for the IPC server and
  client and the event stream. A request may be up to 1 MiB. A frame cut short is an
  error that ends the connection, never a reader left out of step.
- **`ipc.py`** - the message types (REQUEST=1, RESPONSE=2, EVENT=3), `IPCProtocol` and
  the asyncio `IPCServer`. A request is `{"id": ..., "method": ..., "params": {...}}`
  and its reply `{"id": ..., "result": ..., "error": ...}`. A connection that has not
  subscribed is closed after 5 s without a request; a subscribed one stays open while
  the client keeps it.

### 7.2 The events (`events.py`)

The event stream's typed events are defined once and used by the service's encoder
and every client's decoder. Each event is one EVENT frame:

```json
{"v": 1, "seq": 12, "type": "progress", "data": {...}}
```

- `v` is the stream's version, `STREAM_VERSION`: one integer, today 1, raised only by
  a breaking change to an event's shape.
- `seq` numbers the connection's events: the snapshot carries one, and every event
  after it carries the next.
- `type` is one of `EventType`, and `data` is that type's body:

| Type | Sent when | Its `data` |
|------|-----------|------------|
| `snapshot` | First, on every `SUBSCRIBE` | Every download, each with its chunks, and `stopping`, whether a stop waits (`Snapshot`) |
| `added` | A download is added | The download's whole record after the change (`DownloadChanged`) |
| `paused` | A download is paused | The same |
| `resumed` | A download is resumed or retried | The same |
| `completed` | A download completes | The same |
| `error` | A download fails, or a verification fails | The same |
| `cancelled` | A download is cancelled | The same |
| `verified` | A verification passes | The same |
| `progress` | A running download changed, at most once an interval | Its bytes, `progress` (a percentage), speed and status; `chunks`, each chunk that changed since its last update, whole (id, byte range, bytes done, status, retries, error); and `sampled_at`, when the service took these numbers, in seconds on its monotonic clock (`Progress`) |
| `removed` | Records are deleted (`flush`) | The ids of the deleted downloads (`Removed`) |
| `stopping` | A stop begins: the service waits for its running downloads and starts no download (section 6.1) | Nothing (`Stopping`) |

A download's record (`DownloadState`) is its id, URL, destination, status, bytes,
total, percentage, speed, error, times and chunks. A client derives a chunk's speed
from two `progress` updates that carry it; the service computes none.

`EventDecoder` skips what it cannot read (an unknown type, another version, a
malformed body), counts every skip by kind (`skipped`) and logs each kind once, as a
warning; it never raises. `StreamState` folds a subscriber's events into its downloads
and checks the numbers: a skipped `seq` means an event was lost, and so does a
malformed event (the change it carried is missing), so the client counts them
(`lost`), logs a warning, stops applying events and subscribes again for a fresh
snapshot. An unknown type is skipped and takes its number, as the stream allows: it
is not a gap.

### 7.3 The service's side

- **`stream.py`** - `EventStream`: a client sends `SUBSCRIBE` and gets a snapshot, then
  every event the service publishes, numbered per connection. Each subscriber has a
  bounded queue (1000 events) and its own writer task, so one that does not read holds
  up no one; when its queue is full an event is dropped but its number is used, and
  the client sees the gap. Every dropped event is counted (`EventStream.dropped`); a
  warning says when a subscriber starts to lose events, and another how many it lost
  once it resyncs or goes, so a client that stopped reading does not write one warning
  per event. Subscribing again on the same connection empties the queue and sends a
  fresh snapshot first.
- **`telemetry.py`** - `TelemetryCollector`, the live numbers of the running
  downloads from the progress callbacks. It feeds the stream: the service builds its
  `progress` updates from it and lays it over the database's records in a snapshot,
  and in the `LIST_DOWNLOADS` and `GET_DOWNLOAD` replies (the bytes, the total and
  the percentage, and each chunk's bytes), since a download in one stream writes its
  record only when it ends (#40) and a chunk only when it ends (#42).
  - A download's speed is the bytes it gained over its last second of reports
    (`SPEED_WINDOW`), over at least 0.1 s (`SPEED_MIN_SPAN`): a download in chunks
    reports after each block any of its chunks writes, often several within a
    millisecond, so the rate between two reports means nothing. Its first report has
    no speed; its first bytes after a chunk's start do. Bytes that fall (a chunk that
    starts its file over) start the measurement again, and a download that stops
    has none; nor has one that has reported nothing for `SPEED_WINDOW`, as when its
    server holds the connection and sends nothing (#90). One whose reports come
    further apart, as bytes a server sends in bursts seconds apart, keeps its speed
    until it has reported nothing for `SPEED_STALL_FACTOR` (2) times the longest wait
    between the reports its speed spans, rather than showing none between bursts.
    A stall is no such wait: a download that had a speed over two reports or more,
    and lost it after reporting nothing for that long, has stalled
    (`TelemetryCollector._stalled`), and its next report starts the measurement
    again, as its first does. So the stall's seconds are not in the speed of the
    bytes after it, which read far too low for a second, and a stream that stalls
    again within a second of a stall ending has no speed a second after its last
    bytes, where it kept a speed for twice the first stall (#103). A wait after a
    single report, as after a server's first burst, is still a wait between bursts.
    So is a wait that comes again (`TelemetryCollector._bursts`): a burst shorter
    than `SPEED_WINDOW` that a wait came before, followed by a wait at most
    `SPEED_STALL_FACTOR` times that long, is one of bursts, so bytes that come
    128 KiB every 2 s, read in two reports, keep their speed between bursts from
    the third, where each lost it a second on (#103). The first wait could be a
    stall, and a stream of a second or more before a wait is no burst.
- **`coalescer.py`** - `ProgressCoalescer`: a running download reports every 64 KiB a
  chunk writes, far more often than a client can use. The progress callbacks mark
  which downloads and which of their chunks changed; once an interval the coalescer
  sends one `progress` update per download that changed, built from the telemetry as
  it is then, with the chunks that changed in it.
  - The interval is the config's `progress_interval_ms`: 100 ms (10 updates a second)
    by default, 100 to 200 accepted; another value is refused with a message (by
    `SET_CONFIG`, and at start in the service log).
  - A change after a quiet interval goes out at once; those within the interval after
    it go out together at its end, so a change reaches a client within one interval.
    Each download sends at most one update an interval.
  - Nothing changes, nothing is sent: no timer runs while no change waits.
  - A download whose last update had a speed gets one more once it has been quiet
    for `SPEED_WINDOW` (`quiet`), and another each `quiet` after while the telemetry
    still gives it a speed; once it gives none, that update has no speed: a stall
    sends no report, so a client kept the last speed for as long as the stall lasted
    (#90).
  - An event that carries a download's whole record (`completed`, `paused`, `removed`
    ...) drops its waiting changes, which the record holds, so no update follows it
    with older numbers.
  - A download in chunks reports its own bytes with each change of its chunks' bytes,
    so each update's bytes are the sum of its chunks' (#42); until its first report,
    its updates carry the numbers of its database record.
- **`download_handler.py`** - `DownloadService` publishes a download's whole record
  after the database holds the change, so a snapshot taken after an event always holds
  it.

### 7.4 The clients

- **`client.py`** - `IPCClient`, the synchronous client of the IPC socket, the CLI's.
  One reader thread reads every frame: a reply goes to the request with its `id`, an
  event to a queue (`read_event`). Requests may come from several threads; when the
  service closes the connection, waiting requests fail at once. Its users:
  - the client API's `EventStream` (section 8), the connection of `download --watch`
    (`cli.WatchProgressHandler`);
  - `ServiceLifecycle.send_ipc_request` and `send_shutdown`, which the client API's
    requests from the CLI go through.

  `client.py` is also the one place a synchronous client opens a Unix socket
  (`open_unix_socket`, and `socket_accepts` for the lifecycle's is-it-running check).

  A frame the reader cannot hand on (not JSON, or of a type it does not know) is
  dropped, counted (`IPCClient.dropped`) and logged as a warning, and the next frame is
  read; a dropped event leaves a gap in the numbers, so the stream's reader asks for a
  fresh snapshot at the next event. The async client does the same.
- **`async_client.py`** - `AsyncIPCClient`, the same client on an asyncio loop: the
  same frames, requests, replies and events, read and written with asyncio streams
  (`asyncio.open_unix_connection`). Each connection has one reader task: a reply
  resolves the future of the request with its `id`, an event goes to the connection's
  queue. When the service closes the connection, waiting requests fail at once, and
  `read_event` returns the events that came before, then None. It starts no thread and
  runs nothing in an executor. Its user is the client API's `AsyncEventStream` (section
  8), the interactive app's connection.

## 8. The client API (`src/forgedl/api.py`)

The CLI and the interactive app reach the service only through `forgedl.api`. It
imports no Rich, Typer or prompt_toolkit; what to print is the front end's.

- **`ServiceAPI`** - every request, with typed parameters and a typed result: `add`,
  `list_downloads`, `history`, `info`, `pause`, `resume`, `cancel`, `retry`, `verify`,
  their `--all` forms (`pause_all`, `resume_all`, `retry_all`, `verify_all`),
  `flushable` and `delete` (flush), and `health`. It sends through a transport; the
  CLI's sends each request on a connection of its own (`send_ipc_request`).
- **`EventStream`** - a connection subscribed to the event stream (section 7):
  `download --watch` reads it, and subscribes again after a gap.
- **The async forms** - `AsyncServiceAPI` has each request of `ServiceAPI` as a
  coroutine, with the same parameters, result and errors, and `AsyncEventStream` is
  `EventStream` on an asyncio loop (`service/async_client.py`). The interactive app
  uses them on prompt_toolkit's loop: its producer reads the stream and its commands
  send on the subscribed connection (`AsyncEventStream.send`). Each request is defined
  once (`_Call`: its method, parameters and how its result is read) and sent by both
  forms, so the CLI's synchronous path and the app's async one ask the same and read
  the answer alike.
- **The service** - `ensure_service` (the app, and `download`), `start_service`,
  `stop_service`, `is_running` and `service_status` (the `service` commands), and
  `client_version`, the installed version (`forgedl --version`, `service status`).
- **Errors** - an operation that does not succeed raises a `ServiceError`, whose text
  is the message to show: `ServiceNotRunning`, `ServiceStartFailed`, `RequestFailed`
  (no reply came), `ServiceRefused` (the service's own error, with its `code`),
  `DownloadNotFound`, `UnexpectedReply`, `ShutdownFailed` and `StopTimeout`.

`cli.py` parses arguments, calls the API and prints. The helpers the CLI, the app and
the service share (`get_database_path`, `get_next_download_id`, `filename_from_url`,
`read_url_file`, and `format_time` for the times that `info` and `verify` show) are in
`utils.py`, so the service imports nothing from `cli.py` and loads no Typer.
`filename_from_url` gives one name in a folder: it splits the URL's path before it
percent-decodes the last part, then keeps only what follows a `/` or `\` in it
(`safe_filename`, which the browser hand-over's `safe_name` uses too), drops control
characters, turns a leading `~` into `_` and falls back to `download.bin`, so an
encoded slash (`%2F`) never names a file outside its folder or at an absolute path
(#84). The CLI and the app put a file name, a URL, a path, a status, an error text
or a typed argument into Rich markup through `markup.escape`, so a `[hd]` in it is
kept and a backslash at its end prints once (#17, #44, #58, #48). Where a closing
tag follows the value, as in the app's download row, the backslashes at its end are
doubled too, so the tag stays a tag (`_styled` in `interactive/app.py`):
`rich.markup.escape` alone doubles none on Rich 13.0 and only a single one later.
Brackets meant as text, as around the status in the app's `list`, are escaped (#48). The hint after `download` prints with Rich's highlighter
off: it reads the text from the first `<` to the last `>` as one tag, and bolded
parts of each `<ID>` (#59).

`flush` and the `--all` forms ask before they send what acts, unless given `--yes`
(`_ask_first`, `typer.confirm` with no as the default): only a yes goes on. With no
terminal to ask in (`_can_ask`: standard input is not a TTY) they ask nothing, send
nothing more and exit 1. The `--all` forms print their one-line description and fetch
nothing to ask; `flush` lists the records it fetched to delete (#50).

A destination is the client's: `add` expands a leading `~` or `~user` to that home
folder with `os.path.expanduser`, which leaves a `~name` that names no user as written,
as the shell does (`Path.expanduser` raises on it), resolves a relative path against
the folder the client runs in and sends it absolute, since the service runs in a
folder of its own (section 6.3). `download` without `--output`, in the CLI or the app,
sends that folder, as `-o .` would: the service saves under the URL's file name in it,
and never reads that name as a folder to save in. The CLI sent the name as the
destination, so with a folder of that name there the file was saved inside it (#77).
A relative path from a folder deleted under the client names nothing (`os.getcwd`
fails): `api.absolute_path` raises `FolderGone`, a `ServiceError` that says so, and
`add` sends nothing; the CLI's `download` checks it before it starts the service
(#90), and the app's `download` before it sends any of its URLs, so either says it
once (#104).

### `download --watch`

`cli.WatchProgressHandler` opens its own connection with the synchronous client,
subscribes, and draws a Rich progress bar for each download the command added, from
the snapshot and then each `added`, `progress` and record event. Its speed column
(`cli.ServiceSpeedColumn`) shows the speed the stream carries, the service's; Rich's
own estimate, which needs two updates of the bar and holds its last value while no
byte arrives, stands in only for a completed download, as its average (#42). A
download with bytes and no speed shows `0 bytes/s`, as a stalled one does a second
after its last bytes (#90). Its percentage column (`cli.WatchPercentageColumn`)
shows 100% for a total of 0, as Rich's full bar does there, where Rich's own gives 0%,
so a completed download of 0 bytes ends at 100% (#90). A download's bar ends
when it completes, fails, is cancelled or is removed: a failed or removed one as
`FAILED` and the reason, in red, and a cancelled one as `CANCELLED`, in the grey of a
cancelled download, since a cancel is no failure. The watch ends when every one has,
when the service closes the connection, or on Ctrl+C, and exits 0. It subscribes again
after a gap. When the connection closes it names the downloads the stream last showed
paused, as a stop leaves those it stops, and says that `forgedl resume` continues
them; only the others are said to run on in the background (#90).

### The browser extension

Firefox and the Chrome family send downloads to the service through a browser
extension (`browser/`, `src/forgedl/browser/`; #22). A web extension cannot open a
Unix socket, so it talks to a helper program that the browser starts through native
messaging, and the helper talks to the service through the client API.

```
extension (browser/extension/)  --native messaging (stdin/stdout)-->  helper
  (forgedl.browser.host)  --client API, IPC socket (section 7)-->  service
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
  second), `choose_folder` (zenity or kdialog) and `withdraw`. A browser takes no
  message over 1 MiB from its helper, so `downloads` and `watch` send the rows
  that fit (`host.listing`: those being fetched, those waiting for a free slot,
  then the newest) and the `total`, with `active` and `speed`, the popup's
  summary, counted over every download; the popup says how many it leaves out.
  Each command that needs the service starts it first when it is not running
  (`api.start_service`). `add` picks the path: the folder given, else ForgeDL's
  `output-dir` (`download_dir` in `config.toml`, else the desktop's Downloads
  folder), the name the browser suggests or the URL's, numbered when a file or
  any download's destination has it (`utils.unique_path`). A
  browser download the switch took names its file (`browser_path`); saved in
  that file's folder (as by default, when ForgeDL's folder and the browser's
  are the desktop's Downloads folder), ForgeDL takes that very path while
  nothing is there yet (the Chrome family writes `NAME.crdownload`) or only
  Firefox's empty placeholder (beside `NAME.part`), so the file keeps the
  browser's name. A paused, failed or cancelled download of the same URL in the
  same folder is resumed with the new `site` instead of added again. With
  `confirm` (a browser download the switch took), it waits on the event stream
  until ForgeDL fetches the file; when the download fails, or its size is not
  the browser's, it takes the download back (cancelled, its record deleted; an
  older one it resumed is paused again instead) and says why, and the browser
  goes on with its own. When the browser finishes first, the extension sends
  `withdraw` with the hand-over's `result`: a download it `added` is taken back
  the same way, an older one it `resumed` is paused again, and one that was
  `active` already is left alone. Either removes only a file ForgeDL began at a
  path of its own: a
  file at the browser's path is the browser's (it moves its finished file
  there), whatever ForgeDL wrote before, and without `browser_path` no file is
  removed.
- **Its registration** (`forgedl.browser.install`, `forgedl browser install`): a
  manifest in each installed browser's folder for native messaging hosts names
  the helper (a script in the data folder that runs this forgedl's Python) and
  allows only the extension's id (`forgedl.browser.GECKO_ID`, and `CHROME_ID`,
  which the manifest's `key` fixes). No network port is opened. The command then
  opens the extension: the signed file in Firefox (from the wheel, the data
  folder, or the release's assets), the extensions page in the Chrome family. A
  Chrome-family browser whose program runs a snap (`install.snap_program`:
  snapd's launcher, or a script that starts `/snap/bin/...`) reads manifests
  only in its own folder and runs the helper confined, so it is not registered,
  and the command says why. A Flatpak browser is not found.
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

## 9. The interactive app (`src/forgedl/interactive/`)

The interactive app is what `forgedl` opens with no arguments. It runs on one asyncio
loop, prompt_toolkit's, and starts no thread beside it:

- `ServiceProducer` (`producer.py`) owns the app's service I/O, as tasks on that loop,
  through the client API's async form (section 8). Its stream task holds one
  subscription: it publishes each change to the app's state, asks for a fresh snapshot
  after a gap, and when the service goes it shows the app disconnected and reconnects
  with a backoff that doubles from 0.25 s up to 5 s, rebuilding the list from the new
  snapshot.
- Each command that needs the service (`app.py`, `CommandExecutor`) is a task of its
  own (`ServiceProducer.spawn`), sent on the subscribed connection. Enter returns at
  once and the answer shows in the output area when it comes, so a slow or hung
  request blocks neither typing nor redrawing, and commands run side by side. `help`,
  `clear` and `exit` need no service and answer at once.
- The app's state (`AppState`, `app_state.py`) is changed only on the loop, by the
  stream task; its publish and subscribe drive the redraw.
- `CommandInterface` (`command_interface.py`) holds the prompt's text, its history (100
  commands) and its completion, and parses a command; a bare `http://` or `https://`
  URL is a `download`. Up and Down put a command from the history in the prompt with
  `set_text`, the cursor at its end (#117). It never writes to the terminal.
- `InteractiveDashboard` (`app.py`) is the terminal's one owner: one full-screen
  prompt_toolkit `Application`, its keys (Tab, Up, Down, Ctrl+L, Ctrl+C), and its one
  renderer. Each row is a download's id, file name, status, a 20-cell bar, its
  percentage and, while it is downloading, its speed. The file names take one
  column, as wide as the longest name shown and at most 30 cells (`_name_column`); a
  name is padded to it or cut with an ellipsis (a wide character counts two), so the
  columns after it line up in every row (#117) and short names leave room for the
  speed in an 80-column terminal (#121). Below the rows, the last 10
  answers of the commands, which `clear` and Ctrl+L empty (#66). The `forgedl`
  logger's warnings show there too while the app runs. Each answer's markup is parsed
  when it comes, with its style as the base of its text, so no closing tag follows its
  last value (#58).
- The service is started, when it is not running, before the loop starts (starting it
  waits for its socket). Then the producer connects (waiting up to 2 s for the
  snapshot) and the prompt_toolkit app runs. On exit, also while it reconnects or a
  command waits, every task of the producer is cancelled and awaited and the
  connection closed, so no task is left pending. The service goes on.

The app redraws when its state is published, so on each event (up to 10 progress
updates a second per running download); it has no timer of its own, and nothing is
redrawn while nothing changes. It keeps the chunks each update carries but does not
draw them yet.

The app's commands are those of [README.md](README.md#the-interactive-app):
`download` (with `-o`/`--output` and `-i`/`--input`), `list`, `info`, `pause`,
`resume`, `cancel`, `retry`, `verify`, `flush`, `help`, `clear` and `exit` (`quit`,
`q`). Its `flush` only counts the records a flush would delete; it deletes none.

## 10. Storage

### 10.1 The database (`database.py`)

`DownloadDatabase` keeps the records in SQLite, at `downloads.db` in the data folder
(`utils.get_data_dir()`: `$XDG_DATA_HOME/forgedl`, by default
`~/.local/share/forgedl`; a relative `XDG_DATA_HOME` is ignored). The CLI and the app
never open it; only the service does. It opens it in WAL mode with foreign keys on,
and its schema version is 2 (`PRAGMA user_version`; version 1 gains the verification
columns, and a newer version is refused).

```sql
CREATE TABLE downloads (
    id INTEGER PRIMARY KEY,
    url TEXT NOT NULL,
    output_path TEXT NOT NULL,
    total_bytes INTEGER,
    downloaded_bytes INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL,
    error TEXT,
    etag TEXT,
    last_modified TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    -- Verification fields
    actual_size INTEGER,
    verified_size INTEGER,
    sha256 TEXT,
    expected_sha256 TEXT,
    verified_at INTEGER,
    verification_error TEXT
);

CREATE TABLE chunks (
    download_id INTEGER NOT NULL,
    id INTEGER NOT NULL,
    start_byte INTEGER NOT NULL,
    end_byte INTEGER NOT NULL,
    downloaded_bytes INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL,
    retries INTEGER NOT NULL DEFAULT 0,
    checksum TEXT,
    error TEXT,
    temp_path TEXT,
    etag TEXT,
    last_modified TEXT,
    PRIMARY KEY (download_id, id),
    FOREIGN KEY (download_id) REFERENCES downloads(id) ON DELETE CASCADE
);
```

- A download is written with its chunks in one transaction, and a chunk plan is
  replaced whole (`replace_chunks`); deleting a download deletes its chunks.
- At the service's start, every download that was downloading or verifying, and each
  of its chunks that was, is marked paused (`recover_interrupted_downloads`). Nothing
  resumes it until a `resume`. A service that crashed (`kill -9`) left those records
  with the bytes the last pause wrote, or 0, since a chunk's record gets its bytes
  only when the chunk stops: each unfinished chunk is given the bytes its file holds,
  at most its size (`count_bytes_on_disk`), as a pause gives them (#103). A download
  in one stream is given its file's size, unless the file is bigger than its total:
  a resume takes a partial file it cannot resume (no ranges, no ETag or
  Last-Modified) for its own only when its record holds that size, and refused it
  after a crash as `File already exists and cannot be safely resumed` (#103). Its
  total is the one the server gave, which its record holds from its first byte
  (section 5.1).
- `held_destinations` gives the id, destination and status of every download that
  may still write its file (`HOLDING_STATUSES`), for the service's check that no two
  save to one (section 6.3, #41).
- `find_resumable_download` and `compact` exist, but nothing calls them yet.
- A row with more `downloaded_bytes` than its `total_bytes` breaks the model's rule,
  and loading it as it is would fail every read that meets it. It is read with
  `downloaded_bytes` capped at `total_bytes`, and a warning is logged once for it;
  its next write stores the capped value. So one such row blocks no other in a list,
  the stream's snapshot or a flush (#35).

### 10.2 The chunk files

A download's unfinished chunks are files in the data folder too, in
`chunks/download_<id>_<destination>/` (the destination with every character but
letters, digits, `-` and `_` made `_`), one file `chunk_<start>_<end>.tmp` per chunk.
The folder is removed once the file is assembled; it is kept while the download is
paused, cancelled or failed, and removed with its record (`flush`,
`downloader.remove_chunk_files`), with each chunk file the record names elsewhere and
the folder holding it when that folder is named as a chunk folder (an old home one,
below). Before, a deleted record left its chunk files, and nothing named them (#50).

Chunk files were kept in `~/.local/share/forgedl/chunks` whatever `XDG_DATA_HOME` said.
A download paused then and resumed now first moves the files its saved chunks name
there into its current chunk folder, keeping their bytes, and removes that old folder
(`DownloadManager._adopt_home_chunk_files`); the cleanup after assembly removes only
the current one. It then removes `~/.local/share/forgedl/chunks`, and the `forgedl`
folder above it, when each is left empty; one that still holds something (another
paused download's chunks, a database) is kept, and nothing above it is touched (#54).

### 10.3 The configuration (`config.py`)

`ConfigManager` reads `config.toml` in `$XDG_CONFIG_HOME/forgedl` (by default
`~/.config/forgedl`) with `tomllib` (`tomli` before Python 3.11) and writes it with
`tomli-w`. Keys it does not know are ignored; the old `max_concurrent` is read as
`max_concurrent_files`. A file it cannot read, or a value `DownloadConfig` refuses (one
out of its range, or TOML's `nan` or `inf`, which no comparison refuses), is logged as
an error and every default applies. The service reads it once, at its
start. `SET_CONFIG` writes it, leaving out `bandwidth_limit` when there is none (TOML
has no null), and keeping `download_dir`, ForgeDL's folder (its `output-dir`
setting), which the browser extension's helper reads (`load_download_dir`).

## 11. Lifecycle

### 11.1 Starting the service

`forgedl` with no arguments, and `forgedl download`, start the service when it is not
running (`api.ensure_service`); `forgedl service start` and `restart` start it on
their own (`api.start_service`). The launcher (`ServiceLifecycle.start_detached_service`):

1. does nothing when the service's socket already accepts a connection;
2. starts `python -m forgedl.service --runtime-dir DIR [--log-level LEVEL]` with the
   same interpreter, detached (`start_new_session=True`), with no standard input, its
   standard output and error appended to `service.log` in the runtime folder;
3. waits until the socket accepts a connection, up to the timeout (`service start`'s
   `--timeout`, 10 s; 5 s for `download` and the app), and reports the service's own
   error when it exits or does not answer in time (section 11.5).

A service that exits with code 3 found another one holding the lock (section 6.1):
commands, or the browser's helpers (one for each hand-over; section 8, "The browser
extension"), started together while no service runs each start one, and only one
takes the lock. That exit is not a failure: the launcher goes on waiting, up to the
same timeout, for the socket of the service that holds the lock, and returns as
started once it accepts (#125). When it does not accept in time, the start fails with
the exited service's own error, `Service exited with code 3: [Service] Warning:
Another instance is already running, exiting`. A service that exits with any other
code fails the start at once, as before.

The launcher removes no file: a stale socket is removed by the service once it holds
its lock.

### 11.2 Is it running?

- The front ends ask whether the socket accepts a connection
  (`ServiceLifecycle.is_service_running`, `socket_accepts`).
- `service status` then sends `HEALTH`: it says `STOPPING` when the service's stop
  waits for its running downloads (section 6.1), and `UNRESPONSIVE` when no reply
  comes.
- The service's lock (`forgedl-service.lock`, `flock`) makes sure only one runs: a
  second one exits at once, with code 3 (section 11.1).

### 11.3 Leaving the app, stopping the service

These are apart:

- Leaving the app (`exit`, `quit`, `q`, Ctrl+C) closes its connection and nothing
  more. The service and its downloads go on.
- `forgedl service stop` sends `SHUTDOWN` with its `--timeout` (5 s), the service's
  wait for running downloads (section 6.1), and waits for the service to let its lock
  go: that long and up to 30 seconds more (`STOP_GRACE`), so it never gives up while
  the service still waits or pauses the rest, which takes seconds on a busy machine
  (nine downloads took up to 7 s at a load of 11, #69). It tries a shared lock on
  `forgedl-service.lock` and lets it go at once (`ServiceLifecycle.is_service_alive`),
  and connects to the socket only once the lock is free: a service that accepts
  nothing (stopped, or its loop busy) kept each connect in its socket's backlog of
  100, and once that was full a connect timed out as if it had gone (#103). The
  service closes its socket a moment before it lets its lock go, and a new one cannot
  start before that. `service restart` does the same with its own `--timeout` (10 s)
  before it starts a new service, whose start waits that long too, and at least
  `START_TIMEOUT` (10 s, `service start`'s). A download the stop paused stays paused
  until `forgedl resume` (#39).

Only the service removes its runtime files. The pid file is for information only;
nothing is killed by its pid.

### 11.4 Socket paths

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
3. When no fallback folder can be used, `socket_path_error` names the path, its
   length, the limit and why each folder was refused. The launcher reports it without
   starting a service, and the service exits with it.

The lock and pid files (`forgedl-service.lock`, `forgedl-db.lock`, `forgedl.pid`), and
the service's standard error (`service.log`), stay in the runtime folder; the service's
own log is in the state folder (section 11.6).

### 11.5 Start errors

The launcher writes the service's standard output and error to `service.log` in the
runtime folder. The service logs its warnings and errors there as well as in its log
file (section 11.6), one line each: `[Service] Warning: ...`, `[Service] Error: ...`. A
start that fails logs `[Service] Error: <cause>` and its traceback, removes its socket
and pid files and exits with code 1. The launcher reads what this start wrote to that
file when the service exits or does not answer in time (`read_start_error`), and
returns that cause in its error, which `forgedl service start` prints. A service that
exits with code 3, because another one holds the lock, is a failed start only when
that other service does not answer in time (section 11.1).

### 11.6 Logging and error handling

Every module of the library and the service logs to a logger of its own,
`logging.getLogger(__name__)`, under the `forgedl` logger; `print()` is left only for
the CLI's output to its user. Where the records go is up to the program
(`forgedl.logs`):

- The service sends every record from its level up to its log file, `service.log` in
  the state folder (`$XDG_STATE_HOME/forgedl`, by default `~/.local/state/forgedl`),
  rotated at 1 MiB with five old files kept, and its warnings and errors also to its
  standard error (section 11.5). Its level is `info` unless `--log-level` says
  otherwise (`forgedl service start --log-level debug`, and `service restart`); other
  libraries log their warnings and errors only. The file is opened once the service
  holds its lock, so an instance that finds another running writes nothing to the
  other's log; one that cannot open it says so on standard error and goes on.
- The CLI sets nothing up: Python prints a warning or an error on standard error.
- The interactive app shows the `forgedl` warnings in its output area while it runs.

No error is swallowed. A broad `except Exception` is left only at a boundary that must
not end on any error (a download's task, a request of the IPC server, an item of a
bulk command, a progress callback, a subscriber, the service's start) and logs what it
caught with its context and traceback, or re-raises it (a database rollback). The
failures a download expects (`downloader.EXPECTED_FAILURES`: the server's or the
network's, a timeout, the disk's, a refused request) are logged as a warning with
their message, any other with its traceback. Elsewhere the catch names the exceptions
it expects. Where the app or the CLI shows the error to its user (a command's error in
the app's output area, a watch that stopped), its traceback is logged at `debug`.
Ruff's `BLE001` and `S110` hold every broad catch to this.

Nothing is dropped silently: an event the service drops for a client that does not
keep up, a frame a client cannot read, an event a client skips or loses: each is
counted and logged as a warning, and the client asks for a fresh snapshot where the
stream allows (section 7.2).

## 12. Versions

The version is written only in `pyproject.toml`; `api.client_version` reads it from
the installed package (`importlib.metadata`), for `forgedl --version` and `service
status`. [RELEASING.md](RELEASING.md) says how it is raised, and
[CHANGELOG.md](CHANGELOG.md) lists every change.

## 13. Tests (`tests/`)

The tests run with pytest and pytest-asyncio (`asyncio_mode = "auto"`), each with a
60-second limit (pytest-timeout). CI runs ruff and every test on each pull request and
push to `main` ([README.md](README.md#continuous-integration)).

- Every test gets its own data, configuration, runtime and state folders
  (`isolate_forgedl_environment` in `tests/conftest.py`), so it never touches the
  user's.
- A download test runs against a local aiohttp server in the test, never a third-party
  site; servers that ignore ranges, compress, drop connections or change the file are
  simulated there.
- The service's, the CLI's and the lifecycle's tests start real services
  (`python -m forgedl.service`); the async client's and the app's loop tests talk to a
  stand-in for the service's socket on the test's own loop (`tests/async_service.py`).
- `tests/test_interactive_pty.py` runs the interactive app in a pseudo-terminal of its
  own, against a real service.
- `tests/test_browser_extension_e2e.py` loads the browser extension in Firefox and in
  Chromium, with the real helper and service, against a local server
  (`tests/browser_server.py`). It starts browsers, so it runs only with
  `FORGEDL_BROWSER_E2E=1`: in CI's `browser` job, and locally only in the same Debian
  container (`browser/e2e.sh`, `browser/README.md`).
- Service cleanup (`tests/conftest.py`): every process a test starts inherits a mark of
  that test in its environment; when the test ends, each live `forgedl.service` process
  that carries it is stopped by its pid (SIGTERM, then SIGKILL), also when its start
  failed. At the end of the session any service still carrying the run's mark is
  stopped and the run fails.

[DEVELOPMENT_STATUS.md](DEVELOPMENT_STATUS.md) gives the number of tests.

## 14. Planned

Not built yet, though the code or the configuration has a place for it:

- **A limit on downloads at once.** `max_concurrent_files` is read but the service
  starts every download at once; only `DownloadManager.download_many`, which the
  service does not use, applies it.
- **The remaining settings.** `min_file_size` (no chunking below a size) and
  `max_redirects` are read and checked, not used; `bandwidth_limit` applies only to a
  download in one stream.
- **Changing the settings while the service runs.** `SET_CONFIG` checks and saves new
  settings, but no command sends it, and the HTTP request limit can change only with a
  restart.
- **Checksums per chunk.** `Chunk.checksum` and the chunk states `verifying` and
  `verified` have no code behind them yet: a chunk is checked by its length only, and
  the file by its total length. Nothing is `fsync`ed before assembly.
- **Drawing the chunks in the app.** The app receives each chunk's progress but draws
  only the download's bar.
