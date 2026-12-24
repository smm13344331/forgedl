# Forge-DL

A simple, reliable HTTP/HTTPS command-line download manager for Linux with a live CLI dashboard.

## Features

- HTTP and HTTPS downloads
- Resume support with HTTP range requests
- Automatic retries with exponential backoff
- Optional bandwidth limiting
- SQLite download history
- TOML configuration
- **Live CLI Dashboard** - An interactive terminal app (prompt_toolkit and Rich)
  that shows downloads as they run and takes typed commands
- Real-time progress display and download management
- **Browser Extension** - Firefox and the Chrome family send their downloads to
  ForgeDL (see [Browser Extension](#browser-extension))

## Installation

```bash
# Basic installation
python -m venv .venv
source .venv/bin/activate
python -m pip install -e .
```

To run the tests with [uv](https://docs.astral.sh/uv/), use `uv run --extra dev pytest`. It installs the project and
its dev tools from `uv.lock` and runs the tests.

`forgedl --version` prints the installed version (see [Versions and releases](#versions-and-releases)).

## Usage

### CLI Dashboard (Default)

Running `forgedl` without arguments launches an interactive CLI dashboard that:
- Starts the background download service if it is not running, and connects to it
- Displays downloads in real-time, from the service's event stream: a snapshot
  of every download when it connects, then each change as it happens (a
  running download's progress up to 10 times a second, see
  `progress_interval_ms` below), redrawing only when something changed
- Allows download management through typed commands; each command's answer shows
  when it comes, and typing and the display go on while a command waits for the
  service
- Shows each download's status, a 20-cell progress bar and its percentage, and,
  while it is downloading, its speed
- Shows when the service is gone (`DISCONNECTED`), reconnects by itself when it
  is back, and rebuilds the list from the service's new snapshot

```bash
# Launch the CLI dashboard
forgedl
```

**Dashboard Features:**
- View and monitor downloads, and whether the service is running
- Add new downloads by typing `download <URL>` or pasting a bare URL
- Add a batch of downloads from a URL file (`download -i FILE`)
- Pause, resume, cancel, retry, or verify downloads
- View detailed download information
- Access help at any time (`help`)

### CLI Commands

Download a file:

```bash
forgedl download https://example.com/file.zip
```

Specify an output path:

```bash
forgedl download https://example.com/file.zip -o ~/Downloads/file.zip
```

Download from a file list:

```bash
forgedl download -i urls.txt
```

List downloads:

```bash
forgedl list
```

Show download information:

```bash
forgedl info 1
```

Flush old records:

```bash
# Delete completed downloads only
forgedl flush

# Delete all records including failed ones
forgedl flush --all

# Skip confirmation
forgedl flush --yes
```

## Browser Extension

ForgeDL's extension for Firefox and the Chrome family (Chrome, Chromium, Brave, Edge and
Vivaldi) on Linux sends downloads from the browser to ForgeDL's background service, which
downloads and manages them: resume, retries, the dashboard.

### Installing It

```bash
forgedl browser install
```

The command does two things, in each browser it finds installed (`--browser NAME` for one
of them):

1. It registers ForgeDL's helper with the browser. The helper is a small program the
   browser starts for the extension, and only for it; it passes the downloads to the
   service. No network port is opened, so web pages and other programs cannot send
   downloads to ForgeDL.
2. It opens the extension:
   - **Firefox** opens the extension signed by Mozilla (unlisted on addons.mozilla.org:
     signed, but not shown on the site). Click **Add**. The signed file comes with each
     forgedl release, which `forgedl browser install` fetches from the release's assets
     when the installed package does not carry it (`--xpi FILE` names one).
   - **The Chrome family** opens its extensions page. Once: turn on **Developer mode**,
     click **Load unpacked**, and choose the folder the command names: the extension's
     folder in the installed forgedl.

`--no-open` only registers the helper. Firefox's install prompt says the extension can read
your data on all websites: it needs that to read a site's cookies (see below).

New versions of the extension come with forgedl's own updates. After an update, run
`forgedl browser install` again; in the Chrome family it is enough to click the
extension's reload button on the extensions page, or to restart the browser. The popup
says when the extension and forgedl differ. `forgedl browser uninstall` removes the helper
from every browser; the extension itself is removed in each browser's add-ons or
extensions page.

### Using It

- **Right-click a link, then "Download with ForgeDL"**: ForgeDL downloads it.
- **The browser's own downloads.** A switch on the extension's settings page, off at
  install, sends them to ForgeDL too: those larger than a size you set (5 MB at first),
  or of the types you pick (disk images, archives, videos, Linux packages, or others you
  name). Some downloads only the browser can fetch, such as a file made by a form or a
  link that works once: when ForgeDL cannot take or fetch one, the browser downloads it
  as before. The ones ForgeDL takes leave the browser's own downloads list, and keep the
  name the browser gave them when ForgeDL saves in the browser's folder (as it does by
  default: both use the desktop's Downloads folder). When the browser finishes one
  before ForgeDL could start, the browser's file is kept and ForgeDL's copy dropped.
- **The ForgeDL button** in the toolbar opens a popup of ForgeDL's downloads, live, with
  their progress, **Pause** and **Resume**, and the last hand-overs: added, or the error.
- **Where files are saved.** In ForgeDL's folder, its `output-dir` setting (`download_dir`
  in `config.toml`, see [Configuration](#configuration); when it is not set, the desktop's
  Downloads folder). The settings page's other choice is **Ask each time**: a small
  ForgeDL window asks before each download, with ForgeDL's folder filled in, the recent
  folders, and **Choose…** for the desktop's folder dialog (zenity or kdialog). **Cancel**
  in that window sends nothing to ForgeDL; a browser download the switch took over stays
  the browser's, which goes on downloading it.
- **When the service is not running**, the helper starts it, as `forgedl service start`
  does, then hands the download over. The first download after a reboot takes a second
  longer.

### Downloads Behind a Login

Each hand-over passes the site's cookies, the page the link was on and the browser's name
(its user agent), for that one download only, so a file that needs you to be signed in can
be downloaded. Before the first hand-over that would pass a site's login, the extension
asks you once, and without a yes it passes no cookies; the settings page changes the answer
later. The cookies go only to ForgeDL on this computer. ForgeDL keeps them in memory while
it downloads and never writes them to its history or its logs.

**A resume after a service restart may need one more hand-over.** When the service stops,
it forgets the logins it held, so a download that needs one cannot resume after a restart.
Choose "Download with ForgeDL" on the same link again: that gives the download its login
back, and it resumes where it stopped.

## Configuration

Configuration is stored in `~/.config/forgedl/config.toml`:

```toml
# ~/.config/forgedl/config.toml
max_concurrent_files = 2           # Max simultaneous downloads
chunk_size = 4194304               # Chunk size in bytes (4 MiB)
max_http_requests = 16             # Max total HTTP requests
timeout = 30.0                     # Connection timeout in seconds
retry_attempts = 3                 # Retry attempts on failure
bandwidth_limit = 1048576          # 1 MiB/s limit (unset for unlimited)
progress_interval_ms = 100         # Time between progress updates, 100 to 200
download_dir = "~/Downloads"       # output-dir: where the browser extension saves
```

`download_dir` is ForgeDL's folder (its `output-dir` setting): the browser extension's
downloads are saved there unless its settings say "Ask each time". When it is not set, they
go to the desktop's Downloads folder (`XDG_DOWNLOAD_DIR`, else `~/Downloads`). The CLI's
`download` command saves in the current folder unless `-o` says otherwise.

`progress_interval_ms` sets how often the service sends a running download's
progress to the dashboard and `download --watch`: every 100 ms (10 times a
second) by default, and from 100 to 200 ms (10 to 5 times a second). A value
outside that range is refused: the service writes why in its log (see
[Logs](#logs)) and starts with the default settings.

Database: `~/.local/share/forgedl/downloads.db`, and the unfinished chunks of a
download beside it in `chunks/` (in `$XDG_DATA_HOME/forgedl` when
`XDG_DATA_HOME` is set)

## Dashboard Commands and Keys

```
help [cmd]         Show help, or help for one command
list               List all downloads with status
info <ID>          Show detailed info for a download
download <URL>     Add a new download (or paste a bare URL)
download -i FILE   Add downloads from a .txt URL file
pause <ID>         Pause a download
resume <ID>        Resume a paused download
cancel <ID>        Cancel a download
retry <ID>         Retry a failed or cancelled download
verify <ID>        Verify a completed download
flush [-c|-a]      Show how many download records a flush would delete
clear              Clear the command output

Tab                Complete a command or URL
Up/Down            Command history
Ctrl+L             Clear the command output
Ctrl+C / exit      Exit the dashboard (the service keeps running)
```

## How It Works

### Architecture

Forge-DL uses a client-server architecture:

1. **CLI Dashboard** - The interactive terminal interface (`src/forgedl/interactive/`)
2. **Background Service** - Manages downloads independently
3. **IPC** - Unix domain socket communication between client and service; the
   dashboard and the CLI commands share one client API (`forgedl.api`): the CLI
   commands use its synchronous form (`forgedl.service.client`), and the dashboard
   its asyncio form (`forgedl.service.async_client`), which runs the dashboard's
   service I/O on the dashboard's own loop
4. **Database** - SQLite persistence for download state
5. **Download Engine** - Handles actual HTTP downloads with chunked parallelism

### Service Lifecycle

When you run `forgedl`:

1. The application starts a background **download service** automatically
2. The dashboard connects to the service via IPC (Unix domain socket)
3. The service manages downloads while the dashboard provides the interface
4. You can quit the dashboard without stopping downloads - the service continues running
5. Use `forgedl service stop` to explicitly shut down the service

The service's socket lives in `$XDG_RUNTIME_DIR` (or `~/.cache/forgedl`). A Unix socket
path must be shorter than 108 bytes, so when that folder's path is too long the socket
goes to a private folder instead, `/tmp/forgedl-<uid>` (mode 0700, owned by you; under
`$TMPDIR` if `/tmp` cannot be used), where the service and every client find it. If the
service cannot start, `forgedl service start` prints its error, which is also in
`service.log` in the runtime folder.

### Logs

The service writes its log to `service.log` in the state folder,
`$XDG_STATE_HOME/forgedl` (by default `~/.local/state/forgedl`). The file is rotated
when it reaches 1 MiB, and the five newest old files are kept (`service.log.1` to
`service.log.5`). Each line has the time, the level, the module and the message; an
unexpected error comes with its traceback.

The service logs at the `info` level: its start and stop, and every warning and error,
such as a download that failed, or events dropped for a client that does not keep up.
For more, start it at the `debug` level:

```bash
forgedl service restart --log-level debug
```

The service's warnings and errors also go to its standard error, which is
`service.log` in the runtime folder: that is where `forgedl service start` reads a
failed start's error from. The CLI commands print a warning or an error of their own
on standard error; the dashboard shows them in its output area.

### Service Commands

```bash
# Check service status
forgedl service status

# Start the service
forgedl service start

# Start it with a more detailed log
forgedl service start --log-level debug

# Stop the service gracefully
forgedl service stop

# Restart the service
forgedl service restart
```

## Development

Run tests:

```bash
pytest
```

A test that runs longer than 60 seconds fails instead of stalling the run (pytest-timeout;
`timeout` in `[tool.pytest.ini_options]` of `pyproject.toml`).

Every service a test starts is stopped when the test ends, also when its start failed,
and the run fails if a `forgedl.service` process started by the tests is still running
when they finish (`tests/conftest.py`).

Check code quality:

```bash
ruff check .
```

The rules ruff checks (`E4`, `E7`, `E9`, `F`, `I`, `UP`, `B`, and `BLE001` and `S110`:
no broad `except` that neither logs the error with its traceback nor re-raises it, and
none that only passes) are set in `[tool.ruff.lint]` of `pyproject.toml`; the whole
tree passes them.

### Continuous integration

GitHub Actions runs `.github/workflows/ci.yml` on every pull request and every push to
`main`, on Ubuntu with Python 3.10 (the oldest Python ForgeDL supports) and the newest
stable Python. Each run:

1. installs the project and its dev tools from `uv.lock` (`uv sync --locked --extra dev`);
2. runs `ruff check .`;
3. runs the whole test suite, the pseudo-terminal tests in
   `tests/test_interactive_pty.py` included, with `pytest`, in the runner's own
   temporary folder.

A second job, `lowest`, runs the whole test suite on Python 3.10 with every
dependency at the oldest version `pyproject.toml` allows (see
[Dependencies](#dependencies)).

### Dependencies

The dependencies in `pyproject.toml`, the dev extra's included, are ranges: a lower
bound and no upper cap. `uv.lock` pins the versions that run: development and the
CI job above install from it, and it stays committed.

The lower bounds are tested: CI's `lowest` job installs each dependency at the
oldest version its range allows (uv's `lowest-direct` resolution, beside `uv.lock`,
which it neither reads nor changes) and runs the whole suite. A change that needs a
newer version of a dependency raises its lower bound in the same pull request. To
run the same check locally:

```bash
uv venv /path/to/lowest --python 3.10
uv pip install --python /path/to/lowest --resolution lowest-direct --editable ".[dev]"
/path/to/lowest/bin/python -m pytest
```

Dependencies are updated on purpose. Dependabot (`.github/dependabot.yml`) proposes
once a week one pull request that updates `uv.lock` and one that updates the GitHub
Actions; each is merged when its CI is green. A single dependency is updated with
`uv lock --upgrade-package NAME`, in a pull request of its own.

### Versions and releases

ForgeDL follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html). The
version is written only in `pyproject.toml`; `forgedl --version` and
`forgedl service status` read it from the installed package. Every change is
listed in [CHANGELOG.md](CHANGELOG.md): each pull request adds its line under
Unreleased. While the version is 0.x, a minor release may break things.
[RELEASING.md](RELEASING.md) says how a release is made.

## Documentation

For detailed command documentation, see [COMMANDS.md](COMMANDS.md).

For architecture details, see [ARCHITECTURE.md](ARCHITECTURE.md).

## License

Forge-DL is open-source software licensed under the Apache License, Version 2.0.

Copyright 2026 APO G.

### Project Contact

For project-related, licensing, or contribution questions:

apocalypse1366@gmail.com