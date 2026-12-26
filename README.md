# Forge-DL

A command-line HTTP and HTTPS download manager for Linux, with a background service
that runs the downloads and a live terminal app to watch and manage them.

## Features

- HTTP and HTTPS downloads, run by a background service that goes on after the
  command or the app that started them has ended
- A file whose server takes byte ranges downloads in chunks, four at a time; any
  other file in one stream
- Pause, resume, cancel and retry; a resumed download keeps the bytes it has when the
  server's file has not changed (by its ETag or Last-Modified)
- Retries with a growing wait between them
- No two unfinished downloads save to one file: a file `-o` names that another
  download saves to is refused, and a URL's file name another holds is saved under a
  free numbered name (`setup (1).bin`), which `download` and the app say
- Verification: a file's size and SHA-256, checked against its download's size and
  an expected SHA-256 given to this or an earlier verify, or else the one its last
  passing verify recorded; a failed verification exits 1
- A SQLite record of every download
- An interactive terminal app, and `download --watch`, that show progress live
- TOML configuration
- A browser extension: Firefox and the Chrome family send their downloads to the
  service (see [Browser Extension](#browser-extension))

## Installation

ForgeDL needs Python 3.10 or later.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e .
```

`forgedl --version` prints the installed version (see
[Versions and releases](#versions-and-releases)). To work on ForgeDL, see
[Development](#development).

## Usage

### The interactive app

`forgedl` with no arguments opens the interactive app:

```bash
forgedl
```

- It starts the background service if it is not running, and connects to it.
- It lists every download with its status, a 20-cell progress bar and its
  percentage, and, while it is downloading, its speed. The list follows the service's
  event stream: every download when it connects, then each change as it happens (a
  running download's progress up to 10 times a second, see `progress_interval_ms`
  under [Configuration](#configuration)). It redraws only when something changed.
- It takes typed commands at the prompt at the bottom. Each command's answer shows in
  the output area when it comes; typing and the list go on while a command waits for
  the service.
- While a `service stop` or `service restart` waits for the running downloads, it
  shows `STOPPING`: the service starts no download then.
- When the service goes, it shows `DISCONNECTED`, reconnects by itself when the
  service is back, and rebuilds the list.
- Leaving the app leaves the service and its downloads running.

Its commands and keys:

```
help [COMMAND]        Show the commands and keys, or one command's
list                  List the downloads
info ID               Show one download in detail
download URL          Add a download (a bare URL pasted at the prompt does the same)
download -o PATH URL  Add a download saved to PATH, or in PATH when it is a folder
download -i FILE      Add a download for each URL in a text file
pause ID              Pause a download
resume ID             Resume a paused download
cancel ID             Cancel a download
retry ID              Retry a failed or cancelled download
verify ID             Verify a download's file
flush [-c|-a]         Show how many download records a flush would delete (it deletes none)
clear                 Clear the output area
exit, quit, q         Leave the app

Tab                   Complete a command or URL
Up/Down               Command history
Ctrl+L                Clear the output area
Ctrl+C                Leave the app
```

`download` saves in the folder the app was started from: the URL's file name, or a
relative `-o` path resolved there; an absolute `-o` path is used as given. One that
starts with `~/` names your home folder and `~user/` that user's, as in the shell;
any other `~` name, as `~tmp.bin`, is a file in the app's folder.

### The commands

`forgedl` with a command runs it and exits. [COMMANDS.md](COMMANDS.md) has every
command and option in full.

| Command | Its options | What it does |
|---------|-------------|--------------|
| `forgedl download [URL]` | `-o`/`--output PATH`, `-i`/`--input-file FILE`, `-w`/`--watch` | Add a download, or one per URL in a file, to the service; `--output` names the file, or a folder to save it in, `--watch` shows their progress |
| `forgedl list` | | Show every download record |
| `forgedl info ID` | | Show one download in detail |
| `forgedl pause [ID]` | `-a`/`--all`, `-y`/`--yes` | Pause a pending or downloading download; `--all`, every downloading one |
| `forgedl resume [ID]` | `-a`/`--all`, `-y`/`--yes` | Resume a paused download; `--all`, every paused one |
| `forgedl cancel ID` | | Cancel a pending, downloading or paused download |
| `forgedl retry [ID]` | `-a`/`--all`, `-y`/`--yes` | Start a failed or cancelled download again; `--all`, every one |
| `forgedl verify [ID]` | `-e`/`--expected-sha256 SHA256`, `-a`/`--all`, `-y`/`--yes` | Check a download's file and record its SHA-256; `--expected-sha256`, the one it must have; `--all`, every finished download |
| `forgedl flush` | `-c`/`--completed`, `-a`/`--all`, `-y`/`--yes` | Delete the records of finished downloads (`--completed`, the default) or, with `--all`, every record, cancelling running downloads first; their chunk files go too, the downloaded files stay |
| `forgedl service start` | `-t`/`--timeout SECONDS`, `--log-level LEVEL` | Start the background service |
| `forgedl service stop` | `-t`/`--timeout SECONDS` | Stop it |
| `forgedl service restart` | `-t`/`--timeout SECONDS`, `--log-level LEVEL` | Stop it and start it again |
| `forgedl service status` | | Say whether it runs, and how it is |
| `forgedl browser install` | `-b`/`--browser NAME`, `--no-open`, `--xpi FILE` | Register the browser extension's helper with each installed browser, and open the extension in it (see [Browser Extension](#browser-extension)) |
| `forgedl browser uninstall` | | Remove the helper from every browser |

`flush` and the `--all` forms of `pause`, `resume`, `retry` and `verify` ask before
they act: `Delete them? [y/N]`. Only a yes acts; a no or an empty answer prints
`Nothing was done.` With no terminal to ask in (a script, a pipe) they act only with
`--yes` (`-y`): without it they change nothing and exit 1. `flush --all` cancels each
running or queued download first, and deletes its record once it has stopped.

`forgedl` itself takes `--version`, which prints the installed version;
`--install-completion`, which installs tab completion for your shell;
`--show-completion`, which prints it; and `--help`. Every command takes `--help`
too.

```bash
# Download a file, into ~/Downloads, and watch it
forgedl download https://example.com/file.zip -o ~/Downloads/file.zip --watch

# Download every URL in a file
forgedl download -i urls.txt

# See them, and one in detail
forgedl list
forgedl info 1

# Delete the records of finished downloads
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

**Snap and Flatpak browsers.** A Chrome-family browser installed as a snap, such as
Ubuntu's Chromium, runs no helper from outside its snap, so it cannot use the extension:
`forgedl browser install` does not register the helper with it and says so. Install that
browser from its maker's package (a `.deb` or `.rpm`), or use Firefox, whose snap starts
the helper through the desktop's portal. A browser installed as a Flatpak keeps the helper
out of its sandbox too, and the command does not look for one.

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
  With thousands of downloads (some 3,500, more than one message to the browser
  carries), it shows those being fetched and the newest, and says how many older ones
  it leaves out; `forgedl list` shows them all. Its summary counts every download
  being fetched, and their speed, shown or not.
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

The configuration is `config.toml` in `$XDG_CONFIG_HOME/forgedl`, by default
`~/.config/forgedl/config.toml`. Without it the defaults apply. No command writes it:
edit it, then run `forgedl service restart`, since the service reads it once, when it
starts.

```toml
# ~/.config/forgedl/config.toml
max_concurrent_chunks_per_file = 4   # Chunks of one file downloaded at once
chunk_size = 4194304                 # The size of each chunk, in bytes (4 MiB)
max_http_requests = 8                # HTTP requests at once, all downloads together
timeout = 30.0                       # Seconds to wait to connect, and for the next bytes
retry_attempts = 3                   # Retries after a failure
progress_interval_ms = 100           # Time between two progress updates, 100 to 200
download_dir = "~/Downloads"         # output-dir: where the browser extension saves
```

| Key | Default | What it does |
|-----|---------|--------------|
| `max_concurrent_chunks_per_file` | 4 | How many chunks of one file download at once. With 1, every file downloads in one stream. |
| `chunk_size` | 4194304 (4 MiB) | The size of each chunk. |
| `min_chunk_size` | 1048576 (1 MiB) | The least `chunk_size` may be. |
| `max_http_requests` | 8 | How many HTTP requests run at once, all downloads together. |
| `timeout` | 30.0 | Seconds to wait for a connection, and for the next bytes of an answer. |
| `retry_attempts` | 3 | How many times a failed download, or chunk, is tried again. A chunk's attempt that kept new bytes is not counted. A server certificate that fails verification is not retried. |
| `retry_backoff_base` | 1.5 | Each wait between retries is this many times the one before, from 1 second. It must be above 1. |
| `retry_backoff_max` | 30.0 | The longest wait between retries, in seconds. |
| `bandwidth_limit` | none | Bytes a second, for a download that runs in one stream; a download in chunks is not limited. Leave it out for no limit. |
| `progress_interval_ms` | 100 | Milliseconds between two progress updates of a running download, sent to the app and `download --watch`: 100 (10 a second) to 200 (5 a second). |
| `max_concurrent_files` | 4 | Not applied yet: the service starts every download it is given at once. |
| `min_file_size` | 1048576 | Not used yet. |
| `max_redirects` | 5 | Not used yet: a redirect is followed up to aiohttp's own limit, 10. |
| `download_dir` | none | ForgeDL's folder (its `output-dir` setting), where the browser extension saves. |

`download_dir` is ForgeDL's folder (its `output-dir` setting): the browser extension's
downloads are saved there unless its settings say "Ask each time". When it is not set, they
go to the desktop's Downloads folder (`XDG_DOWNLOAD_DIR`, else `~/Downloads`). The CLI's
`download` command and the interactive app's save in the folder they run in, unless
`-o` gives an absolute path.

Each number must be positive (`retry_attempts` and `max_redirects` may be 0) and
finite (TOML's `nan` and `inf` are wrong values), `chunk_size` and `min_file_size`
must not be less than `min_chunk_size`, and `progress_interval_ms` must be a whole
number from 100 to 200.
When the file cannot be read or a value is wrong, the service writes why in its log
(see [Logs](#logs)) and starts with every default. A key it does not know is ignored.

## The background service

The service runs the downloads, keeps their records and sends their changes to the
app and to `download --watch`. One runs per user. `forgedl download` and the app start
it when it is not running; `forgedl service start` starts it on its own. It goes on
when they end, until `forgedl service stop`.

`forgedl service stop` lets running downloads finish for its `--timeout` (5 seconds
by default), then pauses the rest. A download that was running when the service
stopped, by a stop or otherwise, is paused by its next start at the latest;
`forgedl resume` goes on with it.

### Where its files are

| What | Where |
|------|-------|
| The download records | `downloads.db` in `$XDG_DATA_HOME/forgedl`, by default `~/.local/share/forgedl` |
| A download's unfinished chunks | `chunks/` beside the database, a folder for each download |
| The configuration | `config.toml` in `$XDG_CONFIG_HOME/forgedl`, by default `~/.config/forgedl` |
| The log | `service.log` in `$XDG_STATE_HOME/forgedl`, by default `~/.local/state/forgedl` |
| The socket, lock and pid files, and the service's standard error (`service.log`) | The runtime folder: `$XDG_RUNTIME_DIR`, or `~/.cache/forgedl` |

The service's socket is `forgedl.sock` in the runtime folder. A Unix socket path must
be shorter than 108 bytes, so when that folder's path is too long the socket goes to a
private folder instead, `/tmp/forgedl-<uid>` (mode 0700, owned by you; under `$TMPDIR`
if `/tmp` cannot be used), where the service and every client find it. If the service
cannot start, `forgedl service start` prints its error, which is also in `service.log`
in the runtime folder.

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
failed start's error from. The commands print a warning or an error of their own on
standard error; the app shows them in its output area.

## Development

The code is in `src/forgedl/`; [ARCHITECTURE.md](ARCHITECTURE.md) describes it.
[DEVELOPMENT_STATUS.md](DEVELOPMENT_STATUS.md) says what works and what is known to be
broken.

The tests and the tools run with [uv](https://docs.astral.sh/uv/). It installs the
project and its dev tools from `uv.lock` and runs the command:

```bash
uv run --extra dev pytest                         # every test
uv run --extra dev pytest tests/test_cli.py -k flush   # some of them
uv run --extra dev ruff check .                   # the lint
```

A test that runs longer than 60 seconds fails instead of stalling the run
(pytest-timeout; `timeout` in `[tool.pytest.ini_options]` of `pyproject.toml`).

Every service a test starts is stopped when the test ends, also when its start failed,
and the run fails if a `forgedl.service` process started by the tests is still running
when they finish (`tests/conftest.py`).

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

- [COMMANDS.md](COMMANDS.md): every command and option
- [ARCHITECTURE.md](ARCHITECTURE.md): how the code is built
- [DEVELOPMENT_STATUS.md](DEVELOPMENT_STATUS.md): what works, what is known to be broken
- [CHANGELOG.md](CHANGELOG.md): what changed
- [RELEASING.md](RELEASING.md): how a release is made

## License

Forge-DL is open-source software licensed under the Apache License, Version 2.0.
The licence's full text is in [LICENSE](LICENSE), and the project's notice in
[NOTICE](NOTICE); every wheel and source package carries both.

Copyright 2026 APO G.

### Project Contact

For project-related, licensing, or contribution questions:

apocalypse1366@gmail.com
