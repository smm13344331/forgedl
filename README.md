# Forge-DL

A simple, reliable HTTP/HTTPS command-line download manager for Linux with a live CLI dashboard.

## Features

- HTTP and HTTPS downloads
- Resume support with HTTP range requests
- Automatic retries with exponential backoff
- Optional bandwidth limiting
- SQLite download history
- TOML configuration
- **Live CLI Dashboard** - Real-time terminal interface with Rich
- Real-time progress display and download management

## Installation

```bash
# Basic installation
python -m venv .venv
source .venv/bin/activate
python -m pip install -e .
```

To run the tests with [uv](https://docs.astral.sh/uv/), use `uv run --extra dev pytest`. It installs the project and
its dev tools from `uv.lock` and runs the tests.

## Usage

### CLI Dashboard (Default)

Running `forgedl` without arguments launches an interactive CLI dashboard that:
- Connects to a background download service
- Displays active downloads in real-time
- Allows download management through keyboard controls
- Shows download status, progress, speed, and ETA

```bash
# Launch the CLI dashboard
forgedl
```

**Dashboard Features:**
- View and monitor active downloads
- See download counts (Active, Completed, Paused, Failed)
- Add new downloads via URL input
- Pause, resume, cancel, or retry downloads
- View detailed download information
- Adjust settings without stopping downloads
- Access help at any time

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
```

Database: `~/.local/share/forgedl/downloads.db`

## Dashboard Keyboard Controls

```
D     - Add new download (enter URL)
P     - Pause selected download
R     - Resume selected download
C     - Cancel selected download
V     - Verify completed download
I     - Show download information
J/K   - Navigate downloads up/down
Enter - Show chunk details
Q     - Exit dashboard
```

## How It Works

### Architecture

Forge-DL uses a client-server architecture:

1. **CLI Dashboard** - The interactive terminal interface
2. **Background Service** - Manages downloads independently
3. **IPC** - Unix domain socket communication between client and service
4. **Database** - SQLite persistence for download state
5. **Download Engine** - Handles actual HTTP downloads with chunked parallelism

### Service Lifecycle

When you run `forgedl`:

1. The application starts a background **download service** automatically
2. The dashboard connects to the service via IPC (Unix domain socket)
3. The service manages downloads while the dashboard provides the interface
4. You can quit the dashboard without stopping downloads - the service continues running
5. Use `forgedl service stop` to explicitly shut down the service

The service's sockets live in `$XDG_RUNTIME_DIR` (or `~/.cache/forgedl`). A Unix socket
path must be shorter than 108 bytes, so when that folder's path is too long the sockets
go to a private folder instead, `/tmp/forgedl-<uid>` (mode 0700, owned by you; under
`$TMPDIR` if `/tmp` cannot be used), where the service and every client find them. If the
service cannot start, `forgedl service start` prints its error, which is also in
`service.log` in the runtime folder.

### Service Commands

```bash
# Check service status
forgedl service status

# Start the service
forgedl service start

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

The rules ruff checks (`E4`, `E7`, `E9`, `F`, `I`, `UP`, `B`) are set in
`[tool.ruff.lint]` of `pyproject.toml`; the whole tree passes them.

### Continuous integration

GitHub Actions runs `.github/workflows/ci.yml` on every pull request and every push to
`main`, on Ubuntu with Python 3.10 (the oldest Python ForgeDL supports) and the newest
stable Python. Each run:

1. installs the project and its dev tools from `uv.lock` (`uv sync --locked --extra dev`);
2. runs `ruff check .`;
3. runs the test suite, the pseudo-terminal tests in `tests/test_interactive_pty.py`
   included, with `pytest --ignore=tests/test_dashboard.py`, in the runner's own
   temporary folder. The legacy dashboard's tests are left out because they do not pass
   yet.

## Documentation

For detailed command documentation, see [COMMANDS.md](COMMANDS.md).

For architecture details, see [ARCHITECTURE.md](ARCHITECTURE.md).

## License

Forge-DL is open-source software licensed under the Apache License, Version 2.0.

Copyright 2026 APO G.

### Project Contact

For project-related, licensing, or contribution questions:

apocalypse1366@gmail.com