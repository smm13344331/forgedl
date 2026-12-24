# Forge-DL CLI Commands

`forgedl` with no arguments opens the interactive dashboard (see README.md); with a
command, it runs that command. Every command that talks to the background service
uses the service's one IPC client (`forgedl.service.client`).

### `forgedl --version`

Print the installed version and exit, without running a command or looking for the
service. The version is read from the installed package, and its one source is
`pyproject.toml` (see RELEASING.md).

```
$ forgedl --version
forgedl 0.1.0
```

## Download Commands

### `forgedl download <URL>`

Download a file from a URL.

```bash
forgedl download https://example.com/file.zip

# Show live progress until the downloads finish
forgedl download https://example.com/file.zip --watch
```

With `--watch` (`-w`), Ctrl+C stops watching and the downloads go on in the
background. If the service closes the connection, the watch stops and says so.
The watch reads the service's event stream, the same one the dashboard reads: a
download's bar follows its progress, sent up to 10 times a second (the
`progress_interval_ms` setting, 100 to 200 ms, in `config.toml`), and it ends
when the download completes, fails, is cancelled or is removed.

### `forgedl retry <ID> [--all]`

Retry a failed or cancelled download.

- `--all, -a`: Retry all eligible failed/cancelled downloads
- `--yes, -y`: Skip confirmation prompt (for bulk operations)

```bash
# Retry a specific download
forgedl retry 123

# Retry all failed/cancelled downloads
forgedl retry --all
forgedl retry --all --yes
```

### `forgedl pause <ID> [--all]`

Pause a download that is pending or downloading.

- `--all, -a`: Pause all actively downloading downloads
- `--yes, -y`: Skip confirmation prompt (for bulk operations)

```bash
# Pause a specific download
forgedl pause 123

# Pause all active downloads
forgedl pause --all
forgedl pause --all --yes
```

### `forgedl resume <ID> [--all]`

Resume a paused download.

- `--all, -a`: Resume all eligible paused downloads
- `--yes, -y`: Skip confirmation prompt (for bulk operations)

```bash
# Resume a specific download
forgedl resume 123

# Resume all paused downloads
forgedl resume --all
forgedl resume --all --yes
```

### `forgedl cancel <ID>`

Cancel a download that is pending, downloading or paused.

```bash
forgedl cancel 123
```

### Which state each command accepts

| Command | Accepts a download that is | Puts it in |
|---------|----------------------------|------------|
| `pause` | pending, downloading | paused |
| `resume` | paused | downloading |
| `cancel` | pending, downloading, paused | cancelled |
| `retry` | failed, cancelled | pending |

A command given a download in another state is refused and changes nothing:
the command prints the service's error, naming the state, and exits 1.

```
$ forgedl pause 2
Error: Cannot pause download 2 in completed state
```

An ID with no download is refused the same way (`Download 2 not found`). The
interactive app shows the same error.

## Verification Commands

### `forgedl verify <ID> [--all]`

Verify a completed download's integrity.

- `--all, -a`: Verify all eligible downloads with existing destination files
- `--expected-sha256, -e`: Expected SHA-256 checksum for comparison
- `--yes, -y`: Skip confirmation prompt (for bulk operations)

```bash
# Verify a specific download
forgedl verify 123

# Verify with expected checksum
forgedl verify 123 --expected-sha256 abc123...

# Verify all downloads with existing files
forgedl verify --all
forgedl verify --all --yes
```

## Query Commands

### `forgedl list`

List all downloads.

```bash
forgedl list
```

### `forgedl info <ID>`

Show detailed information about a download.

```bash
forgedl info 123
```

## Cleanup Commands

### `forgedl flush [--all] [--completed]`

Delete download records from the database.

- `--all, -a`: Delete ALL download records regardless of status
- `--completed, -c`: Only delete completed, verified, cancelled, and failed downloads
- `--yes, -y`: Skip confirmation prompt

```bash
# Delete completed/failed/cancelled downloads
forgedl flush

# Delete all downloads (including pending/downlo
ding)
forgedl flush --all

# Delete specific completed downloads
forgedl flush --completed
```

## Service Commands

### `forgedl service start`

Start the background download service.

Options:
- `--timeout`, `-t`: Seconds to wait for the service to start (default 10)
- `--log-level LEVEL`: What the service's log keeps: `debug`, `info` (the default),
  `warning` or `error`. The log is `service.log` in the state folder
  (`$XDG_STATE_HOME/forgedl`, by default `~/.local/state/forgedl`), rotated at 1 MiB
  with five old files kept. Another level is refused with exit code 2.

```bash
forgedl service start --log-level debug
```

If the service cannot start, the command prints the service's own error (also in
`service.log` in the runtime folder, the service's standard error) and exits with
code 1, for example:

```
Error: Service exited with code 1: [Errno 20] Not a directory: '/home/user/data/forgedl' (log: /run/user/1000/service.log)
```

When the runtime folder's path is too long for the service's socket and no short
fallback folder can be used, the error names the socket path and the limit.

### `forgedl service stop`

Stop the background download service gracefully.

### `forgedl service restart`

Restart the background download service. It takes `--timeout` and `--log-level`, as
`service start` does: `forgedl service restart --log-level debug` brings a running
service back with a debug log.

### `forgedl service status`

Show the current service status. Its `CLI version` line is the installed version,
as `forgedl --version` prints it.

## Browser Commands

The browser extension for Firefox and the Chrome family (README.md, "Browser Extension").

### `forgedl browser install`

Install the browser extension in each installed browser (one whose profile folder exists or
whose program is on `PATH`):

1. It registers ForgeDL's helper with the browser: a manifest in the browser's folder for
   native messaging hosts names the helper (a small script in ForgeDL's data folder,
   `$XDG_DATA_HOME/forgedl/browser/`) and allows only ForgeDL's extension to start it.
2. It opens the extension. Firefox opens this version's signed extension file, and the user
   clicks Add. The Chrome family opens its extensions page, and the command says what to
   press, once: Developer mode, Load unpacked, and the extension's folder, which it names.

Options:
- `--browser`, `-b NAME`: only this browser: `firefox`, `chrome`, `chromium`, `brave`,
  `edge` or `vivaldi`. Give it again for another. An unknown name exits with code 2.
- `--no-open`: register the helper only.
- `--xpi FILE`: open this signed Firefox file in place of this version's.

The signed Firefox file is the one a release's wheel carries; else the one kept in
`$XDG_DATA_HOME/forgedl/browser/`; else the release's asset, fetched once and kept there.
When this version has none (a version not released, or not signed), the command says so and
how to load the extension in Firefox until it restarts (about:debugging). With no browser
found, it exits with code 1.

```
$ forgedl browser install -b firefox -b chromium
Registered ForgeDL's helper with Firefox: /home/user/.mozilla/native-messaging-hosts/forgedl.json
Registered ForgeDL's helper with Chromium: /home/user/.config/chromium/NativeMessagingHosts/forgedl.json

Firefox opens the signed extension: click Add (/home/user/.local/share/forgedl/browser/forgedl-0.1.0.xpi).

In Chromium's extensions page (chrome://extensions/):
  1. Turn on Developer mode.
  2. Click Load unpacked.
  3. Choose the folder /home/user/.local/lib/python3.12/site-packages/forgedl/browser/extension
```

### `forgedl browser uninstall`

Remove ForgeDL's helper from every browser, and the helper script. The extension itself is
removed in each browser's add-ons or extensions page.

## Bulk Operations Summary

| Command | Flag | Operations |
|---------|------|------------|
| `retry --all` | `-a` | Retry all FAILED/CANCELLED downloads with valid URLs |
| `resume --all` | `-a` | Resume all PAUSED downloads |
| `verify --all` | `-a` | Verify all downloads with existing files |
| `pause --all` | `-a` | Pause all actively DOWNLOADING downloads |

## Output Format

Bulk operations display:
1. Per-download results with status (submitted/resumed/verified/paused/skipped/failed)
2. Summary with counts for each result type

Example output for `forgedl retry --all --yes`:

```
Retrying eligible downloads...

ID 1: Submitted
ID 2: Skipped — already active
ID 3: Failed — missing source URL

Summary:
  Eligible: 3
  Submitted: 1
  Skipped: 1
  Failed: 1
```
