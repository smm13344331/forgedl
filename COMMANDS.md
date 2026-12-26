# ForgeDL commands

`forgedl` with no arguments opens the interactive app (see
[README.md](README.md#the-interactive-app)). With a command, it runs that command and
exits. This page lists every command and option that `forgedl --help` and
`forgedl COMMAND --help` show, and nothing more.

## The options of `forgedl`

| Option | What it does |
|--------|--------------|
| `--version` | Print the installed version, as `forgedl 0.1.0`, and exit. It runs no command and does not look for the service. The version's one source is `pyproject.toml` (see [RELEASING.md](RELEASING.md)). |
| `--install-completion` | Install tab completion of `forgedl`'s commands and options for the current shell. |
| `--show-completion` | Print that completion script, to copy it or change how it is installed. |
| `--help` | Print the commands and exit. Every command takes `--help` as well. |

## The commands

| Command | What it does |
|---------|--------------|
| [`download`](#forgedl-download) | Add one download, or one per line of a URL file, to the service |
| [`list`](#forgedl-list) | Show every download record |
| [`info`](#forgedl-info) | Show one download in detail |
| [`flush`](#forgedl-flush) | Delete download records (not the files) |
| [`pause`](#forgedl-pause) | Pause a pending or downloading download, or every downloading one |
| [`resume`](#forgedl-resume) | Resume a paused download, or every paused one |
| [`cancel`](#forgedl-cancel) | Cancel a pending, downloading or paused download |
| [`retry`](#forgedl-retry) | Start a failed or cancelled download again, or every one |
| [`verify`](#forgedl-verify) | Check a download's file and record its SHA-256, or every one's |
| [`service start`](#forgedl-service-start) | Start the background service |
| [`service stop`](#forgedl-service-stop) | Stop the background service |
| [`service restart`](#forgedl-service-restart) | Stop the service and start it again |
| [`service status`](#forgedl-service-status) | Say whether the service runs, and how it is |
| [`browser install`](#forgedl-browser-install) | Register the browser extension's helper with each installed browser, and open the extension |
| [`browser uninstall`](#forgedl-browser-uninstall) | Remove the helper from every browser |

Every command but `service` and `browser` works through the background service. `download` starts
the service when it is not running. The others need it running; without it they print
`Error: Service is not running. Start the background service first.` and exit 1.

### Exit codes

| Code | When |
|------|------|
| 0 | The command did what it was asked; `verify` and `verify --all`: every file checked passed. |
| 1 | An error: the service is not running or refused the command, the service's answer could not be read, a download could not be added, a URL file is wrong, the service could not start or stop, a verification failed (`verify --all`: one or more). |
| 2 | The command line is wrong: an unknown option, a missing argument, a value of the wrong type, a `--log-level` it does not know. |

## Downloads

### `forgedl download`

```
forgedl download [OPTIONS] [URL]
```

Add downloads to the background service, which runs them. The command starts the
service when it is not running, and returns once the service has taken the downloads.

| Argument or option | What it does |
|--------------------|--------------|
| `URL` | The HTTP or HTTPS URL to download. |
| `-o`, `--output PATH` | The file to save it to, or a folder that exists to save it in. Only with a single URL. |
| `-i`, `--input-file PATH` | A text file of URLs, one per line. Empty lines and lines starting with `#` are skipped. |
| `-w`, `--watch` | Show each download's progress until every one has finished. |

```bash
forgedl download https://example.com/file.zip
forgedl download https://example.com/file.zip -o ~/Downloads/file.zip
forgedl download https://example.com/file.zip -o ~/Downloads
forgedl download -i urls.txt
forgedl download https://example.com/file.zip --watch
```

- Give a URL or `--input-file`, not both and not neither; `--output` with
  `--input-file` is refused. Each of these prints an error and exits 1.
- A URL that is not HTTP or HTTPS is refused. In a URL file, one such line refuses the
  whole file before anything is added: `Error: Invalid URL on line(s): 3`.
- Without `--output`, the file is named after the URL's last path segment
  (`file.zip`), or `download.bin` when the URL has none, in the folder the command
  runs in, as with `-o .`. A folder of that name in the way is refused
  (`Destination is a folder, not a file`), as in the interactive app; the file is
  never saved inside it (#77).
- A relative `--output` path is resolved against the folder the command runs in,
  never the folder the service was started from; an absolute one is used as given. A
  path that starts with `~/` names your home folder and one that starts with `~user/`
  that user's, also when the shell leaves the `~` as written (`--output=~/file.zip`).
  Any other path that starts with `~` is a name like any other, as in the shell:
  `-o ~tmp.bin` saves `~tmp.bin` in the command's folder, unless a user is named
  `tmp.bin`. The service gets the absolute path, and `list` and `info` show it (#37).
- Run from a folder that was deleted under the shell, without `--output` or with a
  relative one, the command adds nothing and exits 1 with one line,
  `Error: The current folder no longer exists: run from a folder that exists, or give
  -o an absolute path.`, before it starts the service; an absolute `--output` still
  works (#90). The interactive app's `download`, with URLs or `-i FILE`, says the
  same line once and adds nothing (#104).
- The command prints one line per URL: `Submitted ID 3: URL → PATH`, with the absolute
  path, or `Failed` with the reason. If any URL failed, it exits 1, and `--watch` does
  not start.
- A destination that already holds a non-empty file is not overwritten: unless the
  download can resume that file (it has the server's ETag or Last-Modified), it fails
  with `File already exists and cannot be safely resumed: PATH`, which `info` shows.
- No two downloads that may still write a file save to one destination (#41). While a
  download is pending, downloading or paused, an `--output` that names its file is
  refused: `Failed URL: PATH is already the destination of download 3 (pending)`, and
  the command exits 1. A file name taken from the URL (without `--output`, with an
  `--output` folder, and for each URL of `--input-file`) that such a download holds
  is saved under the first free numbered name instead, and a line under its
  `Submitted` line says so: `/home/me/setup.bin is already the destination of
  download 3 (pending): saved as setup (1).bin`. So two URLs of one name in a URL file, or one
  URL twice, save two files. Once the other download has ended, its file is in the
  way as above.
- An `--output` that names a folder that exists saves the file in it, under the name
  it would get without `--output`: `-o ~/Downloads` saves `~/Downloads/file.zip`, and
  the `Submitted` line, `list` and `info` name that file. A file of that name already
  in the folder is treated as above (#54).

With `--watch` (`-w`), Ctrl+C stops watching and the downloads go on in the
background. If the service closes the connection, the watch stops and says so; when a
`service stop` closed it, it names the downloads the stop paused, as
`Paused, not running: ID 1`, which `forgedl resume` continues once a service runs
again (#90). The watch reads the service's event stream, the same one the interactive app reads: a
download's bar follows its progress, sent up to 10 times a second (the
`progress_interval_ms` setting, 100 to 200 ms, in `config.toml`), and it ends when the
download completes, fails, is cancelled or is removed. A download in chunks moves the
bar as its chunks write, not only when one ends, and its speed is the one the service
measures over the last second, shown from the first bytes (#42). A download whose
bytes stop, as when its server holds the connection and sends nothing, shows
`0 bytes/s` about a second after its last bytes (#90); one whose bytes come in
bursts seconds apart keeps their speed between them, until twice the longest wait
between them has passed with none. Bursts that each arrive in several blocks, as
128 KiB at 1 MiB/s every 2 s, keep it from their third burst on, as the wait after
the first could be a stall (#103). A stall is no such wait: bytes that stop again
within a second of a stall's end show `0 bytes/s` a second after them, and the speed
of the bytes after a stall leaves the stall out, as a download's first bytes do
(#103). A download in one
stream (a server without byte ranges, a compressed or a chunked answer) moves the bar
as it arrives too, with no total until it completes when the server gave no size; a
completed download's bar ends on its file's size at 100%, a file of 0 bytes at
`0/0 bytes` and 100% (#90). A download that fails, or whose
record is removed, ends as `ID 1: FAILED:` and the reason, in red. One cancelled, from
this terminal or another (`forgedl cancel 1`), ends as `ID 1: CANCELLED`, in grey, as a
cancel is no failure. The watch stops once every download's bar has ended, and exits
0 however they ended.

## Queries

### `forgedl list`

```
forgedl list
```

Show every download record as a table: its ID, its status, its integrity (`✗` its
last verify failed, `✓` verified, `?` completed but not verified, `-` otherwise), the
bytes downloaded, the total, and the destination. A destination, an absolute path,
too long for its column wraps after a `/`, so its file name is whole on its own line
when it fits, and no part of it is cut (#90). With no records it prints
`No downloads found.` A verify, or `verify --all`, that fails replaces an earlier
pass: the download shows `failed` and `✗`, never `✓`, until a verify passes again.

A running download shows the bytes it has so far, as the watch does (one in chunks,
the bytes its chunks have written); a paused or failed one in chunks, the bytes its
chunk files hold, as the app does; a completed one shows its file's size as both its
bytes downloaded and its total.

### `forgedl info`

```
forgedl info DOWNLOAD_ID
```

Show one download: its ID, URL, destination, status, bytes downloaded (so far, while
it runs, or the bytes its chunk files hold, as `list` shows them), total (`Unknown`
when the server did not say and the download has not completed; a completed
download's total is its file's size), its error (`None` when it has none), and when
it was created and last updated (a verify that changed its
result, as one that failed a changed file, updates it). A verified download also
shows when it was verified, its SHA-256 and size (`Actual size: 0 bytes` for an empty
file, #90), and whether it matched an expected checksum. One whose last verify failed shows `Status: FAILED` under `Verification:`,
the verification error, the expected SHA-256 the download keeps, if it has one
(`Expected SHA-256: ...`, the one the next verify compares with, so a mistyped one
shows here), and when a verify last passed, if one did (`Last passed: ...`). It
never says `VERIFIED` and never shows an earlier pass's SHA-256 and size as the
file's, whether `verify` or `verify --all` failed it. One no verify has checked shows
`Verification: Not performed`. The times are the local date and time, as
`2026-12-24 18:05:29`, and `Unknown` when the service has none.

An ID with no download prints `Download ID 7 not found.` and exits 1.

## Changing a download

### Which state each command accepts

| Command | Accepts a download that is | Puts it in |
|---------|----------------------------|------------|
| `pause` | pending, downloading | paused |
| `resume` | paused | downloading |
| `cancel` | pending, downloading, paused | cancelled |
| `retry` | failed, cancelled | pending |

A command given a download in another state is refused and changes nothing: the
command prints the service's error, naming the state, and exits 1.

```
$ forgedl pause 2
Error: Cannot pause download 2 in completed state
```

An ID with no download is refused the same way (`Download 2 not found`). The
interactive app shows the same error.

### The `--all` forms

`pause`, `resume`, `retry` and `verify` take `--all` (`-a`) in place of an ID, and act
on every download that fits. Without an ID or `--all` they print
`Error: Either provide a download ID or use --all` and exit 1.

Without `--yes` (`-y`) an `--all` form asks first (#50). It prints its one-line
description and a question, and acts only on a yes; the downloads are not listed:

```
$ forgedl pause --all
This will pause all actively downloading downloads.
Pause them? [y/N]: n
Nothing was done.
```

- `y` or `yes` acts.
- `n`, `no` or an empty answer (the default) changes nothing: the command prints
  `Nothing was done.` and exits 0.
- An answer cut short (Ctrl-D or Ctrl-C) changes nothing and exits 1.
- With no terminal to ask in (standard input is a pipe, a file or a script's), it asks
  nothing and changes nothing. It prints `Error: Nothing was done: there is no
  terminal to ask in. Use --yes to pause them without asking.` and exits 1.
- With the service not running it says so before it asks, and exits 1.

`--yes` acts without asking, as a script needs. [`flush`](#forgedl-flush) asks the
same way.

Each `--all` command prints one line per download it looked at, then a summary:

```
$ forgedl retry --all --yes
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

### `forgedl pause`

```
forgedl pause [OPTIONS] [DOWNLOAD_ID]
```

Pause a download that is pending or downloading. Its chunk files are kept, and
`resume` goes on from them.

- `-a`, `--all`: pause every download that is downloading, as `pause` pauses one: its
  transfer stops and it is counted under Paused. It leaves a pending one to start.
- `-y`, `--yes`: with `--all`, act without asking (see [the `--all` forms](#the---all-forms)).

### `forgedl resume`

```
forgedl resume [OPTIONS] [DOWNLOAD_ID]
```

Resume a paused download. The chunks it finished are kept, and an unfinished chunk
goes on after the bytes it kept, when the server's file has not changed (see
[ARCHITECTURE.md](ARCHITECTURE.md#55-resuming-a-download)). A download paused in one
stream from a server with no byte ranges and no ETag or Last-Modified starts over, as
`retry` starts it: its partial file is written over once the server sends the file.

A download whose destination another pending, downloading or paused download saves to
is not resumed: `Cannot resume: PATH is already the destination of download 4
(pending)`, and the command exits 1 (#41).

- `-a`, `--all`: resume every paused download. One already running is skipped
  (`already active`), and so is one whose destination another download holds, with
  that reason.
- `-y`, `--yes`: with `--all`, act without asking (see [the `--all` forms](#the---all-forms)).

### `forgedl cancel`

```
forgedl cancel DOWNLOAD_ID
```

Cancel a download that is pending, downloading or paused. Its record stays, as
cancelled, with the error `Cancelled by user`, and `retry` can start it again. A
running download stays cancelled once its transfer has stopped, with the bytes it
had (#38).

### `forgedl retry`

```
forgedl retry [OPTIONS] [DOWNLOAD_ID]
```

Start a failed or cancelled download again. It goes back to pending and is started at
once. It downloads the file again, so it drops what a verify recorded of the file it
had: a failed verify's error, and the time, SHA-256 and size of a passing one. `list`
and `info` show the new file as not verified until a verify of it, and that verify
does not compare it with the old file's SHA-256 or size, so a file the server changed
passes. An expected SHA-256 given to `verify -e` stays, and the next verify compares
with it.

A destination that holds a non-empty file the download cannot resume (it has no ETag
or Last-Modified from the server) is not overwritten: the retry is refused with
`Cannot retry: destination file 'NAME' exists and cannot be safely resumed. Delete or
rename the file to retry.`, and exits 1. The partial file the download wrote itself,
as one cancelled or cut part-way leaves it (its size is the bytes the download
recorded), is not refused: the retry starts the file over, writing over it once the
server sends the file. Until then the file stays, so a retry whose link no longer
serves (a 404) fails and leaves the file as it was. A retry
whose destination another pending, downloading or paused download saves to is
refused: `Cannot retry: PATH is already the destination of download 4 (pending)`
(#41).

- `-a`, `--all`: retry every failed or cancelled download. One with no URL fails, and
  one already running, whose destination cannot be resumed, or whose destination
  another download holds (one retried before it among them, say) is skipped.
- `-y`, `--yes`: with `--all`, act without asking (see [the `--all` forms](#the---all-forms)).

### `forgedl verify`

```
forgedl verify [OPTIONS] [DOWNLOAD_ID]
```

Check a download's file and record the result. The download must not be pending,
downloading, paused or verifying: such a one is refused with `Cannot verify download
in paused state; ...` (naming its state), left as it was, and the command exits 1. A
failed download is checked, as the file it wrote may be whole, unless it failed with
`File already exists and cannot be safely resumed`: a file it did not write was at its
destination (another download's, one put there by hand), so it wrote none, and that
file is never taken as its own. It is refused with `Cannot verify download N: it
failed before writing a file of its own (File already exists ...)`, left failed with
nothing recorded, and the command exits 1; `retry` downloads its file once the other
file is moved or deleted. The check:

1. the file exists, is a file (a folder, such as one refused as the destination, is
   `Destination is not a file: PATH`, with no size), can be read and is not empty,
   unless the download's file has 0 bytes (a server's 200 with `Content-Length: 0`):
   such an empty file is the download's, and is checked as any other
   (`Destination file is empty` otherwise);
2. its SHA-256 is computed;
3. its size is the download's size, when that is known, or else the size its last
   passing verify recorded;
4. with `--expected-sha256` (or one given to an earlier verify), the SHA-256 must be
   that one; without, it must be the one its last passing verify recorded, if any.

A file that passes makes the download verified, with its SHA-256, its size and the
time; `info` and `list` show them. A pass that finds the file as the last pass
recorded it changes nothing: `info`'s Verified at and Updated stay that pass's.
One that fails makes the download failed, with the
reason in its verification error, prints the file's size and SHA-256 when it could
read them, and exits 1. That failure replaces an earlier pass: `list` shows `✗` and
`info` `Status: FAILED` with the reason (see [`list`](#forgedl-list) and
[`info`](#forgedl-info)). A failed verify never writes the file's size or SHA-256
into the download: the next verify compares with the ones the last passing verify
recorded. The reasons:

- `Size mismatch: expected N bytes, the file has M`: the file is smaller or larger
  than the download;
- `SHA-256 checksum mismatch`: the SHA-256 is not the expected one, which is printed
  under the file's;
- `SHA-256 changed since the last verify`: the file changed since a verify passed;
  the stored SHA-256 is printed under the file's. To take the new file as the right
  one, verify it with its `--expected-sha256`.

- `-e`, `--expected-sha256 TEXT`: the SHA-256 the file must have, 64 hexadecimal
  characters in upper or lower case. Another value is refused with
  `Invalid expected SHA-256: must be 64 hexadecimal characters`. The download keeps
  it, in lower case, even when the verify fails, and a later verify without one
  compares with it until another is given; `info` shows it after a failed verify.
- `-a`, `--all`: verify every download that is completed, verified, failed or
  cancelled, with the same checks, recorded as `verify` records them. A download that
  passes is made verified, and its earlier verification error is cleared; one that
  fails any check (a missing, empty or unreadable file, a folder, a size or SHA-256
  that is not the download's) is made failed with the reason, as above, so `list` and
  `info` show it failed even when a verify passed it before. It
  names each download that failed and why, and exits 1 when one or more failed. A
  failed or cancelled download with no file of its own at its destination has nothing
  to check: it is listed as `Skipped — the download failed and has no file` (or
  `was cancelled`), left as it was, and does not make the command exit 1. That is one
  with nothing there, such as a 404 or one cancelled before it wrote a file, one whose
  destination is a folder (`... and its destination is not a file`) and one that left
  an empty file, as when the server closed before the first byte
  (`... and its file is empty`); a download of 0 bytes is checked, and its empty file
  passes. One that failed with `File already exists` is skipped too, whatever is at
  its destination (`Skipped — the download failed before writing a file of its own`).
  A completed or verified download whose file is gone is a missing file, and
  fails, and one whose file is empty (when the download has more than 0 bytes) is an
  error. A download a verify failed after it completed, or after a verify passed it,
  had a file of its own: it is checked again, never skipped, so a file still gone is
  still a missing file. Its summary counts the verified, the
  checksum mismatches (an expected or a stored SHA-256), the size mismatches, the
  missing files, the files that cannot be read, the ineligible downloads, the
  skipped ones with no file and the errors.
- `-y`, `--yes`: with `--all`, act without asking (see [the `--all` forms](#the---all-forms)).

```bash
forgedl verify 3
forgedl verify 3 --expected-sha256 9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08
forgedl verify --all --yes
```

## Records

### `forgedl flush`

```
forgedl flush [OPTIONS]
```

Delete download records from the database. The downloaded files stay on disk.

- With no option, or `-c` (`--completed`): delete the records that are completed,
  verified, cancelled or failed.
- `-a`, `--all`: delete every record, those of pending, downloading and paused
  downloads too; it prints a warning first. It cancels each running or queued
  download first, and deletes the records once their transfers have stopped, so no
  download goes on without its record (#50).
- `-y`, `--yes`: delete without asking.

Without `--yes` the command lists up to five of the records it is about to delete and
asks first, as [the `--all` forms](#the---all-forms) do; only a yes deletes:

```
$ forgedl flush
About to delete 2 download records.
  ID 1: completed
  ID 3: failed
Delete them? [y/N]: y
Deleted 2 download records.
```

A no or an empty answer prints `Nothing was done.` and exits 0. With no terminal to
ask in it deletes nothing, says `Use --yes to delete them without asking.` and exits
1 (#50).

Each record deleted takes its chunk files with it, those of a failed, cancelled or
paused download too. When a download it cancelled has not stopped within 10 seconds,
it deletes no record, prints `Error: Download N did not stop within 10 s of being
cancelled, so no record was deleted; try again` and exits 1; the downloads it
cancelled stay cancelled.

`--all` with `--completed` is refused, and exits 1. With nothing to delete it prints
`No downloads to delete.` and asks nothing. When the list of records cannot be read
it prints the error, as `Error: Failed to retrieve download history`, deletes nothing
and exits 1.

## The service

The background service runs the downloads. It is one process per user, and goes on
after the command or the app that started it has ended. See
[README.md](README.md#the-background-service) for where its files are.

### `forgedl service start`

```
forgedl service start [OPTIONS]
```

Start the background service. If it is already running, the command says so and
starts no other.

- `-t`, `--timeout FLOAT`: how many seconds to wait for the service to start (default
  10, more than 0; 0 or less, `nan` and `inf` are refused with exit code 2 before any
  start).
- `--log-level LEVEL`: what the service's log keeps: `debug`, `info` (the default),
  `warning` or `error`. The log is `service.log` in the state folder
  (`$XDG_STATE_HOME/forgedl`, by default `~/.local/state/forgedl`), rotated at 1 MiB
  with five old files kept. Another level is refused with exit code 2.

```bash
forgedl service start --log-level debug
```

If the service cannot start, the command prints the service's own error (also in
`service.log` in the runtime folder, the service's standard error) and exits 1, for
example:

```
Error: Service exited with code 1: [Errno 20] Not a directory: '/home/user/data/forgedl' (log: /run/user/1000/service.log)
```

When the runtime folder's path is too long for the service's socket and no short
fallback folder can be used, the error names the socket path and the limit.

### `forgedl service stop`

```
forgedl service stop [OPTIONS]
```

Ask the service to stop, and wait for it to go.

- `-t`, `--timeout FLOAT`: how many seconds the service lets its running downloads
  finish (default 5, 0 or more; `inf` and `nan` are refused with exit code 2, as a
  negative number is). It then pauses the rest and exits. The command waits
  that long and up to 30 seconds more for the service to go, since pausing many
  downloads takes seconds on a busy machine; it ends as soon as the service has
  gone, and a service that still runs but answers nothing, as one stopped with
  `kill -STOP`, has not gone. A stop sent while another one waits can shorten the
  service's wait, never lengthen it: `forgedl service stop -t 0` stops a service
  that a `service stop -t 30` still waits on at once.

While the service waits it starts no download: `download`, `resume`, `retry` and
their `--all` forms are refused with `The service is stopping and starts no download;
try again once it has stopped`. `pause` and `cancel` still work.

A download the stop paused goes on with `forgedl resume ID` once a service runs
again; the service does not resume it by itself. When the service is still running
at the end of the wait, the command prints `Error: Service did not stop within
timeout.` and exits 1. When the service is not running, it says so and exits 0.

### `forgedl service restart`

```
forgedl service restart [OPTIONS]
```

Stop the service if it runs, then start a new one. It never starts a second service
while the first is still running.

- `-t`, `--timeout FLOAT`: how many seconds to wait for each step (default 10, 0 or
  more): the stop, as `service stop --timeout` (the command waits up to 30 seconds
  more for the service to go), then the new service's start, which waits at least 10
  seconds, as `service start`, so `-t 0` pauses running downloads at once and still
  starts the new service.
- `--log-level LEVEL`: as for `service start`: `forgedl service restart --log-level
  debug` brings a running service back with a debug log.

As with `service stop`, a download still running when the stop's wait ends is
paused, and `forgedl resume ID` goes on with it on the new service. A restart is how
a change to `config.toml` takes effect.

### `forgedl service status`

```
forgedl service status
```

Say whether the service runs:

- `RUNNING`, with its process ID, whether it holds its lock, how many downloads it is
  running, and that it answered;
- `STOPPING`, while a `service stop` or `service restart` waits for its running
  downloads: its process ID, how many downloads it is running, how many seconds
  more it waits for them before it pauses the rest, and that
  `forgedl service stop -t 0` pauses them now;
- `STOPPED`, when nothing listens on its socket;
- `UNRESPONSIVE`, when its socket accepts a connection but the service does not
  answer, with the error and whether the socket file exists.

Each ends with the `CLI version` line, the installed version, as `forgedl --version`
prints it.

## The browser extension

The browser extension for Firefox and the Chrome family (README.md, "Browser Extension").

### `forgedl browser install`

```
forgedl browser install [OPTIONS]
```

Install the browser extension in each installed browser (one whose profile folder exists or
whose program is on `PATH`):

1. It registers ForgeDL's helper with the browser: a manifest in the browser's folder for
   native messaging hosts names the helper (a small script in ForgeDL's data folder,
   `$XDG_DATA_HOME/forgedl/browser/`) and allows only ForgeDL's extension to start it.
2. It opens the extension. Firefox opens this version's signed extension file, and the user
   clicks Add. The Chrome family opens its extensions page, and the command says what to
   press, once: Developer mode, Load unpacked, and the extension's folder, which it names.

- `-b`, `--browser NAME`: only this browser: `firefox`, `chrome`, `chromium`, `brave`,
  `edge` or `vivaldi`. Give it again for another. An unknown name exits with code 2.
- `--no-open`: register the helper only.
- `--xpi FILE`: open this signed Firefox file in place of this version's.

The signed Firefox file is the one a release's wheel carries; else the one kept in
`$XDG_DATA_HOME/forgedl/browser/`; else the release's asset, fetched once and kept there.
When this version has none (a version not released, or not signed), the command says so and
how to load the extension in Firefox until it restarts (about:debugging). With no browser
found, it exits with code 1.

A Chrome-family browser installed as a snap (Ubuntu's Chromium is one) runs no helper from
outside its snap, so the command does not register the helper with it and says so; with no
other browser left, it exits with code 1. A browser installed as a Flatpak is not found.
See README's [Installing It](README.md#installing-it).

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

```
forgedl browser uninstall
```

Remove ForgeDL's helper from every browser, and the helper script. The extension itself is
removed in each browser's add-ons or extensions page.
