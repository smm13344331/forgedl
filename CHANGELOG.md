# Changelog

The upstream history up to 93e4ca3 (version 0.1.0, never released or tagged) has no
entry here: the entries start with this fork's first change (#1).

Every notable change to ForgeDL is written here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and ForgeDL follows
[Semantic Versioning](https://semver.org/spec/v2.0.0.html). Every pull request adds
its line under Unreleased; [RELEASING.md](RELEASING.md) says how, and how a release
is made.

## [Unreleased]

### Added

- GitHub Actions runs ruff and the test suite on Python 3.10 and the newest stable
  Python for every pull request and every push to `main` (#9).
- The service writes a rotated log, `service.log` in `$XDG_STATE_HOME/forgedl`, and
  `service start` and `service restart` take `--log-level`; an error or a dropped
  event is logged instead of swallowed (#8).
- `forgedl --version` prints the installed version, written only in `pyproject.toml`;
  this changelog and `RELEASING.md`; dependencies as ranges whose lower bounds a CI
  job tests; weekly Dependabot updates of `uv.lock` and the GitHub Actions (#18).
- A browser extension for Firefox and the Chrome family sends downloads to the
  service through a native messaging helper that `forgedl browser install` registers:
  a right-click "Download with ForgeDL", a switch for the browser's own downloads, a
  popup with Pause and Resume, the site's login passed after a one-time yes and kept
  in memory only, and each release signed for Firefox by CI (#22).

### Changed

- `uv.lock` is committed, and the tests run with `uv run --extra dev pytest` (#1).
- ruff's rules are pinned in `pyproject.toml`, and the code passes them (#12).
- The service sends the dashboard one typed, versioned event stream (#4).
- The configuration is read with `tomllib` (`tomli` before Python 3.11) and written
  with `tomli-w`, in place of the unmaintained `toml` package (#10).
- The CLI and the dashboard share one client API, `forgedl.api`, and the service no
  longer imports `cli.py` (#6).
- The service sends a download's progress as it happens, up to 10 times a second
  (`progress_interval_ms`), with the chunks that changed (#5).
- The dashboard runs its service I/O on asyncio instead of threads (#7).
- `ARCHITECTURE.md` describes the code as it is, with what is not built under
  Planned; `DEVELOPMENT_STATUS.md` says what works, what is known to be broken and
  how many tests there are; `README.md` and `COMMANDS.md` document every command and
  option `forgedl --help` shows (#11).

### Removed

- The legacy dashboard; one IPC client is left, in `forgedl.service` (#3).

### Fixed

- The test suite finishes: socket timeouts, a 60-second limit for each test and
  fixed tests (#19).
- A download from a server that compresses its answers no longer fails at the range
  probe (#13).
- The service starts when its runtime path is too long for a Unix socket,
  `service start` prints why a start failed, and the tests stop every service they
  start (#14).
- `pause`, `resume`, `cancel` and `retry` refuse a download in a state that does not
  allow them and change nothing; `pause` turned a completed download to paused (#15).
- An unfinished chunk resumes after the bytes it kept, and a retry that kept new
  bytes does not use up the retries (#43).
- Chunk files follow `XDG_DATA_HOME`, in the database's data folder (#43).
- A connection error names the host, the port and the cause, not aiohttp's
  `ssl:default` (#43).
- The dashboard's bar is 20 cells and full at 100%, and only a downloading download
  shows a speed (#16).
- The CLI prints its help and hints as written: no `[]`, no `<bool>`, and a `[hd]`
  in a URL or a file name is kept (#17).
- A download paused with its chunk files under the home folder moves them to the
  current chunk folder on resume and leaves none behind (#43).
- The CLI prints a file name or another value that ends in a backslash with one
  backslash, not two: `-o back\` showed `back\\` (#44).
- `info` shows Created and Updated as a local date and time, as it shows Verified
  at, not as Unix seconds (#44).
- The interactive app prints a value that ends in a backslash with one backslash, as
  the CLI does: a download saved as `back\` showed `back\\` in `list` and `info`
  (#58).
- The interactive app's `list` gives a total it does not know as `Unknown`, as the
  CLI's `info` does: a download that failed before its size came showed
  `0/None bytes` (#58).
- The browser extension's popup shows the downloads being fetched and the newest
  when ForgeDL holds more than one message to the browser can carry (1 MiB, some
  3,500 downloads), and says how many older ones it leaves out; it stayed empty, with
  no error (#61).
- `forgedl browser install` no longer says it registered the helper with a
  Chrome-family browser installed as a snap, such as Ubuntu's Chromium, which reads
  no manifest outside its snap and cannot start the helper: it says so instead, and
  README names the snap and Flatpak limit (#61).
- The test that progress reaches the client within 250 ms judges the 95th percentile
  of the changes it measures, with a ceiling of 1 s for the slowest, so one slow
  sample on a busy shared CI runner no longer fails it (#52).
- `verify` of a file larger than its download reports a size mismatch and exits 1; it
  wrote the file's size into the record, above its total, and from then on `list`,
  `info`, `flush` and the app failed for every download. A record with more bytes
  than its total is read capped at its total, with a warning, so it blocks no other,
  and `flush` reports a list it could not read as an error, not as
  `No downloads to delete.` (#35).
- `verify` and `verify --all` fail a file smaller than its download with a size
  mismatch, and, with no expected SHA-256, a file whose SHA-256 changed since its last
  passing verify; both passed, and wrote the file's size and SHA-256 into the record.
  A failed verification no longer writes them, `verify --all` names each failure and
  why and marks the download failed as `verify` does, and every failed verification
  exits 1: a checksum mismatch exited 0. `list` and `info` show a download whose last
  verify failed as failed (`✗`), not verified (#36).
- The browser extension's popup counts every download being fetched, and adds up
  their speed, also those its list leaves out: with 3,600 downloading at once it said
  `3600 downloads · 3428 active`. Its list fits those being fetched before those
  waiting for a free slot, so a few running ahead of thousands queued are no longer
  pushed out by the newest queued (#61).
- The browser extension's popup changes its rows in place when progress comes, up to
  five times a second, so a row's Pause or Resume button stays the same while its
  download is listed: it drew every row anew, and a click whose press and release
  fell on either side of a redraw was lost. Its end-to-end test in Chromium failed
  at random for the same reason, when the list was redrawn between finding the
  button and clicking it (#94).
- `verify --all` skips a failed or cancelled download with no file, such as a 404,
  and names it `Skipped`, not `Missing file`: such a download made it exit 1 although
  every file it checked passed. A completed download whose file is gone still fails
  (#59).
- In a colour terminal, the hint after `download` shows every `<ID>` in the same
  cyan: Rich's highlighter read the text from the first `<` to the last `>` as one
  tag, so `forgedl pause <ID>` showed `<ID` in bold and `forgedl cancel <ID>` only
  its `>` (#59).
- `verify --help` says that the download keeps an `--expected-sha256`, even one
  whose verify failed, and that a later verify without one compares the file with
  it; it said such a verify compares with the SHA-256 of the last passing verify, so
  a mistyped one that kept failing an unchanged file looked like a bug (#59).
- `cancel` of a running download leaves it cancelled, with `Cancelled by user`, and
  `retry` starts it again; its task ended by writing it paused, over the cancel, and
  `retry` then refused it (#38).
- The interactive app's `clear` empties the output area, as Ctrl+L does: it left the
  answers there and added `Output cleared.` under them (#66).
- The interactive app's `verify` of a file that fails says why, with the file's size
  and SHA-256, and its `info` shows the download's verification, as the CLI's `verify`
  and `info` do: a truncated, changed or missing file printed
  `Error verify download #N: None` (#66).
- `service stop` and `service restart` succeed while a download runs: their
  `--timeout` goes to the service, which lets running downloads finish that long
  (5 s by default for `stop`, 10 s for `restart`), then pauses the rest and exits,
  and the CLI waits for it that long and a little more. The service waited 30 s
  whatever the timeout, so the CLI gave up first, exited 1 and left `status`
  saying `UNRESPONSIVE`, and `restart` started no service. A paused download goes
  on with `forgedl resume ID`, and a stop on a signal waits 5 s too (#39).
- `download URL -o DIR`, DIR a folder that exists, saves the file in it under the
  URL's file name, and the `Submitted` line and `info` name that file; it failed at
  once with `File already exists and cannot be safely resumed: DIR`, which never
  said DIR was a folder. A destination that is a folder when its download starts
  fails with `Destination is a folder, not a file` (#54).
- A download paused with its chunk files under the home folder and resumed with
  `XDG_DATA_HOME` set elsewhere removes `~/.local/share/forgedl/chunks`, and the
  `forgedl` folder above it, when it leaves them empty; both stayed for good. One
  that still holds something, such as another paused download's chunks, is kept
  (#54).
- A download in one stream (a server without byte ranges, a compressed or a chunked
  answer) shows its bytes growing in `list` and `info` while it runs, and once
  complete records the file's size as its downloaded bytes and its total, which
  `list`, `info` and the end of `--watch` show. Its record kept the numbers it had
  before the stream began: `Downloaded 0`, `Total 0` or `Unknown`, and after a cut
  and a start over, the bytes the cut transfer held. One cut part-way with no ETag
  or Last-Modified starts over instead of failing with `Cannot safely resume
  existing file` (#40).
- The file name a download takes from its URL is always one name in its folder: an
  encoded slash (`%2F`) in the URL's last part saved the file outside the folder or
  at the absolute path the URL named (`..%2Fx.bin` as `../x.bin`, `%2Ftmp%2Fx.bin` as
  `/tmp/x.bin`), with `-o DIR`, without `-o`, and in the browser hand-over when the
  browser gives no name. Such a name keeps only its last part, control characters are
  dropped, a leading `~` becomes `_`, and a URL that leaves no name saves as
  `download.bin`. A request with no destination saves under the URL's name in the
  service's folder even when a folder there has that name (#84).
- `verify --all` skips a failed or cancelled download whose destination is a folder
  or an empty file, as it skips one with nothing there: a folder refused as the
  destination was listed as `Error — Cannot read file: [Errno 21] Is a directory`,
  and the empty file a server that closes before the first byte leaves as
  `Error — Destination file is empty`, and either made it exit 1 (#77).
- In a colour terminal, `download`'s `Submitting 1 download(s) to background
  service.` shows only its count in cyan: Rich's highlighter read `download(s)` as a
  call and showed `download` in bold magenta and its brackets in bold (#77).
- `info`, in the CLI and the interactive app, shows the expected SHA-256 a download
  keeps after a failed verify: after `verify 1 -e 000...0` failed it showed only
  `SHA-256 checksum mismatch`, so a mistyped one was seen only by running `verify`
  again. A bad `--expected-sha256` is refused as
  `must be 64 hexadecimal characters`, not `64 lowercase hex characters`: upper case
  is accepted, as the help says (#77).
- `download --watch` ends a download cancelled, from this terminal or another, as
  `ID 1: CANCELLED` in grey, not as a red `ID 1: FAILED: Cancelled by user`: the watch
  counted a cancel as a failure. COMMANDS says how the watch shows each end (#77).
- `download URL` without `-o` no longer saves into a folder named as the URL's file:
  with `./same` a folder, `download http://host/same` saved `same/same`, where the
  interactive app's `download` refuses it (`Destination is a folder, not a file`). The
  CLI sent the URL's file name as the destination, which the service read as a folder
  to save in; it now sends none, as the app does (#77).
- `verify` and `verify --all` pass the empty file of a download of 0 bytes: a 200
  with `Content-Length: 0` completed with a 0-byte file, but `verify --all` listed it
  as `Error — Destination file is empty` and exited 1, and `verify 1` said the same,
  exited 1 and marked it failed. An empty file still fails when the download has more
  bytes or an unknown size. A verified size of 0 is read back as 0, not as unknown
  (#77).
- `verify` of a download refused as a folder says
  `Destination is not a file: PATH` and gives no size: it printed
  `Cannot read destination file for verification: [Errno 21] Is a directory: ...` and
  `Actual size: 4,096 bytes`, the folder's own size, where `verify --all` says
  `its destination is not a file`. `verify --all` names a completed download whose
  destination became a folder the same way (#77).
- A `service stop -t 0` sent while a `service stop -t 30` waits for a download stops
  the service at once: a later stop can shorten the service's wait, never lengthen
  it. The service kept the first timeout, so the second command gave up after 2 s
  with `Service did not stop within timeout.` and exited 1 (#69).
- `service restart -t 0` while a download runs pauses it and starts the new service:
  the start waits at least 10 s, as `service start`, whatever the restart's
  `--timeout`. It stopped the service, then gave the start 0 s, which always fails,
  so it exited 1 with no service running (#69).
- `service stop` and `service restart` refuse `--timeout inf` with exit 2 and say
  why, as they refuse `nan`. It passed their check, the service refused it, and the
  command printed only `Error: Failed to send shutdown request.` (#69).
- The interactive app's `q`, and `exit` or `quit` in any case, such as `EXIT` or
  `Quit`, leave the app: they printed `Exiting dashboard...` and the app stayed open,
  as only a lower-case `exit` or `quit` left (#80).
- The interactive app's `help` names `clear`, `download -o PATH` and
  `exit, quit, q`, and its first row shows `help [cmd]`, not `help` and a gap where
  Rich read `[cmd]` as a tag. `help COMMAND`, such as `help verify` or `help q`,
  shows only that command's rows, and an unknown one says so; it showed the whole
  help (#80).
- Two downloads to one destination at once no longer both end completed with one
  file, the one that ended last having replaced the other's. While a download is
  pending, downloading or paused, an `-o` naming its file is refused with
  `PATH is already the destination of download 3 (pending)`, and a URL's file name
  it holds (without `-o`, an `-o` folder, each URL of `download -i`) is saved under
  the first free numbered name, `setup (1).bin`, which `download` and the app say. A
  retry or a resume whose destination another download holds is refused (#41).
- `retry` and `retry --all` drop a verify's result: after a verify that failed with
  `Destination file does not exist`, a retry downloaded the file again, and `list`
  still showed `completed ✗` and `info` `Verification: FAILED` for a file that is
  there; after one that passed, a stale `✓` and `VERIFIED`. The retried file shows as
  not verified until a verify of it (#69).
- `verify` after a retry downloaded a file the server changed checks the new file: it
  compared it with the size and SHA-256 of the old file's last passing verify, so it
  failed with `SHA-256 changed since the last verify`, or, with no known total, with
  `Size mismatch` even given the new file's `--expected-sha256`, and only `flush` and
  a new download cleared it (#69).
- `verify` refuses a paused download, as a pending or downloading one, and leaves it
  paused: it failed it with `Destination file does not exist`, since its bytes are in
  its chunk files, and `resume` then refused it as failed (#69).
- `retry` and `retry --all` start over a cancelled download from a server that sends
  no byte ranges and no ETag or Last-Modified: they refused it (`cannot be safely
  resumed`, exit 1) though the partial file is the download's own, and only deleting
  the file let it run. The file stays until the server sends the file again, so a
  retry whose link no longer serves (a 404) fails and leaves it. A file the download
  did not write is still never overwritten (#69).
- A download whose retry or resume is followed at once by a cancel or a pause, both
  handled in one turn of the service's loop (two requests in one write), is no longer
  kept as running: `service status` showed `Active downloads: 1` with nothing running,
  and `retry --all` and `resume --all` skipped it as `already active` until a single
  `retry`, `resume` or a restart (#69).
- `service status` while a `service stop` or `service restart` waits for running
  downloads says `STOPPING`, with the process ID, the downloads it waits for, the
  seconds left before it pauses them, and that `forgedl service stop -t 0` pauses them
  now. It said `UNRESPONSIVE`, `Socket exists: True (stale or unresponsive)` and
  `IPC error: Service reports not running`, though the service still answered and
  took a shorter stop (#69).
- `resume` and `resume --all` start over a download paused while it ran from a server
  that sends no byte ranges and no ETag or Last-Modified, as `retry` does: the resume
  failed it with `File already exists and cannot be safely resumed: NAME`, though the
  partial file is the download's own, and only a `retry` then started it over (#69).
- `info`'s Updated moves when a verify changes the download's verification, as the
  first verify of a file or one that fails a changed file: it kept showing the
  download's own time. A verify that changes nothing leaves it (#69).
- A stop or a restart while clients connect, as `service restart -t 1` with many
  downloads running, no longer ends the service with
  `Exception ignored in: <function _SelectorTransport.__del__>` and
  `TypeError: 'NoneType' object is not iterable` in `service.log`: a connection
  accepted just before the service stopped listening was left half made. The service
  now takes the waiting connections before it closes its socket, and closes each
  (#69).
- A download in chunks shows its bytes, percentage and speed moving as data arrives,
  in `download --watch`, the app, `list` and `info`: it reported its bytes only when a
  chunk ended, so `--watch` showed `0.0/41.9 MB ? 0%` for 21 seconds and then jumped
  to 40%, and `list` and `info` showed `Downloaded: 0 bytes` while the chunk files
  held 14 MB. Its bytes are the sum of the bytes its chunks have written, and so are
  `list`'s and `info`'s, with each chunk's bytes as it writes them. The service
  measures a download's speed over its last second, so reports a few microseconds
  apart no longer read as hundreds of megabytes a second, and `--watch` shows that
  speed from the first bytes instead of `?` (#42).
- `list` and `info` show a paused download in chunks at the bytes its chunk files
  hold, as the app does: they showed `Downloaded: 0 bytes` while its chunk files held
  4.5 MB and the app showed 10.2%, since a download in chunks writes its own bytes
  only once it completes. They now give the sum of its chunks' bytes, as the event
  stream does (#69).
- `service stop` and `service restart` wait up to 30 seconds past their `--timeout`
  for the service to go: they gave it 2 seconds (a restart 3), so on a busy machine
  `service stop -t 2` with nine running downloads said `Service did not stop within
  timeout.` and exited 1, and `restart` started no service, though the service paused
  them all and exited seconds later (#69).
- `service start --timeout` refuses 0 or less, `nan` and `inf` with exit 2 and says
  why, as `service stop` refuses a negative or `nan`: with `-t -1`, `-t nan` or
  `-t 0` it started a service, gave up on it at once with `Error: Service failed to
  start within timeout`, exited 1 and stopped it (#69).
- `download`, `resume` and `retry`, and their `--all` forms, sent while a `service
  stop` or `service restart` waits for running downloads, are refused with `The
  service is stopping and starts no download; try again once it has stopped`: the
  download was accepted and ran, and `service status` counted it, but the stop waited
  only for the downloads running when it began, so the service exited under it with
  `Task was destroyed but it is pending!` in its log, and its record stayed
  downloading until the next start paused it (#69).
- A repeat `verify` or `verify --all` that finds the file as its last pass recorded
  it changes nothing: `info`'s Verified at and Updated stay that pass's. A second or
  more after that pass it moved both, since the verify set its own time before it
  compared the record (#69).
- In the interactive app, `download URL`, a pasted URL and each URL of
  `download -i FILE`, without `-o`, save under the URL's file name, as `forgedl
  download URL` does: each failed at once with `File already exists and cannot be
  safely resumed: .`, since the service recorded a request with no destination, or
  an empty one, as `.`, its own folder (#53).
- `verify --all` records every failure as `verify` does: a verified download whose
  file was then deleted, emptied, made unreadable or replaced by a folder was named
  as failed, but kept `verified ✓` in `list` and `Status: VERIFIED` with the old
  SHA-256 and size in `info`, and `info` of a completed one showed
  `Verification: Not performed`. Each is now `failed ✗`, and `info` says
  `Status: FAILED` with the reason. A later `verify --all` checks such a download
  again, so a file still gone is still a missing file, not skipped (#65, #70).
- A download that failed with `File already exists and cannot be safely resumed`, a
  file it did not write being at its destination (the same URL downloaded twice, two
  URLs that end in one file name, a file put there by hand), is never verified with
  that file. `verify N` took it as the download's own: it said `verified
  successfully` with the other file's SHA-256 and size, `verify --all` listed it
  `Verified`, `list` showed `verified ✓`, and `retry` then refused it as verified.
  `verify N` now refuses it with `Cannot verify download N: it failed before writing
  a file of its own (...)` and exits 1, `verify --all` skips it as a download with no
  file, and neither records anything: it stays failed, and `retry` downloads its file
  once the other file is moved or deleted (#76).
- `forgedl download` saves a relative `-o` path and the default file name in the
  folder it runs in, as does the interactive app's `download`, and sends the service
  the absolute path, which the `Submitted` line, `list` and `info` show. They were
  saved in the folder the service was started from, `info` showed the path with no
  folder, and a file of the same name there made the download fail as
  `File already exists`. Without `-o`, the command's folder is sent, as with `-o .`,
  so a folder of the URL's name there is still refused, never saved in. A path that
  starts with `~/` or `~user/` names that home folder, also as `--output=~/file.zip`;
  any other `~` name, as `-o ~tmp.bin`, is a file of that name in the command's
  folder, as the shell names it (#37).
- `pause --all` pauses every running download, as `pause` pauses one: their
  transfers stop, `list` shows them `paused`, its summary counts them under Paused,
  and `resume --all` resumes them. It skipped each running download as
  `already paused or not active` and paused none (#45).
- The interactive app prints text in square brackets as written: its `list` shows
  each status in its brackets, as `[downloading ]`, where it showed an empty gap,
  and a file name, URL, path, error text or typed argument keeps its `[..]` parts,
  as `[hd] clip.mp4` in a download's row. A download's row shows a file name that
  ends in a backslash as written, where it showed `back\` as `back[/]` (#48).
- An empty file downloads from a server that takes byte ranges: such a server
  answers the range probe (`Range: bytes=0-0`) with 416 and `Content-Range:
  bytes */0`, as RFC 9110 has it for 0 bytes, and the download failed with
  `Unexpected HTTP response: 416` and `Total: Unknown`. A 416 to the probe now means
  one stream, which completes with the file's size, 0 (#89).
- With `max_concurrent_chunks_per_file = 1`, `list` and `info` show a running
  download as `downloading`: the one-stream download never wrote its status to the
  database, as a download in chunks does, so it showed `pending`, its bytes growing,
  until it completed (#89).
- A resumed download in chunks counts the bytes its unfinished chunks kept from the
  start: each counted 0 until it started again, so its kept bytes arrived as new and
  the speed read up to 30 times the real one for about a second, and a resume with a
  lower `max_concurrent_chunks_per_file` showed `list` and `info` short by the bytes
  of the chunks that waited (#89).
- `flush` and the `--all` forms of `pause`, `resume`, `retry` and `verify` ask before
  they act, and only a yes acts; `--yes` acts without asking, and without it and a
  terminal to ask in they change nothing and exit 1. They printed
  `Use --yes to skip confirmation.` and acted at once. `flush --all` cancels each
  running or queued download and deletes its record once it has stopped: the
  download ran on without its record, which no command could reach, until it failed.
  A deleted record's chunk files go with it (#50).
- `download --watch` shows a stalled download at `0 bytes/s` about a second after
  its last bytes: it kept the last speed it had for as long as no byte arrived, as
  `255.7 kB/s` for a download whose server stopped after 1 MB and held the
  connection, in one stream or in chunks, since a stall sends no progress report.
  The service now sends a download that had a speed one more update once it has
  reported nothing for a second, with no speed, so the app stops showing its speed
  too (#90).
- `download --watch` ended by a `service stop` says that the stop paused the download,
  as `Paused, not running: ID 1`, and that `forgedl resume` continues it once a
  service runs again: it said `Lost the connection to the service. Downloads continue
  running in background.`, though nothing ran. The service now sends each subscriber
  what is queued for it, the `paused` records among it, before it closes the stream,
  for up to half a second (#90).
- `forgedl download` run from a folder deleted under the shell, without `-o` or with
  a relative one, says `Error: The current folder no longer exists: run from a folder
  that exists, or give -o an absolute path.` and exits 1, before it starts the
  service: it crashed with a Python traceback (`FileNotFoundError` from
  `os.getcwd`). The interactive app's `download` says the same, where it showed
  `Executor error: [Errno 2] No such file or directory` (#90).
- `list` wraps a destination too long for its column after a `/`, so its file name
  stays whole on a line of its own when it fits: it cut each at the column's end, and
  since every destination is an absolute path (#37), at 80 columns the rows read
  `/home/me/Downloads/ubun…` and the file names were hidden (#90).
- `info` of a verified download of 0 bytes shows `Actual size: 0 bytes` under
  Verification, as every other verified download shows its size and as `verify`
  printed `Size: 0 bytes`: it took a size of 0 for none and showed no line. The
  interactive app's `info` does the same (#90).
- `download --watch` keeps the speed of a download whose bytes come in bursts
  seconds apart between them: from a server sending 16 KiB every 2 s it read
  `8.2 kB/s`, `0 bytes/s`, `8.2 kB/s`... as the speed fell to nothing a second
  after each burst, and the app's speed came and went too. A download keeps its
  speed until it has reported nothing for twice the longest wait between its
  recent reports, and a stalled stream still shows `0 bytes/s` a second after its
  last bytes (#90).
- `verify --help` and `verify --all`'s question say that only a download whose
  transfer failed or was cancelled with no file of its own is skipped, and that one
  a verify failed after its transfer completed is checked again: they said a failed
  or cancelled one with no file is skipped, though a verified download whose file
  was deleted is listed as a missing file on every `verify --all` (#90).
- `download --watch` of a file of 0 bytes ends at `0/0 bytes` and 100%, as a 1 kB
  file ends at 100%: it ended at `0/0 bytes ? 0%` though it completed, since Rich
  gives a total of 0 a percentage of 0 (#90).
- `service stop` and `service restart` no longer take a service that answers nothing
  for gone: with the service stopped (`kill -STOP`) a second into `service stop -t 1`,
  the stop said `Service stopped successfully.` and exited 0 at 11 s while it still
  ran, and a restart started a service that exited with `Another instance is already
  running`, leaving none. Each connect the stop polled with waited in the service's
  socket backlog, and once its 100 places were full one timed out. The stop now waits
  for the service to let its lock go, and says `Service did not stop within timeout.`
  if it has not by the end of its wait (#103).
- After a crash of the service (`kill -9`), `list` and `info` show a paused download
  in chunks at the bytes its chunk files hold: they showed `Downloaded: 0 bytes` while
  its chunk files held 5.2 MB, which a resume went on from, since a chunk's record
  gets its bytes only when the chunk stops, and 0 when it is planned. At its start the
  service gives each download a crash left running the bytes its chunk files hold
  (#103).
- After a crash of the service (`kill -9`), `resume` of a download in one stream
  from a server with no byte ranges and no ETag or Last-Modified starts its partial
  file over, as after a pause: it failed it with `File already exists and cannot be
  safely resumed` over its own file, as its record said 0 bytes; `retry` then refused
  it until the file was deleted, and `verify` said it `failed before writing a file of
  its own`. At its start the service gives such a download its file's size (#103).
- `download --watch` shows a stream that stalls again soon after a stall at
  `0 bytes/s` a second after its last bytes: sending 1 MiB, holding 6 s, sending
  256 KiB in 0.1 s and holding 15 s showed 46.7 kB/s for 12 s of the second hold,
  since the first hold counted as a wait between bursts, whose speed is kept for
  twice that wait (#90). A stall, after which a download that had a speed lost it,
  is no such wait (#103).
- `download --watch` shows the speed of a download that goes on after a stall
  without the stall in it: a download in one stream at 262 kB/s, held 4 s, then
  sending again showed 3.6 kB/s rising to 50 kB/s over 1.4 s before 262 kB/s, since
  its speed was measured from its last report before the stall. The report after a
  stall starts the measurement again, as a download's first does, so the next one
  shows the stream's rate (#103).
- `download --watch` keeps the speed of a download whose bursts each arrive in
  several blocks between them again: from a server sending 128 KiB at 1 MiB/s every
  2 s it showed each burst at 1.0-1.1 MB/s, then `0 bytes/s` a second on, as each
  wait, after which the burst's speed was lost, counted as a stall. A wait that
  comes again, after a burst shorter than a second, is one between bursts, so from
  the third burst on the speed is about 65 kB/s and stays between them (#103).
- After a crash of the service (`kill -9`), `list` and `info` show a paused download
  in one stream with the size its server gave: 3 MiB from a server with no byte
  ranges, killed after 3 s, showed `671,744` of `671,744` in `list`, as if complete,
  and `Total: Unknown` in `info`, as its record got the size only when the stream
  stopped. The record now holds it from the stream's first byte (#103).
- The test that a resumed download in chunks counts the bytes its chunks kept
  pauses only once `list` and `info` show every chunk's held bytes written: it paused
  once the server had sent them, so a chunk could still be reading its last slice,
  keep less, and fail the test on a busy machine (1 run in 9 with 24 at once) (#107).
- The interactive app's header says `Service: STOPPING` while a `service stop` or
  `service restart` waits for the running downloads, as `service status` does: it
  said `Service: RUNNING` while the service refused every download with `The service
  is stopping and starts no download`. The event stream says when a stop begins (a
  `stopping` event), and its snapshot says whether one waits (#104).
- The interactive app's `download`, run in a folder deleted under it, says
  `Error: The current folder no longer exists: ...` once and adds nothing, as the
  CLI's `download` does: `download -i FILE` of 7 URLs printed the line once per URL,
  up to 5 times, under `Added 0 download(s) from FILE.` (#104).
- A download from a server that refuses HEAD with 403 or 404 but serves GET, as an
  S3 presigned GET URL answers HEAD 403, takes its size, ETag and Last-Modified from
  a one-byte GET, as after a 405 or 501: it failed with `HEAD request failed: 403`,
  though the range probe's GET had just got the file's first byte (#115).
- Up and Down in the interactive app recall a command with the cursor at its end, so
  what is typed next follows it: `info 1`, Enter, Up, `X` gave `Xinfo 1`, the cursor
  left at the start of the empty line (#117).
- The interactive app's rows line up: each file name takes 30 cells, padded or cut
  with an ellipsis, so the status, the bar and the percentage start at the same
  column in every row; `app1.bin`, `[x] y.bin` and `i2.bin` each put them elsewhere
  (#117).
- A number in `config.toml` that is not finite (TOML's `nan` or `inf`) is a wrong
  value: the service logs why and starts with every default, as for 0 or a negative.
  With `timeout = nan` it took the value (`nan <= 0` is false), and its first
  download ended it with `ValueError: cannot convert float NaN to integer` from
  aiohttp's timeout; with `timeout = inf` every download failed (#116).
- The row fix of #117 no longer cuts a short-named row's speed in an 80-column
  terminal: the name column is as wide as the longest file name shown, at most 30
  cells, instead of always 30, so the rows still line up and `run.iso`'s row shows
  its bar, percentage and speed again; at 60 columns a completed `a.bin` row shows
  its whole bar and percentage, as before #117 (#121).
- `forgedl browser install` fetches Firefox's signed extension from the releases of
  the repository that publishes them, `Apog1366/forgedl`, named once in
  `forgedl.browser.RELEASES_URL` (#123).
- The wheel and the sdist ship the licence text they declare: upstream's `LICENSE`
  and `NOTICE`, listed in `license-files` (#124).
- A server certificate that fails verification (self-signed, expired, another host's,
  signed by an unknown CA) fails the download at its first attempt, as
  `Download failed after 1 attempt: ... CERTIFICATE_VERIFY_FAILED ...`, instead of
  after 4 attempts and about 5 seconds of waits that could not pass it (#128).
- An https URL to a server that closes the connection in its TLS handshake, as one
  that speaks only plain HTTP may, fails with
  `Cannot connect to host HOST:PORT: Connection closed in the TLS handshake (is it an
  HTTPS server?)` instead of a blank cause after the port (#128).
- Commands and browser hand-overs started together while the service is down no
  longer fail with "Another instance is already running": the one whose service
  takes the lock starts it, and the others wait for it to answer and add their
  downloads (#125).
- A download, or a chunk, that failed at its first attempt says `failed after 1
  attempt`, not `1 attempts`: every certificate that fails verification, and every
  failure with `retry_attempts = 0` (#131).

[Unreleased]: https://github.com/Apog1366/forgedl/compare/93e4ca3...HEAD
