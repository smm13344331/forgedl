# ForgeDL's browser extension

This folder holds the browser extension that sends downloads from Firefox and the Chrome family (Chrome, Chromium,
Brave, Edge, Vivaldi) on Linux to ForgeDL's background service (#22). It is one extension from one code base: one
Manifest V3 manifest that both browser families read. The README at the top of the repository says how a user installs
it; this page is for working on it.

## What is here

| Path | What it is |
|------|------------|
| `extension/manifest.json` | The manifest. Its `version` is forgedl's (`pyproject.toml`; a test checks it). `key` fixes the extension's id in the Chrome family; `browser_specific_settings.gecko.id` is its id in Firefox. |
| `extension/background.js` | Hands downloads over: the right-click entry "Download with ForgeDL", and the browser's own downloads when the settings' switch is on. |
| `extension/popup.*` | The toolbar popup: ForgeDL's downloads, live, with Pause and Resume, and the last hand-overs' results. |
| `extension/options.*` | The settings page: the switch and its size and types, where files are saved, and sites' logins. |
| `extension/ask.*` | The "Ask each time" window: where one download is saved. |
| `extension/consent.*` | The one-time question before the first hand-over that would pass a site's login. |
| `extension/common.js` | What the background and the pages share. |
| `extension/forgedl.css` | ForgeDL's two colours, its green and its red, used only on the popup's bars. |
| `extension/icons/` | The icons. |
| `e2e.sh` | Runs the end-to-end test in a Debian container (CI and local runs). |

The extension's code stays readable: Mozilla checks each signed version and may review its code, so nothing here is
minified or built.

## How it works

The extension cannot open ForgeDL's Unix socket itself. It talks to a small helper program, which the browser starts
through native messaging: `forgedl.browser.host` in the Python package. The helper relays to the service through
ForgeDL's client API and starts the service first when it is not running. It opens no network port, and only this
extension may start it: each browser's manifest for it (`forgedl browser install` writes them,
`forgedl.browser.install`) names this extension's id alone.

- **A hand-over** sends the link, the file name the browser suggests, the folder, and the site's cookies (only after
  the user said yes once), the referring page and the user agent. The service keeps the last three in memory for that
  download and never writes them to its history or its logs (`forgedl.site_request`).
- **The switch** looks at each download the browser starts. When it is over the size or of a type picked, the
  extension hands it over and lets the browser go on meanwhile. When the helper says ForgeDL fetches it, the browser's
  download is stopped and taken off its list. When ForgeDL cannot take it, cannot fetch it, or gets a file of another
  size, the browser's download simply goes on.
- **Ask each time.** Cancel in the window sends nothing to ForgeDL. A browser download the switch took over stays the
  browser's, which goes on downloading it.
- **The popup** keeps one connection to the helper, which follows the service's event stream and sends the downloads
  again when they change, at most five times a second. A browser takes no message over 1 MiB from a helper (some 3,500
  rows): the helper sends those being fetched, then those waiting for a free slot, then the newest, with the total and
  the popup's summary (how many are being fetched and their speed, counted over every download), and the popup says
  how many older ones it leaves out.

## Checking it

Mozilla's linter, as addons.mozilla.org checks the extension (CI runs it; Node 24):

```sh
npx --yes web-ext@10.10.0 lint --source-dir browser/extension
```

It gives two warnings, both expected: `background.service_worker` is ignored by Firefox (Chrome needs it, Firefox uses
`background.scripts`), and Firefox for Android does not know a manifest key (the extension is for the desktop).

The Python side's tests are in the suite: `tests/test_browser_host.py` (the helper), `tests/test_browser_install.py`
(the install command and the extension's ids and files), `tests/test_browser_service.py` (what the service does with a
hand-over) and `tests/test_site_request.py`.

### The end-to-end test

`tests/test_browser_extension_e2e.py` loads the extension in Firefox and in Chromium, registers the helper, and drives
the extension's pages against a local server: a link handed over is added to the service's downloads, a refused login
passes no cookie, the popup pauses and resumes a download, "Ask each time" and ForgeDL's folder save where they should,
and the switch takes a browser download over and leaves one ForgeDL cannot fetch to the browser. With one Downloads
folder for both (the default), the file taken over keeps the browser's name, and one the browser finishes first stays.

It starts browsers, so the suite skips it unless `FORGEDL_BROWSER_E2E=1`. CI runs it on GitHub's Ubuntu runners, in a
Debian container (`browser/e2e.sh`). Run it locally only in the same container, never on your own desktop; from the
repository's top:

```sh
docker run --rm --init -v "$PWD":/src:ro -v /path/to/scratch:/tmp \
  ghcr.io/astral-sh/uv:0.12.20-python3.13-trixie-slim sh -c \
  'mkdir -p /tmp/work && cd /src && tar --exclude=./.venv --exclude=./.git -cf - . | tar -xf - -C /tmp/work &&
   sh /tmp/work/browser/e2e.sh'
```

The checkout is copied into the container, so nothing is written into it.

## Releases

Every forgedl release carries the extension of its version: the wheel has its folder, and the release workflow
(`.github/workflows/release.yml`) signs it, unlisted, on addons.mozilla.org and attaches the signed file to the
release. RELEASING.md says how.
