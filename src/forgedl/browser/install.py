"""``forgedl browser install``: the extension's helper registered with each
installed browser, and the extension opened in it (#22).

- **The helper.** Each browser finds a native messaging helper by a manifest in
  a folder of its own; the manifest names the program and the only extensions
  that may start it (Firefox: the add-on's id; the Chrome family: the
  extension's origin). The program is a small script in ForgeDL's data folder
  that runs :mod:`forgedl.browser.host` with this forgedl's Python. No network
  port is opened. A Chrome-family browser installed as a snap cannot start it
  (:func:`snap_program`), so it is not registered there.
- **Firefox** installs the extension signed by Mozilla (unlisted on
  addons.mozilla.org): the command opens the signed file of this forgedl's
  version in Firefox, which asks the user to Add it. The file comes in a wheel
  of the release, else from the release's assets (it is kept in the data
  folder), or from ``--xpi``.
- **The Chrome family** loads the extension's folder unpacked, once: the
  command opens the browser's extensions page and says which buttons to press.

Every path is given to the functions here, so tests write into a folder of
their own.
"""

from __future__ import annotations

import json
import os
import shlex
import shutil
import subprocess
import sys
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path

from . import CHROME_ID, GECKO_ID, HOST_NAME, RELEASES_URL, xpi_name

FIREFOX = "firefox"
CHROME = "chrome"

# How long the download of a release's signed file may take.
DOWNLOAD_TIMEOUT = 60


@dataclass(frozen=True)
class Browser:
    """A browser the helper can be registered with.

    ``config`` is its profile folder (under the home folder for Firefox, under
    the XDG config folder for the Chrome family); the helper's manifest goes in
    ``hosts`` inside it.
    """

    key: str
    name: str
    family: str
    config: str
    hosts: str
    programs: tuple[str, ...]
    extensions_page: str = "chrome://extensions/"


BROWSERS: tuple[Browser, ...] = (
    Browser("firefox", "Firefox", FIREFOX, ".mozilla", "native-messaging-hosts",
            ("firefox", "firefox-esr")),
    Browser("chrome", "Google Chrome", CHROME, "google-chrome", "NativeMessagingHosts",
            ("google-chrome", "google-chrome-stable")),
    Browser("chromium", "Chromium", CHROME, "chromium", "NativeMessagingHosts",
            ("chromium", "chromium-browser")),
    Browser("brave", "Brave", CHROME, "BraveSoftware/Brave-Browser",
            "NativeMessagingHosts", ("brave-browser", "brave"), "brave://extensions/"),
    Browser("edge", "Microsoft Edge", CHROME, "microsoft-edge", "NativeMessagingHosts",
            ("microsoft-edge", "microsoft-edge-stable"), "edge://extensions/"),
    Browser("vivaldi", "Vivaldi", CHROME, "vivaldi", "NativeMessagingHosts",
            ("vivaldi", "vivaldi-stable"), "vivaldi://extensions/"),
)


@dataclass(frozen=True)
class Places:
    """Where the browsers and ForgeDL keep their files."""

    home: Path
    config_home: Path
    data_dir: Path

    @classmethod
    def here(cls) -> Places:
        """This user's: ``~``, ``$XDG_CONFIG_HOME`` (``~/.config``) and
        ForgeDL's data folder."""
        from ..utils import get_data_dir

        home = Path.home()
        config = os.environ.get("XDG_CONFIG_HOME")
        config_home = Path(config) if config and Path(config).is_absolute() else (
            home / ".config"
        )
        return cls(home, config_home, get_data_dir())

    def profile(self, browser: Browser) -> Path:
        base = self.home if browser.family == FIREFOX else self.config_home
        return base / browser.config

    def manifest(self, browser: Browser) -> Path:
        return self.profile(browser) / browser.hosts / f"{HOST_NAME}.json"

    @property
    def helper(self) -> Path:
        return self.data_dir / "browser" / "forgedl-browser-helper"


def find_program(browser: Browser) -> str | None:
    """The browser's program on PATH, or None."""
    for program in browser.programs:
        found = shutil.which(program)
        if found:
            return found
    return None


def runs_snap(program: str) -> bool:
    """Whether ``program`` runs a snap: snapd's launcher, to which each command
    in /snap/bin links, or a script that starts one, as Ubuntu's
    ``chromium-browser`` does."""
    if Path(program).resolve().name == "snap":
        return True
    try:
        with open(program, "rb") as file:
            head = file.read(4096)
    except OSError:
        return False
    return head.startswith(b"#!") and b"/snap/bin/" in head


def snap_program(browser: Browser) -> str | None:
    """The browser's program on PATH when it is a snap of the Chrome family,
    which cannot start ForgeDL's helper; else None.

    Such a snap (Ubuntu's Chromium is one) reads native messaging manifests
    only in its own folder under ``~/snap`` and runs the helper inside its
    confinement, out of reach of this forgedl's Python. Firefox's snap starts
    a helper outside it, through the desktop's portal, so it is not one.
    """
    if browser.family == FIREFOX:
        return None
    program = find_program(browser)
    if program is None or not runs_snap(program):
        return None
    return program


def installed(places: Places) -> list[Browser]:
    """The browsers that are installed: their profile folder exists, or their
    program is on PATH."""
    return [
        b for b in BROWSERS if places.profile(b).is_dir() or find_program(b) is not None
    ]


def by_keys(keys: list[str]) -> list[Browser]:
    """The browsers named by ``keys``.

    :raises ValueError: naming the one that is unknown.
    """
    table = {b.key: b for b in BROWSERS}
    chosen = []
    for key in keys:
        browser = table.get(key.strip().lower())
        if browser is None:
            raise ValueError(
                f"Unknown browser {key!r}; one of: {', '.join(table)}"
            )
        chosen.append(browser)
    return chosen


def helper_script(python: str | None = None) -> str:
    """The helper program the manifests name: this forgedl's Python running
    :mod:`forgedl.browser.host`."""
    python = python or sys.executable
    return (
        "#!/bin/sh\n"
        "# ForgeDL's native messaging helper, written by `forgedl browser install`.\n"
        "# The browser starts it for the ForgeDL extension only.\n"
        f"exec {shlex.quote(python)} -m forgedl.browser.host \"$@\"\n"
    )


def host_manifest(browser: Browser, helper: Path) -> dict:
    """The helper's manifest for ``browser``: only ForgeDL's extension may
    start it."""
    manifest = {
        "name": HOST_NAME,
        "description": "ForgeDL's download helper",
        "path": str(helper),
        "type": "stdio",
    }
    if browser.family == FIREFOX:
        manifest["allowed_extensions"] = [GECKO_ID]
    else:
        manifest["allowed_origins"] = [f"chrome-extension://{CHROME_ID}/"]
    return manifest


def write_helper(places: Places, python: str | None = None) -> Path:
    """Write the helper program; return its path."""
    helper = places.helper
    helper.parent.mkdir(parents=True, exist_ok=True)
    helper.write_text(helper_script(python), encoding="utf-8")
    helper.chmod(0o755)
    return helper


def register(
    places: Places, browsers: list[Browser], python: str | None = None
) -> list[tuple[Browser, Path]]:
    """Register the helper with each of ``browsers``; return each manifest."""
    helper = write_helper(places, python)
    written = []
    for browser in browsers:
        path = places.manifest(browser)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps(host_manifest(browser, helper), indent=2) + "\n", encoding="utf-8"
        )
        written.append((browser, path))
    return written


def unregister(places: Places) -> list[tuple[Browser, Path]]:
    """Remove the helper's manifest from every browser, and the helper; return
    the manifests removed."""
    removed = []
    for browser in BROWSERS:
        path = places.manifest(browser)
        if path.is_file():
            path.unlink()
            removed.append((browser, path))
    places.helper.unlink(missing_ok=True)
    return removed


# -- the extension ----------------------------------------------------------------
class NoSignedFile(Exception):
    """This version has no signed Firefox file; the message says why."""


def signed_file(
    version: str,
    places: Places,
    *,
    packaged: Path | None = None,
    url: str | None = None,
    fetch=None,
) -> Path:
    """The signed Firefox file of forgedl ``version``.

    In order: the one a release's wheel carries (``packaged``), the one kept
    in the data folder, else the release's asset, downloaded and kept there.

    :raises NoSignedFile: when there is none.
    """
    name = xpi_name(version)
    if packaged is None:
        packaged = Path(__file__).resolve().parent / name
    if packaged.is_file():
        return packaged
    kept = places.data_dir / "browser" / name
    if kept.is_file():
        return kept
    url = url or f"{RELEASES_URL}/v{version}/{name}"
    fetch = fetch or _fetch
    try:
        data = fetch(url)
    except (OSError, urllib.error.URLError) as exc:
        raise NoSignedFile(f"{url} could not be downloaded: {exc}") from None
    if not data.startswith(b"PK"):
        raise NoSignedFile(f"{url} is not an extension file")
    kept.parent.mkdir(parents=True, exist_ok=True)
    partial = kept.with_name(kept.name + ".part")
    partial.write_bytes(data)
    partial.replace(kept)
    return kept


def _fetch(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=DOWNLOAD_TIMEOUT) as response:
        return response.read()


def launch(argv: list[str]) -> None:
    """Start a browser apart from this command: it outlives it, and prints
    nothing into its output."""
    subprocess.Popen(
        argv,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
        close_fds=True,
    )


def chrome_steps(browser: Browser, folder: Path) -> list[str]:
    """What to press in ``browser`` to load the extension's folder, once."""
    return [
        f"In {browser.name}'s extensions page ({browser.extensions_page}):",
        "  1. Turn on Developer mode.",
        "  2. Click Load unpacked.",
        f"  3. Choose the folder {folder}",
    ]


def firefox_steps_without_file(folder: Path) -> list[str]:
    """How to try the extension in Firefox when no signed file exists."""
    return [
        "Until a signed file exists, Firefox can load the extension until it",
        "restarts: open about:debugging, click This Firefox, then Load Temporary",
        f"Add-on..., and choose {folder / 'manifest.json'}",
    ]
