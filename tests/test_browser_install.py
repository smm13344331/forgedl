"""``forgedl browser install`` and ``uninstall`` (#22), the signed Firefox file,
and the extension the package carries: its ids, its version and its files."""

from __future__ import annotations

import base64
import hashlib
import io
import json
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest
from typer.testing import CliRunner

from forgedl import api, browser
from forgedl.browser import install as setup
from forgedl.browser.host import encode_message, read_message
from forgedl.cli import app

if sys.version_info >= (3, 11):
    import tomllib
else:
    import tomli as tomllib

ROOT = Path(__file__).resolve().parents[1]
runner = CliRunner()


@pytest.fixture
def places(tmp_path, monkeypatch) -> setup.Places:
    """A home, a config folder and a data folder of the test's own, and a
    PATH with no browser on it."""
    home = tmp_path / "home"
    home.mkdir()
    (tmp_path / "bin").mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(home / ".config"))
    monkeypatch.setenv("XDG_DATA_HOME", str(home / ".local" / "share"))
    monkeypatch.setenv("PATH", str(tmp_path / "bin"))
    return setup.Places.here()


def _program(tmp_path: Path, name: str) -> Path:
    program = tmp_path / "bin" / name
    program.write_text("#!/bin/sh\nexit 0\n")
    program.chmod(0o755)
    return program


# -- which browsers ------------------------------------------------------------------
def test_installed_browsers_are_found_by_profile_or_program(places, tmp_path):
    assert setup.installed(places) == []
    (places.home / ".mozilla").mkdir()
    _program(tmp_path, "chromium")
    (places.config_home / "BraveSoftware" / "Brave-Browser").mkdir(parents=True)
    assert [b.key for b in setup.installed(places)] == ["firefox", "chromium", "brave"]


def test_an_unknown_browser_is_named():
    with pytest.raises(ValueError, match="'opera'; one of: firefox, chrome"):
        setup.by_keys(["firefox", "opera"])


# -- the helper's registration -----------------------------------------------------------
def test_each_manifest_lets_only_forgedls_extension_start_the_helper(places):
    written = dict(
        (b.key, path) for b, path in setup.register(places, setup.by_keys(
            ["firefox", "chrome", "chromium", "brave", "edge", "vivaldi"]))
    )
    assert written["firefox"] == places.home / ".mozilla/native-messaging-hosts/forgedl.json"
    assert written["chrome"] == places.config_home / "google-chrome/NativeMessagingHosts/forgedl.json"
    assert written["brave"] == (
        places.config_home / "BraveSoftware/Brave-Browser/NativeMessagingHosts/forgedl.json"
    )
    firefox = json.loads(written["firefox"].read_text())
    assert firefox == {
        "name": "forgedl",
        "description": "ForgeDL's download helper",
        "path": str(places.helper),
        "type": "stdio",
        "allowed_extensions": [browser.GECKO_ID],
    }
    for key in ("chrome", "chromium", "brave", "edge", "vivaldi"):
        manifest = json.loads(written[key].read_text())
        assert manifest["allowed_origins"] == [f"chrome-extension://{browser.CHROME_ID}/"]
        assert "allowed_extensions" not in manifest
        assert manifest["path"] == str(places.helper)


def test_the_helper_runs_forgedls_host_with_this_python(places):
    setup.register(places, setup.by_keys(["firefox"]))
    helper = places.helper
    assert os.access(helper, os.X_OK)
    assert f"exec {sys.executable} -m forgedl.browser.host" in helper.read_text()
    # It is the real helper: it answers a hello.
    done = subprocess.run([str(helper)], input=encode_message({"id": 1, "cmd": "hello"}),
                          capture_output=True, timeout=30, check=True)
    reply = read_message(io.BytesIO(done.stdout))
    assert reply["ok"] and reply["id"] == 1


def test_uninstall_removes_every_manifest_and_the_helper(places):
    setup.register(places, setup.by_keys(["firefox", "chromium"]))
    removed = [b.key for b, _ in setup.unregister(places)]
    assert removed == ["firefox", "chromium"]
    assert not places.helper.exists()
    assert setup.unregister(places) == []


# -- the command --------------------------------------------------------------------------
def test_install_registers_with_each_installed_browser_and_opens_it(
    places, tmp_path, monkeypatch
):
    (places.home / ".mozilla").mkdir()
    firefox = _program(tmp_path, "firefox")
    chromium = _program(tmp_path, "chromium")
    signed = tmp_path / "forgedl-0.1.0.xpi"
    signed.write_bytes(b"PK signed")
    launched = []
    monkeypatch.setattr(setup, "launch", launched.append)
    monkeypatch.setattr(setup, "signed_file", lambda version, places: signed)

    result = runner.invoke(app, ["browser", "install"])

    assert result.exit_code == 0, result.output
    assert places.manifest(setup.by_keys(["firefox"])[0]).is_file()
    assert places.manifest(setup.by_keys(["chromium"])[0]).is_file()
    assert launched == [[str(firefox), str(signed)], [str(chromium), "chrome://extensions/"]]
    text = " ".join(result.output.split())
    assert "Registered ForgeDL's helper with Firefox" in text
    assert "Firefox opens the signed extension: click Add" in text
    assert "Turn on Developer mode" in text and "Click Load unpacked" in text
    assert f"Choose the folder {browser.extension_dir()}" in text


def _snap(tmp_path: Path, name: str) -> Path:
    """A command as snapd makes one in /snap/bin: a link to its launcher."""
    launcher = _program(tmp_path, "snap")
    command = tmp_path / "bin" / name
    command.symlink_to(launcher)
    return command


def test_a_chrome_family_snap_is_told_apart(places, tmp_path):
    chromium = setup.by_keys(["chromium"])[0]
    assert setup.snap_program(chromium) is None
    _program(tmp_path, "chromium-browser")
    assert setup.snap_program(chromium) is None, "a Chromium of its own"

    # Ubuntu's chromium-browser only starts the snap.
    wrapper = tmp_path / "bin" / "chromium-browser"
    wrapper.write_text('#!/bin/sh\nexec /snap/bin/chromium "$@"\n')
    assert setup.snap_program(chromium) == str(wrapper)
    command = _snap(tmp_path, "chromium")
    assert setup.snap_program(chromium) == str(command)

    _snap(tmp_path, "firefox")
    assert setup.snap_program(setup.by_keys(["firefox"])[0]) is None, (
        "Firefox's snap starts a helper through the desktop's portal"
    )


def test_install_does_not_register_a_chrome_family_snap(places, tmp_path, monkeypatch):
    (places.home / ".mozilla").mkdir()
    _program(tmp_path, "firefox")
    command = _snap(tmp_path, "chromium")
    monkeypatch.setattr(setup, "launch", lambda argv: pytest.fail("opened a browser"))

    result = runner.invoke(app, ["browser", "install", "--no-open"])

    assert result.exit_code == 0, result.output
    text = " ".join(result.output.split())
    assert f"Chromium is a snap ({command})" in text
    assert "ForgeDL's helper was not registered with it" in text
    assert "Registered ForgeDL's helper with Chromium" not in text
    assert "Registered ForgeDL's helper with Firefox" in text
    assert not places.manifest(setup.by_keys(["chromium"])[0]).exists()
    assert places.manifest(setup.by_keys(["firefox"])[0]).is_file()


def test_install_with_only_a_snap_fails(places, tmp_path, monkeypatch):
    _snap(tmp_path, "chromium")
    monkeypatch.setattr(setup, "launch", lambda argv: pytest.fail("opened a browser"))
    for argv in (["browser", "install"], ["browser", "install", "-b", "chromium"]):
        result = runner.invoke(app, argv)
        assert result.exit_code == 1, result.output
        text = " ".join(result.output.split())
        assert "Chromium is a snap" in text
        assert "No browser here can start ForgeDL's helper" in text
    assert not places.manifest(setup.by_keys(["chromium"])[0]).exists()
    assert not places.helper.exists()


def test_install_without_a_browser_fails(places):
    result = runner.invoke(app, ["browser", "install"])
    assert result.exit_code == 1
    assert "No Firefox or Chrome-family browser was found" in result.output


def test_install_no_open_only_registers(places, monkeypatch):
    monkeypatch.setattr(setup, "launch", lambda argv: pytest.fail("opened a browser"))
    result = runner.invoke(app, ["browser", "install", "-b", "chrome", "--no-open"])
    assert result.exit_code == 0, result.output
    assert places.manifest(setup.by_keys(["chrome"])[0]).is_file()


def test_install_says_how_to_try_a_version_with_no_signed_file(places, tmp_path, monkeypatch):
    _program(tmp_path, "firefox")

    def none(version, places):
        raise setup.NoSignedFile("no release asset")

    monkeypatch.setattr(setup, "signed_file", none)
    monkeypatch.setattr(setup, "launch", lambda argv: pytest.fail("opened a browser"))
    result = runner.invoke(app, ["browser", "install", "-b", "firefox"])
    assert result.exit_code == 0, result.output
    text = " ".join(result.output.split())
    assert "has no signed extension file (no release asset)" in text
    assert "about:debugging" in text and "Load Temporary Add-on" in text


def test_install_fetches_the_signed_file_from_the_publishing_repository(
    places, tmp_path, monkeypatch
):
    _program(tmp_path, "firefox")
    fetched = []

    def offline(url):
        fetched.append(url)
        raise OSError("offline")

    monkeypatch.setattr(setup, "_fetch", offline)
    monkeypatch.setattr(setup, "launch", lambda argv: pytest.fail("opened a browser"))
    result = runner.invoke(app, ["browser", "install", "-b", "firefox"])
    assert result.exit_code == 0, result.output
    version = api.client_version()
    url = (
        "https://github.com/Apog1366/forgedl/releases/download"
        f"/v{version}/forgedl-{version}.xpi"
    )
    assert fetched == [url]
    assert f"{url} could not be downloaded" in result.output


def test_uninstall_command(places):
    setup.register(places, setup.by_keys(["vivaldi"]))
    result = runner.invoke(app, ["browser", "uninstall"])
    assert result.exit_code == 0
    assert "Removed ForgeDL's helper from Vivaldi" in result.output


# -- the signed file -----------------------------------------------------------------------
def test_the_signed_file_a_wheel_carries_comes_first(places, tmp_path):
    packaged = tmp_path / "forgedl-1.2.3.xpi"
    packaged.write_bytes(b"PK")
    assert setup.signed_file("1.2.3", places, packaged=packaged,
                             fetch=lambda url: pytest.fail("fetched")) == packaged


def test_the_signed_file_is_fetched_from_the_release_once(places, tmp_path):
    fetched = []

    def fetch(url):
        fetched.append(url)
        return b"PK\x03\x04signed"

    missing = tmp_path / "none.xpi"
    first = setup.signed_file("1.2.3", places, packaged=missing, fetch=fetch)
    again = setup.signed_file("1.2.3", places, packaged=missing, fetch=fetch)
    assert first == again == places.data_dir / "browser" / "forgedl-1.2.3.xpi"
    assert first.read_bytes() == b"PK\x03\x04signed"
    assert fetched == [
        "https://github.com/Apog1366/forgedl/releases/download/v1.2.3/forgedl-1.2.3.xpi"
    ]


@pytest.mark.parametrize("answer", [b"<html>Not Found</html>", OSError("offline")])
def test_no_signed_file_is_said(places, tmp_path, answer):
    def fetch(url):
        if isinstance(answer, Exception):
            raise answer
        return answer

    with pytest.raises(setup.NoSignedFile):
        setup.signed_file("1.2.3", places, packaged=tmp_path / "none", fetch=fetch)
    assert not (places.data_dir / "browser" / "forgedl-1.2.3.xpi").exists()


# -- the extension ----------------------------------------------------------------------------
def _manifest() -> dict:
    return json.loads((browser.extension_dir() / "manifest.json").read_text())


def test_the_extension_is_found_in_the_source_checkout():
    assert browser.extension_dir() == ROOT / "browser" / "extension"


def test_its_version_is_forgedls():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    assert _manifest()["version"] == project["version"]


def test_its_ids_are_the_ones_the_helper_allows():
    manifest = _manifest()
    assert manifest["browser_specific_settings"]["gecko"]["id"] == browser.GECKO_ID
    digest = hashlib.sha256(base64.b64decode(manifest["key"])).hexdigest()[:32]
    assert "".join(chr(ord("a") + int(c, 16)) for c in digest) == browser.CHROME_ID


def test_every_file_it_names_is_there():
    folder = browser.extension_dir()
    manifest = _manifest()
    named = [
        manifest["background"]["service_worker"],
        *manifest["background"]["scripts"],
        manifest["action"]["default_popup"],
        manifest["options_ui"]["page"],
        *manifest["icons"].values(),
        *manifest["action"]["default_icon"].values(),
    ]
    for page in folder.glob("*.html"):
        named += re.findall(r'(?:src|href)="([^"#:]+)"', page.read_text())
    for script in folder.glob("*.js"):
        named += re.findall(r'from "\./([^"]+)"', script.read_text())
    missing = [name for name in named if not (folder / name).is_file()]
    assert missing == []


def test_it_asks_only_for_what_it_uses():
    manifest = _manifest()
    assert sorted(manifest["permissions"]) == [
        "contextMenus", "cookies", "downloads", "nativeMessaging", "storage",
    ]
    assert manifest["host_permissions"] == ["<all_urls>"]
    assert "externally_connectable" not in manifest
    assert "content_scripts" not in manifest
    assert "web_accessible_resources" not in manifest


def test_its_code_stays_readable():
    """Mozilla may review the code: none of it is minified (#22, point 7)."""
    for script in browser.extension_dir().glob("*.js"):
        for line in script.read_text().splitlines():
            assert len(line) <= 200, f"{script.name}: a line of {len(line)} characters"
