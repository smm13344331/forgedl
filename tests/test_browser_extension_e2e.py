"""The browser extension end to end (#22): loaded in Firefox and in Chromium, it
hands links to ForgeDL's service through the real helper.

Each test starts a browser with the extension (Firefox as a temporary add-on,
Chromium unpacked), registers the helper with it, and drives the extension's
own pages and windows against a local server: a link handed over is added to
the service's downloads; a refused login passes no cookie; the popup pauses
and resumes a download; "Ask each time" and ForgeDL's folder each save where
they should; the settings' switch takes a browser download over, and leaves
one ForgeDL cannot fetch to the browser; in one Downloads folder for both (the
default), the file taken over keeps the browser's name, and one the browser
finishes first stays.

It runs only with ``FORGEDL_BROWSER_E2E=1``: on CI, and locally in a container
(browser/README.md says how). It needs Selenium (the ``e2e`` extra), Firefox
with geckodriver (Selenium finds or fetches it) and Chromium with chromedriver.
"""

from __future__ import annotations

import json
import os
import shutil
import time
import warnings
from pathlib import Path

import pytest

# Never in the plain suite: it starts browsers. With the variable set, a
# missing Selenium is an error, not a skip.
if os.environ.get("FORGEDL_BROWSER_E2E") != "1":
    pytest.skip(
        "the browser end-to-end test runs with FORGEDL_BROWSER_E2E=1 (CI, a container)",
        allow_module_level=True,
    )

from selenium import webdriver  # noqa: E402
from selenium.common.exceptions import WebDriverException  # noqa: E402
from selenium.webdriver.common.by import By  # noqa: E402
from selenium.webdriver.common.keys import Keys  # noqa: E402

from forgedl import api  # noqa: E402
from forgedl.browser import CHROME_ID, GECKO_ID, extension_dir  # noqa: E402
from forgedl.browser import install as setup  # noqa: E402

from .browser_server import FileServer  # noqa: E402

pytestmark = pytest.mark.timeout(240)

FIREFOX_UUID = "6f0d1c39-6a8c-4c58-9d55-0f6b1a1e2b7d"
BIG = bytes(i % 253 for i in range(3 * 1024 * 1024))
MID = BIG[: 3 * 512 * 1024]
SMALL = b"a small file\n" * 100


def wait_until(check, timeout: float = 30.0, what: str = "it"):
    """Wait until ``check()`` gives something true; an element not there yet,
    or a service not answering yet, is tried again."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = check()
        except (WebDriverException, api.ServiceError) as exc:
            last = exc
        if last and not isinstance(last, Exception):
            return last
        time.sleep(0.2)
    raise AssertionError(f"waited {timeout} s for {what}; last: {last!r}")


class Browser:
    """A browser with the extension, and how to reach its pages."""

    def __init__(self, driver, base: str, kind: str) -> None:
        self.driver = driver
        self.base = base
        self.kind = kind
        self.main = driver.current_window_handle

    # Firefox's WebDriver does not navigate to an extension's page: the browser
    # itself loads it, from its own side.
    _FIREFOX_LOAD = """
        const win = Services.wm.getMostRecentWindow("navigator:browser");
        const how = {triggeringPrincipal: Services.scriptSecurityManager.getSystemPrincipal()};
        if (arguments[1]) win.gBrowser.selectedTab = win.gBrowser.addTab(arguments[0], how);
        else win.gBrowser.selectedBrowser.loadURI(Services.io.newURI(arguments[0]), how);
    """

    def page(self, name: str) -> None:
        """Open one of the extension's pages in the main tab."""
        self.driver.switch_to.window(self.main)
        url = self.base + name
        if self.kind == "firefox":
            with self.driver.context(self.driver.CONTEXT_CHROME):
                self.driver.execute_script(self._FIREFOX_LOAD, url, False)
            wait_until(lambda: self.driver.current_url == url, what=f"{name} to open")
        else:
            self.driver.get(url)
        self._ready(name)

    def _ready(self, name: str) -> None:
        # Each page says when its controls are set up (data-ready).
        wait_until(lambda: self.driver.execute_script(
            "return document.documentElement.dataset.ready") == "1", what=f"{name} to be ready")

    def tab(self, name: str) -> None:
        """Open one of the extension's pages in a new tab, and switch to it."""
        url = self.base + name
        self.driver.switch_to.window(self.main)
        if self.kind == "firefox":
            before = set(self.driver.window_handles)
            with self.driver.context(self.driver.CONTEXT_CHROME):
                self.driver.execute_script(self._FIREFOX_LOAD, url, True)
            new = wait_until(lambda: set(self.driver.window_handles) - before,
                             what=f"a tab for {name}")
            self.driver.switch_to.window(new.pop())
            wait_until(lambda: self.driver.current_url == url, what=f"{name} to open")
        else:
            self.driver.switch_to.new_window("tab")
            self.driver.get(url)
        self._ready(name)

    def call(self, code: str, *args):
        """Run ``code`` with the extension's API as ``api`` on an extension
        page; it ends with ``done(value)``."""
        return self.driver.execute_async_script(
            "const done = arguments[arguments.length - 1];"
            "const w = window.wrappedJSObject || window;"
            "const api = w.browser || w.chrome;"
            "const args = arguments;" + code,
            *args,
        )

    def background(self, message: dict):
        """Send a message to the background, as the extension's pages do."""
        return self.call(
            "api.runtime.sendMessage(args[0]).then(done, (e) => done({error: String(e)}));",
            message,
        )

    def downloads(self, url: str) -> list[dict]:
        """The browser's own downloads of ``url``."""
        return self.call(
            """
            api.downloads.search({}).then(
              (items) => done(JSON.parse(JSON.stringify(
                items.filter((i) => i.url === args[0] || i.finalUrl === args[0])
                     .map((i) => ({state: i.state, filename: i.filename}))))),
              (e) => done([{error: String(e)}]));
            """,
            url,
        )

    def settings(self) -> dict:
        """The extension's saved settings."""
        return self.call(
            "api.storage.local.get(null).then((s) => done(JSON.parse(JSON.stringify(s))));")

    def session(self) -> dict:
        """What the background keeps in storage.session: the windows it opened
        and the hand-overs waiting for them."""
        return self.call(
            "api.storage.session.get(null).then((s) => done(JSON.parse(JSON.stringify(s))));")

    def window_type(self, window_id: int) -> str | None:
        return self.call(
            "api.windows.get(args[0]).then((w) => done(w.type), () => done(null));", window_id)

    def answer_window(self, page: str) -> str:
        """Open the page of the window the background opened (``consent.html``
        or ``ask.html``) in a tab of its own, to answer it there: WebDriver
        does not reach an extension's popup windows. The page closes its tab
        once answered, as it closes its window (:meth:`answered`). Returns the
        page's address."""
        def opened():
            session = self.session()
            if page == "consent.html":
                window, address = session.get("consentWindow"), "consent.html"
            else:
                waiting = [r for key, r in session.items() if key.startswith("pending:")
                           and r.get("waitsFor") == "folder" and r.get("window")]
                if not waiting:
                    return None
                window, address = waiting[0]["window"], f"ask.html?request={waiting[0]['id']}"
            if window is None or self.window_type(window) != "popup":
                return None
            return address

        self.driver.switch_to.window(self.main)
        address = wait_until(opened, what=f"the extension to open its {page} window")
        self.tab(address)
        self.answering = self.driver.current_window_handle
        return address

    def answered(self) -> None:
        """Back to the main tab once the page's tab closed (or after a while,
        when the browser kept it open: it is closed then)."""
        try:
            wait_until(lambda: self.answering not in self.driver.window_handles,
                       timeout=3, what="the page to close its tab")
        except AssertionError:
            self.driver.switch_to.window(self.answering)
            self.driver.close()
        self.driver.switch_to.window(self.main)

    def close_popups(self) -> None:
        """Close the extension's popup windows."""
        self.call(
            """
            api.windows.getAll({windowTypes: ["popup"]})
              .then((ws) => Promise.all(ws.map((w) => api.windows.remove(w.id))))
              .then(() => done(true), () => done(false));
            """
        )

    def wait_for_settings(self, **expected) -> None:
        def saved():
            settings = self.settings()
            return all(settings.get(k) == v for k, v in expected.items())

        try:
            wait_until(saved, what="the settings saved")
        except AssertionError as exc:
            raise AssertionError(f"{exc}; settings: {self.settings()}") from None

    def click(self, selector: str) -> None:
        wait_until(lambda: self.driver.find_element(By.CSS_SELECTOR, selector),
                   what=selector).click()


def _firefox(home: Path, downloads: Path, env: dict):
    from selenium.webdriver.firefox.service import Service

    options = webdriver.FirefoxOptions()
    options.add_argument("-headless")
    binary =(os.environ.get("FORGEDL_E2E_FIREFOX") or shutil.which("firefox-esr")
              or shutil.which("firefox"))
    if binary:
        options.binary_location = binary
    for name, value in {
        "extensions.webextensions.uuids": json.dumps({GECKO_ID: FIREFOX_UUID}),
        "extensions.originControls.grantByDefault": True,
        "browser.download.folderList": 2,
        "browser.download.dir": str(downloads),
        "browser.download.useDownloadDir": True,
        "browser.download.always_ask_before_handling_new_types": False,
        "browser.download.alwaysOpenPanel": False,
        "browser.helperApps.neverAsk.saveToDisk": "application/octet-stream",
    }.items():
        options.set_preference(name, value)
    # --allow-system-access lets the test load the extension's pages from the
    # browser's own side (Browser.page).
    service = Service(env=env, service_args=["--allow-system-access"])
    driver = webdriver.Firefox(options=options, service=service)
    with warnings.catch_warnings():
        # Selenium's newer install_web_extension needs WebDriver BiDi; this one
        # installs the folder as a temporary add-on, as about:debugging does.
        warnings.simplefilter("ignore", DeprecationWarning)
        driver.install_addon(str(extension_dir()), temporary=True)
    return Browser(driver, f"moz-extension://{FIREFOX_UUID}/", "firefox")


def _chromium(profile: Path, downloads: Path, env: dict):
    from selenium.webdriver.chrome.service import Service

    options = webdriver.ChromeOptions()
    binary = (os.environ.get("FORGEDL_E2E_CHROMIUM") or shutil.which("chromium")
              or shutil.which("chromium-browser"))
    if binary:
        options.binary_location = binary
    folder = extension_dir()
    for argument in ("--headless=new", "--no-sandbox", "--disable-gpu",
                     "--disable-dev-shm-usage",
                     f"--user-data-dir={profile}", f"--load-extension={folder}",
                     f"--disable-extensions-except={folder}"):
        options.add_argument(argument)
    options.add_experimental_option("excludeSwitches", ["disable-extensions"])
    options.set_capability("goog:loggingPrefs", {"browser": "ALL"})
    options.add_experimental_option("prefs", {
        "download.default_directory": str(downloads),
        "download.prompt_for_download": False,
    })
    driver_path = os.environ.get("FORGEDL_E2E_CHROMEDRIVER") or shutil.which("chromedriver")
    service = Service(executable_path=driver_path, env=env) if driver_path else Service(env=env)
    driver = webdriver.Chrome(options=options, service=service)
    return Browser(driver, f"chrome-extension://{CHROME_ID}/", "chromium")


@pytest.fixture
def folders() -> str:
    """Where ForgeDL and the browser save. ``apart``: ForgeDL in
    ``forgedl-downloads`` (its output-dir), the browser in ``browser-downloads``.
    ``shared`` (a test parametrizes it): ForgeDL's default, the desktop's
    Downloads folder, which is the browser's ``browser-downloads`` too; and
    ForgeDL makes one request at a time, so a held one keeps its copies
    waiting."""
    return "apart"


@pytest.fixture(params=["firefox", "chromium"])
def browser(request, tmp_path, monkeypatch, folders):
    """A browser with the extension and the helper registered, a home folder
    of the test's own, and ForgeDL's folder as ``folders`` says."""
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    config = Path(os.environ["XDG_CONFIG_HOME"])
    (config / "forgedl").mkdir(parents=True, exist_ok=True)
    downloads = tmp_path / "browser-downloads"
    downloads.mkdir()
    settings = config / "forgedl" / "config.toml"
    if folders == "shared":
        # No output-dir: ForgeDL saves in the desktop's Downloads folder.
        (config / "user-dirs.dirs").write_text(f'XDG_DOWNLOAD_DIR="{downloads}"\n')
        settings.write_text("max_http_requests = 1\ntimeout = 120\n")
    else:
        settings.write_text(f'download_dir = "{tmp_path / "forgedl-downloads"}"\n')
    profile = tmp_path / "chromium-profile"

    places = setup.Places(home, config, Path(os.environ["XDG_DATA_HOME"]) / "forgedl")
    chosen = setup.by_keys([request.param])
    setup.register(places, chosen)
    if request.param == "chromium":
        # Chromium looks for the helper in its own profile folder.
        manifest = profile / "NativeMessagingHosts" / "forgedl.json"
        manifest.parent.mkdir(parents=True)
        manifest.write_text(json.dumps(setup.host_manifest(chosen[0], places.helper)))

    env = dict(os.environ)
    started = _firefox(home, downloads, env) if request.param == "firefox" else (
        _chromium(profile, downloads, env))
    yield started
    if started.kind == "chromium":
        # The pages' console, shown when the test fails.
        try:
            for entry in started.driver.get_log("browser"):
                print("console:", entry.get("level"), entry.get("message"))
        except WebDriverException as exc:
            print("console: not read:", exc.msg)
    started.driver.quit()
    # A helper the browser started ends with it; one that was starting the
    # service meanwhile gets the time to, so the test's cleanup stops it.
    time.sleep(1.5)


@pytest.fixture
def server():
    files = FileServer({"/files/big.iso": BIG, "/files/small.txt": SMALL,
                        "/files/other.iso": BIG, "/files/mid.iso": MID},
                       rate=256 * 1024).start()
    yield files
    files.stop()


def _forgedl_download(url: str):
    def find():
        if not api.is_running():
            return None
        return next((d for d in api.ServiceAPI().list_downloads() if d.url == url), None)
    return find


def _status(download_id: int) -> str:
    return api.ServiceAPI().info(download_id).status


def test_a_link_handed_over_is_added_and_the_popup_pauses_and_resumes_it(
    browser, server, tmp_path
):
    # A site that signed the user in: it has a cookie the hand-over could pass.
    browser.driver.get(server.url("/login"))
    big = server.url("/files/big.iso")
    browser.page("options.html")
    assert not api.is_running()

    reply = browser.background({"type": "handover", "url": big,
                                "pageUrl": server.url("/page.html")})
    assert reply == {"ok": True, "waiting": "consent", "request": reply["request"]}

    # The one-time question: no.
    browser.answer_window("consent.html")
    browser.click("#no")
    browser.answered()
    browser.wait_for_settings(cookieConsent="no")
    browser.close_popups()

    added = wait_until(_forgedl_download(big), what="ForgeDL to add the link")
    assert api.is_running(), "the helper started the service"
    assert Path(added.output_path) == tmp_path / "forgedl-downloads" / "big.iso"
    sent = wait_until(lambda: server.requests_for("/files/big.iso"), what="a request")
    assert all("Cookie" not in r.headers for r in sent), "a cookie went without a yes"
    assert sent[0].headers["Referer"] == server.url("/page.html")
    assert ("Firefox" if browser.kind == "firefox" else "Chrome") in sent[0].headers[
        "User-Agent"]

    # The popup: the download, paused, then resumed. Progress redraws its row in
    # place: the button found before a redraw is the one clicked after it (#94).
    browser.page("popup.html")
    row = f'li[data-id="{added.id}"]'
    button = wait_until(lambda: browser.driver.find_element(
        By.CSS_SELECTOR, f'{row}[data-status="downloading"] button'), what="its row")
    assert browser.driver.find_element(By.ID, "service").text == "Service running"
    drawn = browser.driver.find_element(By.ID, "list").get_attribute("data-drawn")
    wait_until(lambda: browser.driver.find_element(
        By.ID, "list").get_attribute("data-drawn") != drawn, what="a redraw")
    button.click()
    wait_until(lambda: _status(added.id) == "paused", what="the pause")
    wait_until(lambda: browser.driver.find_element(
        By.CSS_SELECTOR, f'{row}[data-status="paused"] button').text == "Resume",
        what="a Resume button")
    browser.click(f"{row} button")
    wait_until(lambda: _status(added.id) in ("downloading", "completed"), what="the resume")
    handovers = browser.driver.find_element(By.ID, "handovers").text
    assert "big.iso: added" in handovers


def test_ask_each_time_and_forgedls_folder_save_where_they_should(
    browser, server, tmp_path
):
    browser.driver.get(server.url("/login"))
    browser.page("options.html")
    browser.click("#folder-ask")
    browser.wait_for_settings(folderMode="ask")
    chosen = tmp_path / "chosen"

    big = server.url("/files/big.iso")
    browser.background({"type": "handover", "url": big, "pageUrl": server.url("/page.html")})
    browser.answer_window("consent.html")
    browser.click("#yes")
    browser.answered()
    browser.wait_for_settings(cookieConsent="yes")

    browser.answer_window("ask.html")
    field = browser.driver.find_element(By.ID, "dir")
    assert field.get_attribute("value") == str(tmp_path / "forgedl-downloads")
    assert browser.driver.find_element(By.ID, "name").text == "big.iso"
    field.clear()
    field.send_keys(str(chosen))
    browser.click("#download")
    browser.answered()

    added = wait_until(_forgedl_download(big), what="the hand-over")
    assert Path(added.output_path) == chosen / "big.iso"
    sent = wait_until(lambda: server.requests_for("/files/big.iso"), what="a request")
    assert sent[0].headers.get("Cookie") == "session=s3cret-cookie-value"
    browser.close_popups()

    # ForgeDL's folder: nothing is asked.
    browser.page("options.html")
    browser.click("#folder-forgedl")
    browser.wait_for_settings(folderMode="forgedl")
    small = server.url("/files/small.txt")
    reply = browser.background({"type": "handover", "url": small})
    assert reply["ok"] and reply["result"] == "added", reply
    added = wait_until(_forgedl_download(small), what="the second hand-over")
    assert Path(added.output_path) == tmp_path / "forgedl-downloads" / "small.txt"

    # The window offers the folder picked before; Cancel sends nothing.
    browser.click("#folder-ask")
    browser.wait_for_settings(folderMode="ask")
    other = server.url("/files/other.iso")
    browser.background({"type": "handover", "url": other})
    browser.answer_window("ask.html")
    assert str(chosen) in browser.driver.find_element(By.ID, "recent").text
    browser.click("#cancel")
    browser.answered()
    wait_until(lambda: not [k for k in browser.session() if k.startswith("pending:")],
               what="the hand-over to be dropped")
    assert _forgedl_download(other)() is None
    browser.close_popups()


def test_the_switch_takes_browser_downloads_and_leaves_the_failed_ones(
    browser, server, tmp_path
):
    browser.page("options.html")
    browser.click("#take-over")
    size = browser.driver.find_element(By.ID, "size")
    size.clear()
    size.send_keys("1" + Keys.TAB)
    browser.wait_for_settings(takeOver=True, minSizeMb=1)

    # A download over 1 MB: ForgeDL takes it, and it leaves the browser's list.
    big = server.url("/files/big.iso")
    browser.driver.get(server.url("/page.html"))
    browser.driver.find_element(By.ID, "files-big.iso").click()
    browser.page("options.html")
    try:
        added = wait_until(_forgedl_download(big), what="ForgeDL to take the download")
    except AssertionError as exc:
        raise AssertionError(
            f"{exc}; the browser's downloads: {browser.downloads(big)}; "
            f"hand-overs: {browser.settings().get('handovers')}"
        ) from None
    wait_until(lambda: browser.downloads(big) == [], what="the browser's copy to go")
    assert Path(added.output_path) == tmp_path / "forgedl-downloads" / "big.iso"

    # A link that works once: the browser's request had it, ForgeDL gets 403,
    # and the browser goes on and downloads it.
    once = server.url("/once/files/other.iso")
    browser.driver.get(server.url("/page.html"))
    browser.driver.execute_script(
        "const a = document.createElement('a'); a.id = 'once'; a.href = arguments[0];"
        "a.textContent = 'once'; document.body.append(a);", once)
    browser.click("#once")
    browser.page("options.html")
    finished = wait_until(
        lambda: [d for d in browser.downloads(once) if d["state"] == "complete"],
        timeout=60, what="the browser to download it")
    assert Path(finished[0]["filename"]).read_bytes() == BIG
    assert _forgedl_download(once)() is None, "ForgeDL kept the one it could not fetch"
    browser.page("popup.html")
    text = wait_until(lambda: browser.driver.find_element(By.ID, "handovers").text)
    assert "other.iso: not handed over" in text and "The browser downloads it." in text


@pytest.mark.parametrize("folders", ["shared"])
def test_in_one_downloads_folder_forgedl_keeps_the_browsers_name_and_file(
    browser, server, tmp_path
):
    """ForgeDL's default folder is the browser's: the file ForgeDL takes over
    keeps the browser's name, and one the browser finishes first is left."""
    downloads = tmp_path / "browser-downloads"
    browser.page("options.html")
    browser.click("#take-over")
    size = browser.driver.find_element(By.ID, "size")
    size.clear()
    size.send_keys("1" + Keys.TAB)
    browser.wait_for_settings(takeOver=True, minSizeMb=1)

    # Taken over: saved under the browser's own name (Firefox keeps an empty
    # big.iso while it writes big.iso.part), and nothing else is left.
    big = server.url("/files/big.iso")
    browser.driver.get(server.url("/page.html"))
    browser.driver.find_element(By.ID, "files-big.iso").click()
    browser.page("options.html")
    added = wait_until(_forgedl_download(big), what="ForgeDL to take the download")
    assert Path(added.output_path) == downloads / "big.iso"
    wait_until(lambda: browser.downloads(big) == [], what="the browser's copy to go")
    wait_until(lambda: _status(added.id) == "completed", timeout=90, what="ForgeDL's copy")
    try:
        wait_until(lambda: sorted(p.name for p in downloads.iterdir()) == ["big.iso"],
                   what="big.iso alone in the folder")
    except AssertionError as exc:
        raise AssertionError(f"{exc}; there: {sorted(os.listdir(downloads))}") from None
    assert (downloads / "big.iso").read_bytes() == BIG

    # The browser finishes first, while ForgeDL's copy waits behind a held
    # request: ForgeDL takes its copy back, and the browser's file stays.
    reply = browser.background({"type": "handover", "url": server.url("/hold/files/small.txt")})
    assert reply["ok"] and reply["result"] == "added", reply
    wait_until(lambda: server.requests_for("/hold/files/small.txt"), what="the held request")
    mid = server.url("/files/mid.iso")
    browser.driver.get(server.url("/page.html"))
    browser.driver.find_element(By.ID, "files-mid.iso").click()
    browser.page("options.html")
    waiting = wait_until(_forgedl_download(mid), what="ForgeDL to be handed mid.iso")
    assert Path(waiting.output_path) == downloads / "mid.iso"
    finished = wait_until(
        lambda: [d for d in browser.downloads(mid) if d["state"] == "complete"],
        timeout=60, what="the browser to finish mid.iso")
    assert Path(finished[0]["filename"]) == downloads / "mid.iso"
    wait_until(lambda: _forgedl_download(mid)() is None, timeout=60,
               what="ForgeDL to take its copy back")
    assert (downloads / "mid.iso").read_bytes() == MID, "the browser's file went"
    assert not [p.name for p in downloads.iterdir() if p.name.startswith("mid")
                and p.name != "mid.iso"]
    server.release()


@pytest.mark.skipif(not os.environ.get("FORGEDL_E2E_SHOTS"),
                    reason="pictures of the popup are taken with FORGEDL_E2E_SHOTS=DIR")
def test_a_picture_of_the_popup(browser, server, tmp_path):
    """The popup with a download in each state, saved as
    ``$FORGEDL_E2E_SHOTS/popup-<browser>-after.png`` to compare with its design."""
    browser.page("options.html")
    handed = {}
    for name in ("files/big.iso", "files/other.iso", "files/small.txt", "files/gone.zip"):
        url = server.url(f"/{name}")
        reply = browser.background({"type": "handover", "url": url})
        handed[name] = reply.get("download_id")
    client = api.ServiceAPI()
    wait_until(lambda: _status(handed["files/small.txt"]) == "completed", what="small.txt")
    wait_until(lambda: _status(handed["files/gone.zip"]) == "failed", what="gone.zip")
    client.pause(handed["files/other.iso"])
    wait_until(lambda: _status(handed["files/other.iso"]) == "paused", what="the pause")
    time.sleep(2)  # a speed and a time left for big.iso

    browser.page("popup.html")
    wait_until(lambda: len(browser.driver.find_elements(By.CSS_SELECTOR, "li")) == 4,
               what="four rows")
    time.sleep(1)
    shots = Path(os.environ["FORGEDL_E2E_SHOTS"])
    shots.mkdir(parents=True, exist_ok=True)
    browser.driver.set_window_size(960, 700)
    body = browser.driver.find_element(By.TAG_NAME, "body")
    body.screenshot(str(shots / f"popup-{browser.kind}-after.png"))
