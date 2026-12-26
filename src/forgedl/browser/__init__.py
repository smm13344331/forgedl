"""ForgeDL's browser extension (#22): its ids, where its files are, and the name
of the native messaging helper it talks to.

The extension's code is ``browser/extension/`` of the repository. A wheel carries
it as ``forgedl/browser/extension/`` (``pyproject.toml``), so every forgedl
release has the extension of its own version (its manifest's version is the
package's, a test checks it). The helper is :mod:`forgedl.browser.host`; the
command that registers it with the browsers and opens the extension in them is
``forgedl browser install`` (:mod:`forgedl.browser.install`).
"""

from __future__ import annotations

from pathlib import Path

# The native messaging helper's name, as the extension calls it
# (runtime.connectNative and runtime.sendNativeMessage) and as its manifests
# are named in each browser's folder.
HOST_NAME = "forgedl"

# The extension's id in Firefox: browser_specific_settings.gecko.id of its
# manifest, fixed once it is signed on addons.mozilla.org.
GECKO_ID = "{2079d5da-7734-4912-a8d1-09d4ae4a5159}"

# Its id in the Chrome family, made from the public key in its manifest
# ("key"), so the folder loaded unpacked has the same id on every machine.
CHROME_ID = "fablghboopapkljldfjkcfimbiahpdep"

# The signed Firefox file of a release: an asset of the release's tag, on the
# repository that publishes the releases. The one place to change when another
# repository publishes them (RELEASING.md).
RELEASES_URL = "https://github.com/Apog1366/forgedl/releases/download"


def xpi_name(version: str) -> str:
    """The signed Firefox file of forgedl ``version``."""
    return f"forgedl-{version}.xpi"


def extension_dir() -> Path:
    """The folder of the extension that matches this forgedl.

    An installed wheel has it in the package; a source checkout (an editable
    install) has it in ``browser/extension/`` at the repository's top.

    :raises FileNotFoundError: when neither holds its ``manifest.json``.
    """
    here = Path(__file__).resolve().parent
    candidates = (here / "extension", here.parents[2] / "browser" / "extension")
    for folder in candidates:
        if (folder / "manifest.json").is_file():
            return folder
    raise FileNotFoundError(
        "The browser extension's files are not installed with this forgedl "
        f"(looked in {candidates[0]} and {candidates[1]})"
    )
