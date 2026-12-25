
"""Utility functions for Forge-DL.

The CLI, the interactive app and the service share these, so none of them
imports another's front end: where the database lives, the next download id,
a URL's file name, a free name beside a taken one, reading a file of URLs and
how a time is shown.
"""

from __future__ import annotations

import os
import time
from collections.abc import Collection
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .database import DownloadDatabase

# The suffixes kept whole when a file name gets a number: "a (1).tar.gz".
DOUBLE_SUFFIXES = (".tar.gz", ".tar.xz", ".tar.bz2", ".tar.zst", ".tar.lz")


def format_bytes(size: int | None) -> str:
    """Format bytes to a human-readable string."""
    if size is None:
        return "Unknown"

    if size < 0:
        raise ValueError("Size cannot be negative")

    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024:
            return f"{size:.1f} {unit}"
        size /= 1024

    return f"{size:.1f} PB"


def format_time(timestamp: float | None) -> str:
    """Return a Unix time as the local date and time: ``2026-12-24 14:05:29``.

    A time the service did not send is ``Unknown``.
    """
    if timestamp is None:
        return "Unknown"
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(timestamp))


def calculate_progress(total: int | None, downloaded: int) -> float:
    """Calculate download progress percentage."""
    if downloaded < 0:
        raise ValueError("Downloaded bytes cannot be negative")

    if total is None:
        return 0.0

    if total < 0:
        raise ValueError("Total bytes cannot be negative")

    if total == 0:
        return 0.0

    if downloaded > total:
        raise ValueError("Downloaded bytes cannot exceed total bytes")

    return (downloaded / total) * 100.0


def get_data_dir() -> Path:
    """ForgeDL's XDG data folder: ``$XDG_DATA_HOME/forgedl``.

    It holds the database and the chunk files. A relative ``XDG_DATA_HOME``
    is ignored, as the XDG spec says, and the default
    ``~/.local/share/forgedl`` is used.
    """

    data_home = os.environ.get("XDG_DATA_HOME")

    if data_home:
        base = Path(data_home)
        if not base.is_absolute():
            base = Path.home() / ".local" / "share"
    else:
        base = Path.home() / ".local" / "share"

    return base / "forgedl"


def get_database_path() -> Path:
    """Return the XDG-compliant database path."""

    return get_data_dir() / "downloads.db"


def get_next_download_id(database: DownloadDatabase) -> int:
    """Generate the next download ID."""

    downloads = database.list_downloads()
    return max((item.id for item in downloads), default=0) + 1


def safe_filename(name: str) -> str:
    """``name`` as one file name in a folder: the part after its last ``/`` or
    ``\\``, without control characters (NUL among them) or spaces around it,
    at most 255 bytes; empty when nothing is left, or only ``.`` or ``..``."""
    name = name.replace("\\", "/").rsplit("/", 1)[-1]
    name = "".join(c for c in name if c.isprintable()).strip()
    if name in ("", ".", ".."):
        return ""
    while len(name.encode("utf-8")) > 255:
        name = name[:-1]
    return name


def filename_from_url(url: str) -> str:
    """The file name a download of ``url`` saves under: the last part of its
    path, percent-decoded, as one name in a folder (:func:`safe_filename`).

    The last part is cut again at any slash its decoding gives, so an encoded
    slash (``%2F``) ends a part as a plain one does: ``..%2Fx``, ``%2Ftmp%2Fx``
    and ``a%2F..%2F..%2Fx`` all name ``x``, never a file outside its folder or
    at an absolute path (#84). A leading ``~`` becomes ``_``: where the name is
    the whole path (``download URL`` without ``-o``), ``~`` would be read as
    a home folder. A URL that leaves no name gets ``download.bin``.
    """

    from urllib.parse import unquote, urlsplit

    path = urlsplit(url).path
    filename = safe_filename(unquote(Path(path).name))

    if not filename:
        return "download.bin"
    if filename.startswith("~"):
        filename = "_" + filename[1:]

    return filename


def destination_key(path: Path | str) -> Path:
    """The file ``path`` names, as one key to compare downloads' destinations
    by: ``~`` expanded, made absolute against the current folder and its links
    followed, so ``same.bin``, ``./same.bin`` and its absolute path are one
    destination."""
    path = Path(path).expanduser()
    try:
        return path.resolve()
    except (OSError, RuntimeError):  # a loop of links, say
        return Path(os.path.abspath(path))


def numbered(path: Path, number: int) -> Path:
    """``path`` with ``(number)`` before its suffix: ``a (1).iso``."""
    name = path.name
    lowered = name.lower()
    suffix = next((s for s in DOUBLE_SUFFIXES if lowered.endswith(s)), path.suffix)
    stem = name[: len(name) - len(suffix)] if suffix else name
    return path.with_name(f"{stem} ({number}){suffix}")


def unique_path(path: Path, taken: Collection[Path]) -> Path:
    """``path``, or the first numbered one (:func:`numbered`) that is neither
    a file nor taken by another download. ``taken`` holds the other downloads'
    destinations as :func:`destination_key` gives them."""
    candidate = path
    number = 0
    while destination_key(candidate) in taken or candidate.exists():
        number += 1
        candidate = numbered(path, number)
    return candidate


def is_http_url(url: str) -> bool:
    """Check whether a URL is a valid HTTP or HTTPS URL."""

    from urllib.parse import urlsplit

    try:
        parsed = urlsplit(url)
        return (
            parsed.scheme in ("http", "https")
            and bool(parsed.netloc)
        )
    except ValueError:
        return False


def read_url_file(input_file: Path) -> list[str]:
    """Read URLs from a text file."""


    input_file = input_file.expanduser()

    try:
        contents = input_file.read_text(encoding="utf-8")
    except OSError as exc:
        raise ValueError(
            f"Cannot read input file '{input_file}': {exc}"
        ) from exc

    urls = []
    invalid_lines = []

    for line_number, line in enumerate(contents.splitlines(), start=1):
        url = line.strip()

        # Ignore empty lines and comments.
        if not url or url.startswith("#"):
            continue

        if not is_http_url(url):
            invalid_lines.append(line_number)
            continue

        urls.append(url)

    if invalid_lines:
        lines = ", ".join(str(number) for number in invalid_lines)
        raise ValueError(
            f"Invalid URL on line(s): {lines}"
        )

    if not urls:
        raise ValueError("The input file contains no URLs.")

    return urls
