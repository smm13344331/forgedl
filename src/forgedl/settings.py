"""Friendly names, parsing and formatting for Forge-DL settings."""

import difflib
import math
import re
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Setting:
    """One user-changeable setting."""

    key: str  # name in config.toml / DownloadConfig
    name: str  # friendly name used on the command line
    kind: str  # int | size | bandwidth | seconds | float | path
    description: str
    aliases: tuple[str, ...] = ()


SETTINGS: tuple[Setting, ...] = (
    Setting(
        "max_concurrent_files", "downloads", "int",
        "Files downloaded at the same time",
        ("files", "concurrent-downloads"),
    ),
    Setting(
        "max_concurrent_chunks_per_file", "chunks", "int",
        "Parallel chunks per file",
        ("concurrent-chunks",),
    ),
    Setting(
        "max_http_requests", "requests", "int",
        "Limit of simultaneous HTTP requests, all files together",
    ),
    Setting(
        "chunk_size", "chunk-size", "size",
        "Target size of each chunk",
    ),
    Setting(
        "min_chunk_size", "min-chunk-size", "size",
        "Smallest allowed chunk",
    ),
    Setting(
        "min_file_size", "min-file-size", "size",
        "Reserved, not used yet",
    ),
    Setting(
        "bandwidth_limit", "bandwidth", "bandwidth",
        "Speed limit per second, shared by all downloads",
        ("speed-limit", "limit"),
    ),
    Setting(
        "timeout", "timeout", "seconds",
        "Connect and read timeout",
    ),
    Setting(
        "retry_attempts", "retries", "int",
        "Retries after a failure (0 = none)",
    ),
    Setting(
        "retry_backoff_base", "backoff", "float",
        "Retry delay multiplier (must be above 1)",
    ),
    Setting(
        "retry_backoff_max", "max-backoff", "seconds",
        "Longest wait between retries",
    ),
    Setting(
        "max_redirects", "redirects", "int",
        "Reserved, not used yet",
    ),
    Setting(
        "progress_interval_ms", "progress-interval", "int",
        "Milliseconds between two progress updates of a download (100 to 200)",
    ),
    Setting(
        "download_dir", "output-dir", "path",
        "Default folder for downloads",
        ("download-dir", "dir"),
    ),
)

RESET_WORDS = {"default", "unset", "reset"}
UNLIMITED_WORDS = {"unlimited", "none", "off", "no", "0"}

_UNITS = {
    "": 1, "b": 1,
    "k": 1024, "kb": 1024, "kib": 1024,
    "m": 1024**2, "mb": 1024**2, "mib": 1024**2,
    "g": 1024**3, "gb": 1024**3, "gib": 1024**3,
    "t": 1024**4, "tb": 1024**4, "tib": 1024**4,
}


def normalize(name: str) -> str:
    return name.strip().lower().replace("_", "-")


def _lookup() -> dict[str, Setting]:
    table: dict[str, Setting] = {}
    for setting in SETTINGS:
        for alias in (setting.name, setting.key, *setting.aliases):
            table[normalize(alias)] = setting
    return table


def resolve_setting(name: str) -> Setting:
    """Find a setting by friendly name, config key or alias."""
    table = _lookup()
    found = table.get(normalize(name))
    if found is not None:
        return found

    close = difflib.get_close_matches(normalize(name), list(table), n=3)
    hint = ""
    if close:
        hint = " Did you mean: " + ", ".join(close) + "?"
    raise ValueError(
        f"Unknown setting {name!r}.{hint} "
        "Run forgedl config show to see all settings."
    )


def parse_size(text: str) -> int:
    """Parse 512k, 4MiB, 2MB/s ... into bytes (units are 1024-based)."""
    cleaned = re.sub(r"(/s|ps)$", "", text.strip().lower())
    match = re.fullmatch(r"(\d+(?:\.\d+)?)\s*([a-z]*)", cleaned)

    if match is None or match.group(2) not in _UNITS:
        raise ValueError(
            f"Cannot read {text!r} as a size. Examples: 512k, 4MiB, 2MB, 1G "
            "(plain numbers are bytes)."
        )

    value = round(float(match.group(1)) * _UNITS[match.group(2)])
    if value <= 0:
        raise ValueError(f"{text!r} must be greater than zero")

    return value


def _parse_float(text: str, name: str) -> float:
    try:
        value = float(text.strip().lower().removesuffix("s"))
    except ValueError:
        raise ValueError(f"{name} needs a number, got {text!r}") from None

    if not math.isfinite(value):
        raise ValueError(f"{name} needs a finite number, got {text!r}")

    return value


def parse_value(setting: Setting, text: str):
    """Convert text to the stored value; None means back to the default."""
    word = text.strip().lower()

    if word in RESET_WORDS:
        return None

    if setting.kind == "bandwidth" and word in UNLIMITED_WORDS:
        return None

    if setting.kind == "path":
        if not text.strip():
            raise ValueError("output-dir needs a folder path")
        return Path(text.strip())

    if setting.kind == "int":
        try:
            return int(text.strip())
        except ValueError:
            raise ValueError(
                f"{setting.name} needs a whole number, got {text!r}"
            ) from None

    if setting.kind in ("size", "bandwidth"):
        return parse_size(text)

    if setting.kind == "seconds":
        return _parse_float(text, setting.name)

    return _parse_float(text, setting.name)


def parse_assignments(tokens: list[str]) -> dict[str, object]:
    """Turn ``KEY VALUE`` pairs and ``KEY=VALUE`` items into changes."""
    changes: dict[str, object] = {}
    items = list(tokens)
    index = 0

    while index < len(items):
        token = items[index]

        if "=" in token:
            name, _, text = token.partition("=")
            index += 1
        else:
            if index + 1 >= len(items):
                raise ValueError(f"Missing value for {token!r}")
            name, text = token, items[index + 1]
            index += 2

        setting = resolve_setting(name)
        changes[setting.key] = parse_value(setting, text)

    if not changes:
        raise ValueError("Nothing to change")

    return changes


def format_size(value: int) -> str:
    if value < 1024:
        return f"{value} B"

    number = float(value)
    for unit in ("KiB", "MiB", "GiB", "TiB"):
        number /= 1024
        if number < 1024 or unit == "TiB":
            break

    text = f"{number:.0f}" if number == int(number) else f"{number:.1f}"
    return f"{text} {unit}"


def format_value(setting: Setting, value) -> str:
    """Human-friendly text for a setting value."""
    if setting.kind == "bandwidth":
        return "unlimited" if value is None else f"{format_size(value)}/s"

    if setting.kind == "path":
        return "not set (current directory)" if value is None else str(value)

    if value is None:
        return "default"

    if setting.kind == "size":
        return format_size(value)

    if setting.kind == "seconds":
        return f"{value:g} s"

    if setting.kind == "float":
        return f"{value:g}"

    return str(value)
