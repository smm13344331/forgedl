
"""Tests for Forge-DL utility functions."""

from pathlib import Path

import pytest

from forgedl.utils import (
    calculate_progress,
    format_bytes,
    get_data_dir,
    get_database_path,
)


@pytest.mark.parametrize(
    ("data_home", "expected"),
    [
        ("/srv/xdg", "/srv/xdg/forgedl"),
        ("relative/xdg", "~/.local/share/forgedl"),
        (None, "~/.local/share/forgedl"),
    ],
)
def test_data_dir_honours_xdg_data_home(
    monkeypatch: pytest.MonkeyPatch,
    data_home: str | None,
    expected: str,
) -> None:
    """The database and the chunk files share one data folder; a relative
    XDG_DATA_HOME is ignored, as the XDG spec says."""
    if data_home is None:
        monkeypatch.delenv("XDG_DATA_HOME", raising=False)
    else:
        monkeypatch.setenv("XDG_DATA_HOME", data_home)

    assert get_data_dir() == Path(expected).expanduser()
    assert get_database_path() == get_data_dir() / "downloads.db"


@pytest.mark.parametrize(
    ("size", "expected"),
    [
        (0, "0.0 B"),
        (512, "512.0 B"),
        (1024, "1.0 KB"),
        (1024 * 1024, "1.0 MB"),
        (1024**3, "1.0 GB"),
        (None, "Unknown"),
    ],
)
def test_format_bytes(size: int | None, expected: str) -> None:
    assert format_bytes(size) == expected


def test_format_bytes_rejects_negative_size() -> None:
    with pytest.raises(ValueError):
        format_bytes(-1)


def test_calculate_progress() -> None:
    assert calculate_progress(100, 50) == 50.0
    assert calculate_progress(100, 100) == 100.0
    assert calculate_progress(100, 0) == 0.0


def test_calculate_progress_unknown_total() -> None:
    assert calculate_progress(None, 500) == 0.0


def test_calculate_progress_zero_total() -> None:
    assert calculate_progress(0, 0) == 0.0


@pytest.mark.parametrize(
    ("total", "downloaded"),
    [
        (100, -1),
        (-1, 0),
        (100, 101),
    ],
)
def test_calculate_progress_rejects_invalid_values(
    total: int,
    downloaded: int,
) -> None:
    with pytest.raises(ValueError):
        calculate_progress(total, downloaded)
