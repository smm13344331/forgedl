
"""Tests for Forge-DL utility functions."""

from pathlib import Path

import pytest

from forgedl.utils import (
    calculate_progress,
    destination_key,
    filename_from_url,
    format_bytes,
    get_data_dir,
    get_database_path,
    numbered,
    unique_path,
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


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        # A plain name is kept as it is, decoded.
        ("/files/report.pdf", "report.pdf"),
        ("/files/a%20b%5B1%5D.tar.gz", "a b[1].tar.gz"),
        ("/files/caf%C3%A9.txt", "café.txt"),
        ("/dir/", "dir"),
        # An encoded slash ends a part as a plain one does (#84).
        ("/..%2Fx", "x"),
        ("/%2Ftmp%2Fx", "x"),
        ("/%2Ftmp%2Fforgedl-absolute.bin", "forgedl-absolute.bin"),
        ("/a%2F..%2F..%2Fx", "x"),
        ("/a%2f..%2f..%2fx", "x"),
        ("/..%5C..%5Cx", "x"),
        ("/x%2F", "download.bin"),
        # No name, or only . or ..: the fallback.
        ("/%2E%2E", "download.bin"),
        ("/%2E", "download.bin"),
        ("/..", "download.bin"),
        ("/", "download.bin"),
        ("", "download.bin"),
        # Control characters go: NUL alone leaves no name.
        ("/%00", "download.bin"),
        ("/a%00b%0A.bin", "ab.bin"),
        ("/%20%20", "download.bin"),
        # A leading ~ is not read as a home folder.
        ("/~", "_"),
        ("/%7Eroot", "_root"),
        ("/a~b", "a~b"),
    ],
)
def test_filename_from_url_is_one_name_in_a_folder(path: str, expected: str) -> None:
    name = filename_from_url(f"http://example.test{path}?q=%2Fetc")

    assert name == expected
    assert Path(name).name == name
    assert (Path("/folder") / name).parent == Path("/folder")


def test_filename_from_url_keeps_a_name_within_255_bytes() -> None:
    name = filename_from_url("http://example.test/" + "%C3%A9" * 200)

    assert name == "é" * 127
    assert len(name.encode("utf-8")) <= 255


def test_destination_key_is_one_for_every_way_of_writing_a_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    (tmp_path / "real").mkdir()
    (tmp_path / "link").symlink_to(tmp_path / "real")
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.chdir(tmp_path)

    assert destination_key("a.bin") == tmp_path.resolve() / "a.bin"
    assert destination_key("./a.bin") == destination_key(tmp_path / "a.bin")
    assert destination_key("~/a.bin") == destination_key(home / "a.bin")
    assert destination_key(tmp_path / "link" / "a.bin") == destination_key(
        tmp_path / "real" / "a.bin"
    )


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("setup.bin", "setup (2).bin"),
        ("a.tar.gz", "a (2).tar.gz"),
        ("v1.2.zip", "v1.2 (2).zip"),
        ("README", "README (2)"),
    ],
)
def test_numbered_puts_the_number_before_the_suffix(name: str, expected: str) -> None:
    assert numbered(Path("/d") / name, 2) == Path("/d") / expected


def test_unique_path_passes_taken_destinations_and_files(tmp_path: Path) -> None:
    (tmp_path / "setup (1).bin").write_bytes(b"mine")
    taken = {destination_key(tmp_path / "setup.bin")}

    assert unique_path(tmp_path / "setup.bin", taken) == tmp_path / "setup (2).bin"
    assert unique_path(tmp_path / "other.bin", taken) == tmp_path / "other.bin"
