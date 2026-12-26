"""Tests for one download's row in the interactive app (#16).

The row is Rich markup; these tests read its plain text, as the screen shows
it. The bar is 20 cells in all (filled ``#``, blank ``-``) at every
percentage, and only a running download shows a speed.
"""

from __future__ import annotations

import re

import pytest
from rich.cells import cell_len
from rich.text import Text

from forgedl.interactive.app import (
    FILENAME_WIDTH,
    PROGRESS_BAR_WIDTH,
    InteractiveDashboard,
)
from forgedl.interactive.app_state import AppState, DownloadView
from forgedl.models import DownloadStatus

# The bar, then the percentage: "##########---------- 50.0%".
BAR = re.compile(r"(#*)(-*) +\d+\.\d%")


def _view(
    status: str = "downloading",
    downloaded: int = 0,
    total: int | None = 200,
    speed: float = 0.0,
    name: str = "a.bin",
) -> DownloadView:
    return DownloadView(
        id=1,
        url="http://127.0.0.1:9/a.bin",
        output_path=f"/downloads/{name}",
        status=status,
        downloaded_bytes=downloaded,
        total_bytes=total,
        error=None,
        progress=100.0 * downloaded / total if total else 0.0,
        speed_bytes_per_sec=speed,
    )


@pytest.fixture
def row():
    dashboard = InteractiveDashboard(app_state=AppState())

    def render(view: DownloadView) -> str:
        return Text.from_markup(dashboard._render_download_row(view)).plain

    return render


def _bar(text: str) -> tuple[int, int]:
    """The filled and blank cells of a row's bar."""
    match = BAR.search(text)
    assert match, text
    return len(match.group(1)), len(match.group(2))


class TestBar:
    @pytest.mark.parametrize(
        ("downloaded", "filled", "shown"),
        [(0, 0, "  0.0%"), (100, 10, " 50.0%"), (200, 20, "100.0%")],
    )
    def test_the_bar_is_20_cells_and_filled_by_the_percentage(
        self, row, downloaded: int, filled: int, shown: str
    ) -> None:
        """Before #16 a full 20 blank cells followed the filled ones, so the
        bar was 40 cells and only half of it was filled at 100%."""
        text = row(_view(downloaded=downloaded))
        assert shown in text
        assert _bar(text) == (filled, PROGRESS_BAR_WIDTH - filled)
        assert PROGRESS_BAR_WIDTH == 20

    @pytest.mark.parametrize(
        ("downloaded", "filled"),
        [(1, 0), (9, 0), (10, 1), (139, 13), (199, 19)],
    )
    def test_the_filled_cells_are_rounded_down(
        self, row, downloaded: int, filled: int
    ) -> None:
        assert _bar(row(_view(downloaded=downloaded, total=200))) == (
            filled,
            PROGRESS_BAR_WIDTH - filled,
        )

    def test_a_percentage_shown_as_100_has_a_full_bar(self, row) -> None:
        """99.96% is shown as 100.0%, so its bar is full too."""
        text = row(_view(downloaded=9996, total=10000))
        assert "100.0%" in text
        assert _bar(text) == (20, 0)

    def test_a_finished_download_has_a_full_bar(self, row) -> None:
        text = row(_view(status="completed", downloaded=200, total=200))
        assert _bar(text) == (20, 0)


class TestSpeed:
    @pytest.mark.parametrize("status", list(DownloadStatus))
    def test_only_a_downloading_download_shows_its_speed(
        self, row, status: DownloadStatus
    ) -> None:
        """Before #16 a finished download kept the last speed the service
        sent. Verifying is not running either: no bytes come in while the
        file is checked."""
        text = row(_view(status=status.value, downloaded=100, speed=2048.0))
        if status is DownloadStatus.DOWNLOADING:
            assert text.endswith(" 2.0 KB/s")
        else:
            assert "/s" not in text

    def test_there_are_eight_states(self) -> None:
        assert {s.value for s in DownloadStatus} == {
            "pending",
            "downloading",
            "verifying",
            "verified",
            "completed",
            "paused",
            "failed",
            "cancelled",
        }

    def test_a_downloading_download_at_no_speed_shows_none(self, row) -> None:
        assert "/s" not in row(_view(downloaded=100, speed=0.0))


class TestColumns:
    """The file name takes 30 cells in every row, so the status, the bar and
    the percentage start at the same columns whatever the name's length (#117).
    Before, 'app1.bin', '[x] y.bin' and 'i2.bin' each put them elsewhere."""

    NAMES = [
        "app1.bin",
        "[x] y.bin",
        "i2.bin",
        "n" * 26 + ".bin",  # 30 cells
        "a-name-longer-than-thirty-cells.bin",  # cut, with an ellipsis
        "日本語のファイル.bin",  # wide characters: two cells each
        "日本語のファイル名がとても長いです.bin",  # cut in the middle of one
    ]

    @staticmethod
    def _columns(text: str) -> tuple[int, int, int]:
        """The cells before the status, the bar and the percentage."""
        status = text.index(" completed ") + 1
        bar = BAR.search(text)
        assert bar, text
        percent = text.index("100.0%")
        return tuple(cell_len(text[:at]) for at in (status, bar.start(), percent))

    def test_the_status_bar_and_percentage_start_at_the_same_columns(
        self, row
    ) -> None:
        rows = [
            row(_view(status="completed", downloaded=200, name=name))
            for name in self.NAMES
        ]
        # "  #1    " (8 cells), the name (30), a space: the status at 39; its 11
        # cells and a space: the bar at 51; its 20 and a space: the percentage.
        assert {self._columns(text) for text in rows} == {(39, 51, 72)}
        assert FILENAME_WIDTH == 30

    @pytest.mark.parametrize(
        ("name", "shown"),
        [
            ("app1.bin", "app1.bin" + " " * 22),
            ("n" * 26 + ".bin", "n" * 26 + ".bin"),
            (
                "a-name-longer-than-thirty-cells.bin",
                "a-name-longer-than-thirty-cel…",
            ),
            ("日本語のファイル名がとても長いです.bin", "日本語のファイル名がとても長… "),
        ],
    )
    def test_the_name_is_padded_or_cut_to_30_cells(
        self, row, name: str, shown: str
    ) -> None:
        text = row(_view(status="completed", downloaded=200, name=name))
        assert text.startswith(f"  #1    {shown} completed ")
        assert cell_len(shown) == FILENAME_WIDTH
