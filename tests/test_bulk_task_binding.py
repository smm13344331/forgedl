"""Bulk retry and resume start one task per download, each with its own download.

The tasks are coroutines created inside a loop over the downloads and run after
the loop has finished. A coroutine that read the loop variable when it ran would
see only the last download, so every task would download the last one.
"""

import asyncio
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from forgedl.models import Download, DownloadStatus
from forgedl.service.download_handler import DownloadService
from forgedl.service.lifecycle import ServiceLifecycle


def _make_service(tmp_path: Path, downloads: list[Download], started: list[int]):
    service = DownloadService(ServiceLifecycle(str(tmp_path / "run")))
    service.database = MagicMock()
    service.database.list_downloads.return_value = downloads

    async def fake_download(
        download: Download, config, site=None, owns_partial_file=False
    ) -> None:
        started.append(download.id)

    service.download_manager = MagicMock()
    service.download_manager.download = fake_download
    return service


def _downloads(tmp_path: Path, status: DownloadStatus) -> list[Download]:
    return [
        Download(
            url=f"http://localhost/file{i}",
            output_path=tmp_path / f"file{i}",
            id=i,
            status=status,
        )
        for i in (1, 2, 3)
    ]


@pytest.mark.parametrize(
    ("method", "status"),
    [
        ("bulk_resume_downloads", DownloadStatus.PAUSED),
        ("bulk_retry_downloads", DownloadStatus.FAILED),
    ],
)
async def test_each_bulk_task_downloads_its_own_download(
    tmp_path: Path, method: str, status: DownloadStatus
) -> None:
    started: list[int] = []
    service = _make_service(tmp_path, _downloads(tmp_path, status), started)

    getattr(service, method)({})
    await asyncio.gather(*service.download_tasks.values())

    assert sorted(started) == [1, 2, 3]
