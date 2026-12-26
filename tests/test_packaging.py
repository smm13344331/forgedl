"""The package ships the licence it declares (#124): pyproject.toml names LICENSE
and NOTICE in license-files, and both files are at the top of the checkout."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

if sys.version_info >= (3, 11):
    import tomllib
else:
    import tomli as tomllib

ROOT = Path(__file__).resolve().parents[1]
LICENCE_FILES = ["LICENSE", "NOTICE"]


def _project() -> dict:
    return tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]


def test_the_declared_licence_is_apache_2():
    assert _project()["license"] == "Apache-2.0"


@pytest.mark.parametrize("name", LICENCE_FILES)
def test_license_files_names_it(name):
    assert name in _project().get("license-files", [])


@pytest.mark.parametrize("name", LICENCE_FILES)
def test_it_is_at_the_top_of_the_checkout(name):
    path = ROOT / name
    assert path.is_file()
    assert path.read_text().strip()
