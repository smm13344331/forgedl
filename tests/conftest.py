"""Shared pytest configuration for Forge-DL tests.

The service and the CLI must resolve exactly one canonical database location
(``cli.get_database_path``). The previous attempt to keep services "isolated"
by pointing them at ``runtime_dir/downloads.db`` broke that invariant and is the
cause of the post-restart records-disappeared regression.

This fixture restores a single canonical database location by isolating the
environment variables that drive it. Every test runs against a private,
temporarily-created data directory, so the suite never creates, reads from, or
otherwise touches the user's production database.
"""

import os
from pathlib import Path

import pytest


@pytest.fixture(autouse=True)
def isolate_forgedl_environment(tmp_path, monkeypatch):
    """Redirect Forge-DL's canonical data/runtime/config paths to a sandbox.

    ``XDG_DATA_HOME`` is the sole variable that ``cli.get_database_path`` uses to
    resolve ``<XDG_DATA_HOME>/forgedl/downloads.db``, so isolating it keeps the
    service and CLI on the same private database without diverging their path
    logic. The data directory is private and per-session, so nothing the service
    does during a test can leak into the production database.
    """
    # Point the canonical XDG directories at a private, per-session sandbox. The
    # directories need not exist here: Forge-DL creates them on demand, and the
    # service only opens the database once it actually starts.
    data_dir = tmp_path / "data"
    runtime_dir = tmp_path / "runtime"

    # Private, absolute data dir -> private canonical database.
    monkeypatch.setenv("XDG_DATA_HOME", str(data_dir))
    # Private runtime dir for IPC sockets / singleton / db coordination locks.
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(runtime_dir))
    # Private config dir so config-dependent tests stay isolated too.
    monkeypatch.setenv("XDG_CONFIG_HOME", str(runtime_dir))

    yield {
        "data_dir": runtime_dir,
        "runtime_dir": runtime_dir,
    }
