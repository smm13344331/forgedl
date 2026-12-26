"""Tests for Forge-DL configuration management."""

import shutil
from dataclasses import fields
from pathlib import Path

import pytest

from forgedl.config import ConfigManager
from forgedl.models import DownloadConfig
from forgedl.settings import parse_value, resolve_setting

FIXTURES = Path(__file__).parent / "fixtures"

# Config files the toml package (0.10.2) wrote through save_config before
# ForgeDL moved to tomllib and tomli-w, with the values each was written from.
# toml left a None out, so the unlimited one has no bandwidth_limit key.
OLD_TOML_CONFIGS = {
    "config_toml_0_10_2.toml": DownloadConfig(
        chunk_size=8 * 1024 * 1024,
        min_file_size=2 * 1024 * 1024,
        min_chunk_size=512 * 1024,
        max_concurrent_files=6,
        max_concurrent_chunks_per_file=3,
        max_http_requests=12,
        timeout=45.5,
        retry_attempts=7,
        retry_backoff_base=2.5,
        retry_backoff_max=90.0,
        max_redirects=9,
        bandwidth_limit=2 * 1024 * 1024,
    ),
    "config_toml_0_10_2_unlimited.toml": DownloadConfig(
        chunk_size=2 * 1024 * 1024,
        max_concurrent_files=2,
        timeout=15.0,
        retry_attempts=1,
        bandwidth_limit=None,
    ),
}


def assert_same_config(loaded: DownloadConfig, expected: DownloadConfig) -> None:
    """Assert equal values of the same types (an int stays an int, a float a float)."""
    assert loaded == expected
    for item in fields(DownloadConfig):
        assert type(getattr(loaded, item.name)) is type(
            getattr(expected, item.name)
        ), item.name


def test_config_path_uses_xdg_config_home(tmp_path: Path, monkeypatch) -> None:
    """Test that config path uses XDG_CONFIG_HOME."""
    config_home = tmp_path / "config"
    monkeypatch.setenv("XDG_CONFIG_HOME", str(config_home))

    manager = ConfigManager()

    assert manager.get_config_path() == config_home / "forgedl" / "config.toml"


def test_missing_config_returns_defaults(tmp_path: Path, monkeypatch) -> None:
    """Test that missing config returns defaults."""
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))

    manager = ConfigManager()
    config = manager.load_config()

    assert config == DownloadConfig()


def test_save_and_load_config(tmp_path: Path, monkeypatch) -> None:
    """Test saving and loading config."""
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))

    manager = ConfigManager()

    original = DownloadConfig(
        chunk_size=4 * 1024 * 1024,
        min_file_size=1 * 1024 * 1024,
        min_chunk_size=1 * 1024 * 1024,
        max_concurrent_files=4,
        max_concurrent_chunks_per_file=4,
        max_http_requests=8,
        timeout=30,
        retry_attempts=3,
        retry_backoff_base=1.5,
        retry_backoff_max=30.0,
        max_redirects=5,
        bandwidth_limit=None,
    )

    manager.save_config(original)
    loaded = manager.load_config()

    assert loaded == original
    assert manager.get_config_path().is_file()


def test_invalid_config_returns_defaults(tmp_path: Path, monkeypatch) -> None:
    """Test that invalid config returns defaults."""
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))

    manager = ConfigManager()
    manager.config_dir.mkdir(parents=True)
    manager.config_file.write_text(
        "this is not valid TOML = = =",
        encoding="utf-8",
    )

    assert manager.load_config() == DownloadConfig()


def test_unknown_config_key_returns_defaults(tmp_path: Path, monkeypatch) -> None:
    """Test that unknown config keys return defaults."""
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))

    manager = ConfigManager()
    manager.config_dir.mkdir(parents=True)
    manager.config_file.write_text(
        "unknown_setting = true",
        encoding="utf-8",
    )

    assert manager.load_config() == DownloadConfig()


def test_legacy_max_concurrent_migration(tmp_path: Path, monkeypatch) -> None:
    """Test migration from legacy max_concurrent to max_concurrent_files."""
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))

    manager = ConfigManager()
    manager.config_dir.mkdir(parents=True)
    manager.config_file.write_text(
        """
max_concurrent = 8
chunk_size = 8388608
min_file_size = 1048576
min_chunk_size = 1048576
max_http_requests = 16
timeout = 60
retry_attempts = 5
retry_backoff_base = 2.0
retry_backoff_max = 60.0
max_redirects = 10
bandwidth_limit = 2097152
""",
        encoding="utf-8",
    )

    loaded = manager.load_config()

    # Verify legacy field was migrated
    assert loaded.max_concurrent_files == 8
    # Verify other fields were loaded correctly
    assert loaded.chunk_size == 8388608
    assert loaded.min_file_size == 1048576
    assert loaded.min_chunk_size == 1048576
    assert loaded.max_http_requests == 16
    assert loaded.timeout == 60
    assert loaded.retry_attempts == 5
    assert loaded.retry_backoff_base == 2.0
    assert loaded.retry_backoff_max == 60.0
    assert loaded.max_redirects == 10
    assert loaded.bandwidth_limit == 2097152


def test_legacy_config_with_new_field_priority(tmp_path: Path, monkeypatch) -> None:
    """Test that new fields take priority over legacy fields."""
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))

    manager = ConfigManager()
    manager.config_dir.mkdir(parents=True)
    manager.config_file.write_text(
        """
max_concurrent = 8
max_concurrent_files = 4
chunk_size = 8388608
min_file_size = 1048576
min_chunk_size = 1048576
max_http_requests = 16
timeout = 60
retry_attempts = 5
retry_backoff_base = 2.0
retry_backoff_max = 60.0
max_redirects = 10
bandwidth_limit = 2097152
""",
        encoding="utf-8",
    )

    loaded = manager.load_config()

    # Verify new field takes priority
    assert loaded.max_concurrent_files == 4
    # Verify other fields were loaded correctly
    assert loaded.chunk_size == 8388608


def test_invalid_config_with_unknown_fields(tmp_path: Path, monkeypatch) -> None:
    """Test that invalid config with unknown fields returns defaults."""
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))

    manager = ConfigManager()
    manager.config_dir.mkdir(parents=True)
    manager.config_file.write_text(
        """
max_concurrent = 8
unknown_field = "value"
chunk_size = "not_a_number"
""",
        encoding="utf-8",
    )

    # Should return defaults due to invalid chunk_size
    assert manager.load_config() == DownloadConfig()


def test_config_with_all_defaults(tmp_path: Path, monkeypatch) -> None:
    """Test config with all default values."""
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))

    manager = ConfigManager()
    manager.config_dir.mkdir(parents=True)
    manager.config_file.write_text("", encoding="utf-8")

    loaded = manager.load_config()

    assert loaded == DownloadConfig()


def test_non_utf8_config_returns_defaults(tmp_path: Path, monkeypatch) -> None:
    """A config file that is not UTF-8 (TOML's encoding) gives the defaults."""
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))

    manager = ConfigManager()
    manager.config_dir.mkdir(parents=True)
    manager.config_file.write_bytes(b"timeout = 10.0\n# \xff\xfe\n")

    assert manager.load_config() == DownloadConfig()


@pytest.mark.parametrize("name", sorted(OLD_TOML_CONFIGS))
def test_config_written_by_old_toml_package_loads(
    name: str, tmp_path: Path, monkeypatch
) -> None:
    """A config.toml the old toml package wrote loads to the values it held."""
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
    expected = OLD_TOML_CONFIGS[name]

    manager = ConfigManager()
    manager.config_dir.mkdir(parents=True)
    shutil.copyfile(FIXTURES / name, manager.config_file)

    assert_same_config(manager.load_config(), expected)

    # Writing it back with tomli-w and reading it again keeps every value.
    manager.save_config(manager.load_config())
    assert_same_config(manager.load_config(), expected)


@pytest.mark.parametrize("bandwidth_limit", [None, 3 * 1024 * 1024])
def test_save_then_load_round_trip(
    bandwidth_limit: int | None, tmp_path: Path, monkeypatch
) -> None:
    """Every field survives a write then a read; no limit leaves the key out."""
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))

    manager = ConfigManager()
    original = DownloadConfig(
        chunk_size=16 * 1024 * 1024,
        min_file_size=4 * 1024 * 1024,
        min_chunk_size=2 * 1024 * 1024,
        max_concurrent_files=5,
        max_concurrent_chunks_per_file=6,
        max_http_requests=20,
        timeout=12.25,
        retry_attempts=4,
        retry_backoff_base=3.0,
        retry_backoff_max=45.5,
        max_redirects=0,
        bandwidth_limit=bandwidth_limit,
        progress_interval_ms=175,
    )

    manager.save_config(original)

    assert_same_config(manager.load_config(), original)
    written = manager.get_config_path().read_text(encoding="utf-8")
    assert ("bandwidth_limit" in written) is (bandwidth_limit is not None)


def test_progress_interval_is_one_setting(tmp_path: Path, monkeypatch) -> None:
    """#5: the time between two progress updates of a download is one setting,
    ``progress_interval_ms``: 100 by default (10 a second), 100 to 200 (10 to
    5 a second) accepted, read from config.toml."""
    assert DownloadConfig().progress_interval_ms == 100
    for accepted in (100, 150, 200):
        config = DownloadConfig(progress_interval_ms=accepted)
        assert config.progress_interval_ms == accepted

    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
    manager = ConfigManager()
    manager.config_dir.mkdir(parents=True)
    manager.config_file.write_text("progress_interval_ms = 150\n", encoding="utf-8")
    assert manager.load_config().progress_interval_ms == 150

    setting = resolve_setting("progress-interval")
    assert setting.key == "progress_interval_ms"
    assert parse_value(setting, "150") == 150


@pytest.mark.parametrize("wrong", [99, 201, 0, -100, 150.5, "150", True, None])
def test_a_progress_interval_outside_100_to_200_is_refused(wrong) -> None:
    with pytest.raises(ValueError) as refused:
        DownloadConfig(progress_interval_ms=wrong)
    assert str(refused.value) == (
        "progress_interval_ms must be a whole number of milliseconds from 100 "
        f"to 200 (10 to 5 progress updates a second), not {wrong!r}"
    )


@pytest.mark.parametrize("value", ["50", "250", '"fast"'])
def test_a_config_file_with_a_wrong_progress_interval_is_refused_with_a_message(
    value: str, tmp_path: Path, monkeypatch, caplog
) -> None:
    """The service loads its config at start: a wrong interval there is refused
    with the message in its log, and the defaults apply."""
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
    manager = ConfigManager()
    manager.config_dir.mkdir(parents=True)
    manager.config_file.write_text(
        f"progress_interval_ms = {value}\n", encoding="utf-8"
    )

    with caplog.at_level("ERROR", logger="forgedl.config"):
        assert manager.load_config() == DownloadConfig()
    [record] = caplog.records
    assert record.levelname == "ERROR"
    message = record.getMessage()
    assert message.startswith(
        f"Error loading config {manager.config_file}: progress_interval_ms must be"
    )
    assert "from 100 to 200" in message
    assert message.endswith("; the defaults apply")


@pytest.mark.parametrize("value", ["nan", "+nan", "-nan", "inf", "+inf", "-inf"])
@pytest.mark.parametrize("key", ["timeout", "retry_backoff_base", "chunk_size"])
def test_a_config_file_with_a_number_that_is_not_finite_is_refused_with_a_message(
    key: str, value: str, tmp_path: Path, monkeypatch, caplog
) -> None:
    """TOML's nan and inf are wrong values, refused as 0 or a negative is: the
    message in the service's log, and the defaults apply."""
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
    manager = ConfigManager()
    manager.config_dir.mkdir(parents=True)
    manager.config_file.write_text(f"{key} = {value}\n", encoding="utf-8")

    with caplog.at_level("ERROR", logger="forgedl.config"):
        assert manager.load_config() == DownloadConfig()
    [record] = caplog.records
    assert record.levelname == "ERROR"
    assert record.getMessage() == (
        f"Error loading config {manager.config_file}: {key} must be a finite "
        f"number, not {float(value)!r}; the defaults apply"
    )


def test_the_download_folder_is_read_from_download_dir(tmp_path: Path, monkeypatch) -> None:
    """``output-dir`` is ``download_dir`` in config.toml: the browser extension's
    downloads are saved there (#22)."""
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    manager = ConfigManager()
    assert manager.load_download_dir() is None

    manager.config_dir.mkdir(parents=True)
    manager.config_file.write_text('download_dir = "~/Saved files"\n', encoding="utf-8")
    assert manager.load_download_dir() == tmp_path / "home" / "Saved files"

    manager.config_file.write_text("download_dir = 5\n", encoding="utf-8")
    assert manager.load_download_dir() is None


def test_saving_the_settings_keeps_the_download_folder(tmp_path: Path, monkeypatch) -> None:
    """``download_dir`` is no DownloadConfig field: a SET_CONFIG keeps it."""
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
    manager = ConfigManager()
    manager.config_dir.mkdir(parents=True)
    manager.config_file.write_text('download_dir = "/data/in"\n', encoding="utf-8")

    manager.save_config(DownloadConfig(max_concurrent_files=2))

    assert manager.load_download_dir() == Path("/data/in")
    assert manager.load_config().max_concurrent_files == 2
