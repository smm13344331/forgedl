"""Tests for Forge-DL configuration management."""

from pathlib import Path

from forgedl.config import ConfigManager
from forgedl.models import DownloadConfig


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
