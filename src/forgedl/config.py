"""Configuration management for Forge-DL."""

import os
from pathlib import Path

import toml

from .models import DownloadConfig


class ConfigManager:
    """Manage application configuration."""

    CONFIG_FIELDS = {
        "chunk_size",
        "min_file_size",
        "min_chunk_size",
        "max_concurrent_files",
        "max_concurrent_chunks_per_file",
        "max_http_requests",
        "timeout",
        "retry_attempts",
        "retry_backoff_base",
        "retry_backoff_max",
        "max_redirects",
        "bandwidth_limit",
    }

    def __init__(self) -> None:
        """Initialize configuration manager."""

        xdg_config_home = os.environ.get("XDG_CONFIG_HOME")

        if xdg_config_home:
            config_base = Path(xdg_config_home)
            if not config_base.is_absolute():
                config_base = Path.home() / ".config"
        else:
            config_base = Path.home() / ".config"

        self.config_dir = config_base / "forgedl"
        self.config_file = self.config_dir / "config.toml"

    def get_config_path(self) -> Path:
        """Get the configuration file path."""

        return self.config_file

    def load_config(self) -> DownloadConfig:
        """Load configuration from file or return defaults."""

        if not self.config_file.exists():
            return DownloadConfig()

        try:
            config_data = toml.load(self.config_file)

            # Migrate the legacy setting.
            if (
                "max_concurrent" in config_data
                and "max_concurrent_files" not in config_data
            ):
                config_data["max_concurrent_files"] = (
                    config_data["max_concurrent"]
                )

            # Ignore the legacy alias after migration.
            config_data.pop("max_concurrent", None)

            # Ignore unknown configuration keys.
            filtered_config = {
                key: value
                for key, value in config_data.items()
                if key in self.CONFIG_FIELDS
            }

            return DownloadConfig(**filtered_config)

        except (
            toml.TomlDecodeError,
            OSError,
            TypeError,
            ValueError,
        ) as exc:
            print(f"Error loading config: {exc}")
            return DownloadConfig()

    def save_config(self, config: DownloadConfig) -> None:
        """Save configuration to file."""

        self.config_dir.mkdir(parents=True, exist_ok=True)

        config_data = {
            "chunk_size": config.chunk_size,
            "min_file_size": config.min_file_size,
            "min_chunk_size": config.min_chunk_size,
            "max_concurrent_files": config.max_concurrent_files,
            "max_concurrent_chunks_per_file": (
                config.max_concurrent_chunks_per_file
            ),
            "max_http_requests": config.max_http_requests,
            "timeout": config.timeout,
            "retry_attempts": config.retry_attempts,
            "retry_backoff_base": config.retry_backoff_base,
            "retry_backoff_max": config.retry_backoff_max,
            "max_redirects": config.max_redirects,
        }

        # Always include bandwidth_limit (even when None for clarity)
        # Store as null or the actual value
        config_data["bandwidth_limit"] = config.bandwidth_limit

        with self.config_file.open("w", encoding="utf-8") as file:
            toml.dump(config_data, file)
