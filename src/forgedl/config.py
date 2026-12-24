"""Configuration management for Forge-DL."""

import logging
import os
import sys
from pathlib import Path

import tomli_w

from .models import DownloadConfig

if sys.version_info >= (3, 11):
    import tomllib
else:
    import tomli as tomllib

logger = logging.getLogger(__name__)

# The download folder's key in config.toml (settings.py's ``output-dir``).
DOWNLOAD_DIR_KEY = "download_dir"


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
        "progress_interval_ms",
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

    def _read(self) -> dict:
        """The file's settings, or none when it is missing or cannot be read."""

        if not self.config_file.exists():
            return {}

        try:
            with self.config_file.open("rb") as file:
                return tomllib.load(file)
        except (tomllib.TOMLDecodeError, OSError) as exc:
            logger.error("Error reading config %s: %s", self.config_file, exc)
            return {}

    def load_download_dir(self) -> Path | None:
        """The ``download_dir`` setting (``output-dir``, settings.py): the
        folder the browser extension's downloads are saved in (#22). None when
        it is not set, or not text."""

        value = self._read().get(DOWNLOAD_DIR_KEY)
        if not isinstance(value, str) or not value.strip():
            return None
        return Path(value.strip()).expanduser()

    def load_config(self) -> DownloadConfig:
        """Load configuration from file or return defaults."""

        if not self.config_file.exists():
            return DownloadConfig()

        try:
            # tomllib reads bytes: TOML files are UTF-8 by definition.
            with self.config_file.open("rb") as file:
                config_data = tomllib.load(file)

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
            tomllib.TOMLDecodeError,
            OSError,
            TypeError,
            ValueError,
        ) as exc:
            logger.error(
                "Error loading config %s: %s; the defaults apply",
                self.config_file,
                exc,
            )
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
            "progress_interval_ms": config.progress_interval_ms,
        }

        # TOML has no null: no limit (None) leaves the key out, as the toml
        # package did before, and loading then gives the default (None).
        if config.bandwidth_limit is not None:
            config_data["bandwidth_limit"] = config.bandwidth_limit

        # The download folder is not a DownloadConfig field: a change of the
        # other settings keeps it as it was written.
        download_dir = self._read().get(DOWNLOAD_DIR_KEY)
        if isinstance(download_dir, str):
            config_data[DOWNLOAD_DIR_KEY] = download_dir

        # tomli_w writes bytes, UTF-8 encoded.
        with self.config_file.open("wb") as file:
            tomli_w.dump(config_data, file)
