"""Logging for ForgeDL: where the service's records go, and at what level.

Every module of the library and the service logs to a logger of its own,
``logging.getLogger(__name__)``, under the ``forgedl`` logger. Where the
records go is the running program's choice:

- The service (``python -m forgedl.service``) calls :func:`log_to_stderr`
  first and :func:`open_service_log` once it holds its lock. Its records go to
  its log file, ``service.log`` in the XDG state folder
  (``$XDG_STATE_HOME/forgedl``, by default ``~/.local/state/forgedl``),
  rotated at 1 MiB with 5 old files kept. Its warnings and errors also go to
  standard error, as ``[Service] Warning: ...`` and ``[Service] Error: ...``
  lines: the launcher writes them to ``service.log`` in the runtime folder and
  reads a failed start's error back from there
  (:func:`forgedl.service.lifecycle.read_start_error`). The service logs at
  ``info`` unless its ``--log-level`` option says otherwise (``forgedl service
  start --log-level debug``).
- The CLI sets nothing up: Python prints a warning or an error on standard
  error (``logging.lastResort``) and drops the rest.
- The interactive app shows the warnings in its output area
  (:class:`forgedl.interactive.app.InteractiveDashboard`).
"""

from __future__ import annotations

import logging
import os
import sys
from logging.handlers import RotatingFileHandler
from pathlib import Path

logger = logging.getLogger(__name__)

# The logger every module's logger is under.
PACKAGE_LOGGER = "forgedl"

# The service's log file, in the state folder.
SERVICE_LOG_NAME = "service.log"
# The log file is rotated when it would pass this size, and this many old
# files are kept (service.log.1 is the newest of them).
LOG_MAX_BYTES = 1024 * 1024
LOG_BACKUP_COUNT = 5

# The levels the service's --log-level takes, from the most said to the least.
LOG_LEVELS = {
    "debug": logging.DEBUG,
    "info": logging.INFO,
    "warning": logging.WARNING,
    "error": logging.ERROR,
}
DEFAULT_LOG_LEVEL = "info"

# Each line of the log file.
_FILE_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"


def state_dir() -> Path:
    """ForgeDL's XDG state folder: ``$XDG_STATE_HOME/forgedl``.

    A relative ``XDG_STATE_HOME`` is ignored, as the XDG spec says, and the
    default ``~/.local/state`` is used.
    """
    state_home = os.environ.get("XDG_STATE_HOME")
    base = Path(state_home) if state_home else None
    if base is None or not base.is_absolute():
        base = Path.home() / ".local" / "state"
    return base / "forgedl"


def service_log_path() -> Path:
    """The service's log file."""
    return state_dir() / SERVICE_LOG_NAME


def parse_level(name: str) -> int:
    """The logging level for one of :data:`LOG_LEVELS`' names (any case).

    :raises ValueError: for any other name.
    """
    try:
        return LOG_LEVELS[name.strip().lower()]
    except KeyError:
        raise ValueError(
            f"Unknown log level {name!r}: use one of {', '.join(LOG_LEVELS)}"
        ) from None


class StartOutputFormatter(logging.Formatter):
    """Writes a record as ``[Service] Error: message`` (``Warning``, ...).

    The launcher reads a failed start's cause from the last line that begins
    with ``[Service] Error:`` (``SERVICE_ERROR_PREFIX``).
    """

    def formatMessage(self, record: logging.LogRecord) -> str:
        return f"[Service] {record.levelname.capitalize()}: {record.message}"


def log_to_stderr(level: int) -> None:
    """Set the service's logging up: its own records at ``level`` and up,
    other libraries' warnings and errors, and every warning and error also on
    standard error.

    The log file comes later (:func:`open_service_log`), once the service
    holds its lock: an instance that finds another running exits without
    writing to the other one's file.
    """
    root = logging.getLogger()
    root.setLevel(logging.WARNING)
    logging.getLogger(PACKAGE_LOGGER).setLevel(level)
    stderr = logging.StreamHandler(sys.stderr)
    stderr.setLevel(logging.WARNING)
    stderr.setFormatter(StartOutputFormatter())
    root.addHandler(stderr)


def open_service_log(path: Path | None = None) -> Path | None:
    """Send every record to the rotated log file at ``path``
    (:func:`service_log_path` by default).

    Returns the path, or None when the file cannot be opened: that is logged
    as a warning, and the service goes on with standard error alone.
    """
    path = path or service_log_path()
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        handler = RotatingFileHandler(
            path,
            maxBytes=LOG_MAX_BYTES,
            backupCount=LOG_BACKUP_COUNT,
            encoding="utf-8",
        )
    except OSError as exc:
        logger.warning(
            "Cannot write the log file %s (%s): logging to standard error only",
            path,
            exc,
        )
        return None
    handler.setFormatter(logging.Formatter(_FILE_FORMAT))
    logging.getLogger().addHandler(handler)
    return path


__all__ = [
    "DEFAULT_LOG_LEVEL",
    "LOG_BACKUP_COUNT",
    "LOG_LEVELS",
    "LOG_MAX_BYTES",
    "PACKAGE_LOGGER",
    "SERVICE_LOG_NAME",
    "StartOutputFormatter",
    "log_to_stderr",
    "open_service_log",
    "parse_level",
    "service_log_path",
    "state_dir",
]
