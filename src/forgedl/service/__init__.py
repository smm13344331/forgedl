"""Background download service for Forge-DL.

A persistent daemon that manages downloads independently of the TUI.
"""

from .client import IPCClient
from .download_handler import DownloadService
from .ipc import IPCProtocol, IPCProtocolError, IPCServer
from .lifecycle import ServiceLifecycle

__all__ = ["DownloadService", "IPCServer", "IPCProtocol", "IPCProtocolError", "IPCClient", "ServiceLifecycle"]
