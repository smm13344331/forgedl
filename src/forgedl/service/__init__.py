"""Background download service for Forge-DL.

A persistent daemon that manages downloads independently of the TUI.
"""

from .download_handler import DownloadService
from .ipc import IPCServer, IPCProtocol, IPCProtocolError, IPCClient
from .lifecycle import ServiceLifecycle

__all__ = ["DownloadService", "IPCServer", "IPCProtocol", "IPCProtocolError", "IPCClient", "ServiceLifecycle"]