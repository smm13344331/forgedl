"""Interactive CLI layer for Forge-DL.

This package implements the coordinated command interface that ``forgedl``
opens when run with no arguments. The design separates three concerns so that
input, command execution, and dashboard rendering never block one another:

- :class:`interactive.app_state.AppState` -- immutable download snapshots
  with a publish/subscribe bus. Producers (the service's stream) and
  consumers (rendering, command UI) never share mutable state.
- :class:`interactive.producer.ServiceProducer` -- the app's service I/O: it
  reads the service's event stream and runs each command, as asyncio tasks on
  prompt_toolkit's loop. The app runs no thread beside that loop.
- :class:`interactive.command_interface.CommandInterface` -- collects and
  validates command text, runs commands, and produces formatted output. It
  never touches the terminal directly.
- :class:`interactive.app.InteractiveDashboard` -- the single terminal owner.
  It owns the prompt_toolkit ``Application`` (sole screen/input/alt-screen
  authority), drives rendering via ``Application.invalidate`` (the thread-safe
  repaint trigger), and routes input to the command interface.

The terminal ownership contract: exactly one process-wide
:class:`prompt_toolkit.application.Application` instance is alive and running
at any time. All input is driven through it, and all redraws go through a
single :meth:`Application.invalidate` call. There is no competing
``select``/``os.read`` input loop and no competing Rich ``Live`` renderer.
"""

from .app import InteractiveDashboard, run_interactive
from .app_state import AppSnapshot, AppSnapshotBuilder, AppState, CommandFeedback
from .command_interface import CommandInterface
from .producer import ServiceProducer

__all__ = [
    "AppSnapshot",
    "AppSnapshotBuilder",
    "AppState",
    "CommandFeedback",
    "CommandInterface",
    "InteractiveDashboard",
    "ServiceProducer",
    "run_interactive",
]
