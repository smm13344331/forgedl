"""Allow Forge-DL to run as a Python module.

The main entry point launches the CLI dashboard when no arguments are provided,
or runs the Typer CLI commands when arguments are provided.
"""

import os
import sys
from pathlib import Path

from rich.console import Console


def main() -> None:
    """Main entry point."""
    # If no arguments, launch the CLI dashboard (single-terminal-owner layer)
    if len(sys.argv) == 1:
        from forgedl.interactive import run_interactive

        exit_code = run_interactive()
        raise SystemExit(exit_code)
    else:
        # Otherwise, run Typer CLI commands
        from forgedl.cli import app

        app()


if __name__ == "__main__":
    main()