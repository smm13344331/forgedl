"""Centralized theme and styling for Forge-DL CLI.

This module provides semantic color styles for consistent visual appearance
across the dashboard and CLI components. All colors are defined semantically
by purpose rather than arbitrary decoration.

Compatible with:
- True-color terminals
- 256-color terminals
- Limited-color terminals
- NO_COLOR environment variable
- TERM=dumb
"""

from __future__ import annotations

import os
from typing import Optional

from rich.style import Style
from rich.console import Console
from rich.theme import Theme


def _supports_true_color(console: Optional[Console] = None) -> bool:
    """Check if the terminal supports true color."""
    # Check NO_COLOR environment variable
    if os.environ.get("NO_COLOR") is not None:
        return False
    
    # If we have a console, use its detection
    if console is not None:
        return console.is_terminal and console.encoding is not None
    
    # Default to true color when checking manually
    return True


def _supports_256_color() -> bool:
    """Check if terminal supports 256 colors."""
    term = os.environ.get("TERM", "")
    return term != "dumb" and "dumb" not in term


# Semantic color definitions for dashboard elements
# These are organized by semantic meaning, not arbitrary decoration
COLORS = {
    # Text hierarchy
    "primary_text": "bright_white",
    "secondary_text": "bright_black",
    "muted_text": "grey70",
    
    # Headers and titles
    "title": "bright_cyan",
    "heading": "bright_white",
    
    # Status colors for downloads
    "downloading": "bright_green",
    "completed": "green",
    "verified": "green",
    "paused": "bright_yellow",
    "failed": "bright_red",
    "cancelled": "grey70",
    "pending": "bright_blue",
    "queued": "magenta",
    "verifying": "blue",
    
    # Command interface
    "command_prompt": "bright_green",
    "command_input": "bright_white",
    
    # Message colors
    "success": "green",
    "warning": "yellow",
    "error": "red",
    
    # Interactive elements
    "border": "grey50",
    "selected": "bright_white",
    
    # Speed and progress
    "speed": "bright_cyan",
    "eta": "bright_yellow",
    
    # Service status
    "running": "green",
    "stopped": "red",
}


def get_theme(console: Optional[Console] = None) -> Theme:
    """Create a Rich Theme with semantic styles.
    
    Args:
        console: Optional console to check for color support
        
    Returns:
        A Rich Theme object with all semantic styles defined
    """
    # Check for NO_COLOR
    if os.environ.get("NO_COLOR") is not None:
        # Return minimal theme with no colors
        return Theme({
            "title": Style(),
            "heading": Style(),
            "primary": Style(),
            "secondary": Style(),
            "status_downloading": Style(),
            "status_completed": Style(),
            "status_failed": Style(),
            "status_paused": Style(),
            "prompt": Style(),
            "success": Style(),
            "error": Style(),
            "warning": Style(),
        })
    
    # Build styles from the semantic color mapping
    styles = {
        # Text styles
        "title": Style(color="bright_cyan", bold=True),
        "heading": Style(color="bright_white", bold=True),
        "primary": Style(color="bright_white"),
        "secondary": Style(color="bright_black"),
        "muted": Style(color="grey70"),
        
        # Status styles for downloads
        "status_downloading": Style(color="bright_green"),
        "status_completed": Style(color="green"),
        "status_verified": Style(color="green"),
        "status_paused": Style(color="bright_yellow", bold=True),
        "status_failed": Style(color="bright_red", bold=True),
        "status_cancelled": Style(color="grey70"),
        "status_pending": Style(color="bright_blue"),
        "status_queued": Style(color="magenta"),
        "status_verifying": Style(color="blue"),
        
        # Command interface
        "prompt": Style(color="bright_green", bold=True),
        "input": Style(color="bright_white"),
        
        # Message styles
        "success": Style(color="green"),
        "warning": Style(color="yellow", bold=True),
        "error": Style(color="red", bold=True),
        
        # Border styles
        "border": Style(color="grey50"),
        "selected": Style(color="bright_white", bold=True),
        
        # Progress styles
        "progress": Style(color="bright_green"),
        "speed": Style(color="bright_cyan"),
        "eta": Style(color="bright_yellow"),
        
        # Service status
        "running": Style(color="green"),
        "stopped": Style(color="red"),
    }
    
    return Theme(styles)


def get_status_style(status: str) -> Style:
    """Get the style for a download status.
    
    Uses semantic colors where:
    - Bright green = downloading in progress
    - Green = completed successfully
    - Yellow = paused
    - Red = failed/error
    - Grey = cancelled
    - Blue = pending/verifying
    """
    status_styles = {
        "downloading": Style(color="bright_green"),
        "completed": Style(color="green", bold=True),
        "verified": Style(color="green", bold=True),
        "paused": Style(color="bright_yellow", bold=True),  # Per requirements
        "failed": Style(color="bright_red", bold=True),  # Per requirements
        "cancelled": Style(color="grey70"),
        "pending": Style(color="bright_blue"),
        "queued": Style(color="magenta"),
        "verifying": Style(color="blue"),
    }
    return status_styles.get(status, Style(color="bright_white"))


def get_progress_bar_colors(status: str) -> tuple[Style, Style]:
    """Get progress bar colors for a download status.
    
    Returns (completed_style, remaining_style) tuple.
    """
    # Use a dark grey for the remaining portion for visibility against dark bg
    remaining_style = Style(color="grey15")  # Very dark grey for remaining
    
    if status == "completed":
        return Style(color="green"), remaining_style
    elif status == "paused":
        return Style(color="yellow"), remaining_style  # yellow is bright in most terminals
    elif status == "failed":
        return Style(color="bright_red"), remaining_style  # Per requirements: bright red
    elif status == "downloading":
        return Style(color="bright_green"), remaining_style  # Changed from cyan to bright_green per requirements
    else:
        return Style(color="bright_blue"), remaining_style


# Module-level console for theme detection
def is_high_contrast_mode() -> bool:
    """Check if high contrast mode is enabled via environment."""
    return os.environ.get("FORGE_DL_HIGH_CONTRAST", "").lower() in ("1", "true", "yes")


def get_console_style(use_theme: bool = True) -> Console:
    """Get a Console with appropriate theme settings.
    
    Args:
        use_theme: Whether to apply the semantic theme
        
    Returns:
        Configured Console instance
    """
    if use_theme:
        return Console(theme=get_theme())
    return Console()


# Predefined styles for direct use
PRIMARY_TEXT = Style(color="bright_white")
SECONDARY_TEXT = Style(color="bright_black")
MUTED_TEXT = Style(color="grey70")

TITLE_STYLE = Style(color="bright_cyan", bold=True)
HEADING_STYLE = Style(color="bright_white", bold=True)

PROMPT_STYLE = Style(color="bright_green", bold=True)
INPUT_STYLE = Style(color="bright_white")

SUCCESS_STYLE = Style(color="green")
WARNING_STYLE = Style(color="yellow", bold=True)
ERROR_STYLE = Style(color="red", bold=True)

# Border style for panels
BORDER_STYLE = Style(color="grey50")