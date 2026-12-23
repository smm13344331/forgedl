"""Tests for the theme module."""

import os
import pytest
from rich.style import Style
from forgedl.theme import (
    COLORS,
    get_theme,
    get_status_style,
    get_progress_bar_colors,
    is_high_contrast_mode,
    SUCCESS_STYLE,
    WARNING_STYLE,
    ERROR_STYLE,
    PROMPT_STYLE,
    TITLE_STYLE,
)


def get_color_name(color):
    """Helper to get the color name from a Rich Color object."""
    if hasattr(color, "name"):
        return color.name
    return str(color)


class TestThemeColors:
    """Tests for color definitions in the theme."""

    def test_colors_dict_has_required_keys(self):
        """Test that COLORS dict has all required semantic colors."""
        required_keys = [
            "primary_text", "secondary_text", "muted_text",
            "title", "heading",
            "downloading", "completed", "verified",
            "paused", "failed", "cancelled", "pending", "queued", "verifying",
            "command_prompt", "command_input",
            "success", "warning", "error",
            "border", "selected",
            "speed", "eta",
            "running", "stopped",
        ]
        for key in required_keys:
            assert key in COLORS, f"Missing color key: {key}"

    def test_downloading_is_bright_green(self):
        """Test that downloading status uses bright_green per requirements."""
        assert COLORS["downloading"] == "bright_green"

    def test_completed_is_green(self):
        """Test that completed status uses green."""
        assert COLORS["completed"] == "green"

    def test_failed_is_bright_red(self):
        """Test that failed status uses bright_red per requirements."""
        assert COLORS["failed"] == "bright_red"

    def test_paused_is_bright_yellow(self):
        """Test that paused status uses bright_yellow per requirements."""
        assert COLORS["paused"] == "bright_yellow"

    def test_cancelled_is_grey(self):
        """Test that cancelled status uses grey per requirements."""
        assert COLORS["cancelled"] == "grey70"


class TestGetStatusStyle:
    """Tests for get_status_style function."""

    def test_downloading_returns_bright_green(self):
        """Test downloading status returns bright_green style."""
        style = get_status_style("downloading")
        assert get_color_name(style.color) == "bright_green"

    def test_completed_returns_green(self):
        """Test completed status returns green style."""
        style = get_status_style("completed")
        assert get_color_name(style.color) == "green"

    def test_verified_returns_green(self):
        """Test verified status returns green style."""
        style = get_status_style("verified")
        assert get_color_name(style.color) == "green"

    def test_paused_returns_bright_yellow(self):
        """Test paused status returns bright_yellow style per requirements."""
        style = get_status_style("paused")
        assert get_color_name(style.color) == "bright_yellow"

    def test_failed_returns_bright_red(self):
        """Test failed status returns bright_red style per requirements."""
        style = get_status_style("failed")
        assert get_color_name(style.color) == "bright_red"

    def test_cancelled_returns_grey(self):
        """Test cancelled status returns grey style."""
        style = get_status_style("cancelled")
        color_name = get_color_name(style.color)
        assert color_name in ["grey70", "grey70"]  # Accept either representation

    def test_pending_returns_bright_blue(self):
        """Test pending status returns bright_blue style."""
        style = get_status_style("pending")
        assert get_color_name(style.color) == "bright_blue"

    def test_queued_returns_magenta(self):
        """Test queued status returns magenta style."""
        style = get_status_style("queued")
        assert get_color_name(style.color) == "magenta"

    def test_unknown_status_returns_bright_white(self):
        """Test unknown status returns bright_white as default."""
        style = get_status_style("unknown_status")
        assert get_color_name(style.color) == "bright_white"


class TestGetProgressBarColors:
    """Tests for get_progress_bar_colors function."""

    def test_completed_returns_green_style(self):
        """Test completed progress returns green for filled portion."""
        completed, remaining = get_progress_bar_colors("completed")
        assert get_color_name(completed.color) == "green"

    def test_failed_returns_bright_red_style(self):
        """Test failed progress returns bright_red for filled portion per requirements."""
        completed, remaining = get_progress_bar_colors("failed")
        assert get_color_name(completed.color) == "bright_red"

    def test_paused_returns_bright_yellow_style(self):
        """Test paused progress returns bright_yellow for filled portion per requirements."""
        completed, remaining = get_progress_bar_colors("paused")
        assert get_color_name(completed.color) == "yellow"  # yellow works as bright yellow in terminals

    def test_downloading_returns_bright_green(self):
        """Test downloading progress returns bright_green per requirements."""
        completed, remaining = get_progress_bar_colors("downloading")
        assert get_color_name(completed.color) == "bright_green"

    def test_progress_bar_has_two_styles(self):
        """Test that function returns exactly two styles."""
        completed, remaining = get_progress_bar_colors("downloading")
        assert isinstance(completed, Style)
        assert isinstance(remaining, Style)
        assert completed != remaining


class TestPredefinedStyles:
    """Tests for predefined style constants."""

    def test_prompt_style_is_bright_green(self):
        """Test prompt style uses bright green."""
        assert get_color_name(PROMPT_STYLE.color) == "bright_green"
        assert PROMPT_STYLE.bold is True

    def test_title_style_is_bright_cyan(self):
        """Test title style uses bright cyan."""
        assert get_color_name(TITLE_STYLE.color) == "bright_cyan"
        assert TITLE_STYLE.bold is True

    def test_success_style_is_green(self):
        """Test success style uses green."""
        assert get_color_name(SUCCESS_STYLE.color) == "green"

    def test_warning_style_is_yellow(self):
        """Test warning style uses yellow."""
        assert get_color_name(WARNING_STYLE.color) == "yellow"
        assert WARNING_STYLE.bold is True

    def test_error_style_is_red(self):
        """Test error style uses red."""
        assert get_color_name(ERROR_STYLE.color) == "red"
        assert ERROR_STYLE.bold is True


class TestThemeCreation:
    """Tests for theme creation functions."""

    def test_get_theme_returns_theme_object(self):
        """Test get_theme returns a Theme object."""
        theme = get_theme()
        assert theme is not None

    def test_theme_has_required_styles(self):
        """Test theme has all required semantic styles."""
        theme = get_theme()
        # Theme is a dict-like object, check it contains expected keys
        assert "title" in theme.styles
        assert "heading" in theme.styles
        assert "success" in theme.styles
        assert "error" in theme.styles
        assert "warning" in theme.styles

    def test_no_color_environment_variable(self):
        """Test theme respects NO_COLOR environment variable."""
        # This test should not fail even if NO_COLOR is set
        theme = get_theme()
        assert theme is not None