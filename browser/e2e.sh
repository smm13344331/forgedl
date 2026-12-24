#!/bin/sh
# The browser extension's end-to-end test (#22), run as root in a Debian trixie
# container that has uv (ghcr.io/astral-sh/uv:*-trixie-slim). CI's browser job
# runs it in its job container; locally it runs only in such a container
# (browser/README.md gives the command).
#
# It installs Firefox ESR, Chromium and chromedriver, then runs
# tests/test_browser_extension_e2e.py with FORGEDL_BROWSER_E2E=1; Selenium
# fetches geckodriver. Extra arguments go to pytest.
set -eu
cd "$(dirname "$0")/.."

export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq --no-install-recommends \
    ca-certificates bzip2 xz-utils firefox-esr chromium chromium-driver >/dev/null
firefox-esr --version
chromium --version
chromedriver --version

# The test's virtual environment and caches stay out of the checkout.
export UV_PROJECT_ENVIRONMENT="${UV_PROJECT_ENVIRONMENT:-/tmp/forgedl-e2e/venv}"
export UV_CACHE_DIR="${UV_CACHE_DIR:-/tmp/forgedl-e2e/uv-cache}"
export SE_CACHE_PATH="${SE_CACHE_PATH:-/tmp/forgedl-e2e/selenium}"
export PYTHONDONTWRITEBYTECODE=1
uv sync --locked --extra dev --extra e2e

FORGEDL_BROWSER_E2E=1 exec uv run --no-sync pytest -ra -p no:cacheprovider \
    tests/test_browser_extension_e2e.py "$@"
