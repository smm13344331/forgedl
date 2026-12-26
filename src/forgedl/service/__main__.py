"""Main entry point for the Forge-DL background service."""

import argparse
import asyncio
import logging
import math
import os
import signal
import sys
from pathlib import Path

from .. import logs
from .download_handler import DownloadService, StopDeadline
from .ipc import IPCServer
from .lifecycle import ALREADY_RUNNING_EXIT_CODE, SHUTDOWN_TIMEOUT, ServiceLifecycle

# Run as ``python -m forgedl.service``, this module is ``__main__``: its logger
# is named for the package, so it is under ``forgedl`` with the others.
logger = logging.getLogger("forgedl.service")


class Shutdown:
    """The service's stop, asked for by SIGTERM, SIGINT or a ``SHUTDOWN`` request.

    ``deadline`` is when the stop ends its wait for the running downloads and
    pauses the rest: an ask's ``timeout`` (the request's own, or
    :data:`SHUTDOWN_TIMEOUT`) from when it came. The first ask sets it; a later
    one can bring it closer, never put it off (:class:`StopDeadline`).
    """

    def __init__(self) -> None:
        self.event = asyncio.Event()
        self.deadline: StopDeadline | None = None

    def request(self, timeout: float | None = None) -> None:
        seconds = SHUTDOWN_TIMEOUT if timeout is None else float(timeout)
        if self.deadline is None:
            self.deadline = StopDeadline(seconds)
        else:
            self.deadline.advance(seconds)
        self.event.set()


def _seconds(value: object) -> bool:
    """Whether ``value`` is a number of seconds a stop can wait: 0 or more."""
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value >= 0
    )


class ServiceHandler:
    """IPC request handler that delegates to DownloadService."""

    def __init__(self, download_service: DownloadService, shutdown: Shutdown) -> None:
        self.download_service = download_service
        self._shutdown = shutdown

    def health(self, params: dict) -> dict:
        return self.download_service.health(params)

    def list_downloads(self, params: dict) -> dict:
        return self.download_service.list_downloads(params)

    def get_download(self, params: dict) -> dict:
        return self.download_service.get_download(params)

    def add_download(self, params: dict) -> dict:
        return self.download_service.add_download(params)

    def pause_download(self, params: dict) -> dict:
        return self.download_service.pause_download(params)

    def resume_download(self, params: dict) -> dict:
        return self.download_service.resume_download(params)

    def cancel_download(self, params: dict) -> dict:
        return self.download_service.cancel_download(params)

    def retry_download(self, params: dict) -> dict:
        return self.download_service.retry_download(params)

    def get_progress(self, params: dict) -> dict:
        return self.download_service.get_progress(params)

    def get_config(self, params: dict) -> dict:
        return self.download_service.get_config(params)

    def set_config(self, params: dict) -> dict:
        return self.download_service.set_config(params)

    def get_history(self, params: dict) -> dict:
        return self.download_service.get_history(params)

    async def delete_history(self, params: dict) -> dict:
        return await self.download_service.delete_history(params)

    def verify_download(self, params: dict) -> dict:
        return self.download_service.verify_download(params)

    def bulk_retry_downloads(self, params: dict) -> dict:
        return self.download_service.bulk_retry_downloads(params)

    def bulk_resume_downloads(self, params: dict) -> dict:
        return self.download_service.bulk_resume_downloads(params)

    def bulk_verify_downloads(self, params: dict) -> dict:
        return self.download_service.bulk_verify_downloads(params)

    def bulk_pause_downloads(self, params: dict) -> dict:
        return self.download_service.bulk_pause_downloads(params)

    def shutdown(self, params: dict) -> dict:
        """Stop the service. ``timeout``, when given, is how many seconds it
        waits for its running downloads to finish (section 6.1 of
        ARCHITECTURE.md)."""
        timeout = params.get("timeout")
        if timeout is not None and not _seconds(timeout):
            return {
                "error": {
                    "code": 400,
                    "message": "timeout must be a number of seconds, 0 or more",
                }
            }
        logger.info("Shutdown requested by a client")
        self._shutdown.request(timeout)
        return {"status": "shutdown_initiated"}


async def run_service(
    lifecycle: ServiceLifecycle, download_service: DownloadService, shutdown: Shutdown
) -> None:
    """Run the main service loop."""
    socket_path = lifecycle.get_socket_path()

    # Create IPC server
    def handler_factory():
        return ServiceHandler(download_service, shutdown)

    # A connection that sends SUBSCRIBE gets the service's event stream: a
    # snapshot of every download, then every change.
    ipc_server = IPCServer(socket_path, handler_factory, stream=download_service.stream)

    # Start the IPC server
    await ipc_server.start()

    logger.info("Download service running on %s", socket_path)

    # Wait for shutdown signal
    await shutdown.event.wait()
    logger.info("Shutdown initiated")

    # Shut the downloads down gracefully. A failure there still stops the
    # server and cleans the runtime files up.
    try:
        await download_service.shutdown(deadline=shutdown.deadline)
    except Exception:
        logger.exception("Error during shutdown")

    # Stop servers, closing every connection, those still connecting too.
    await ipc_server.close()

    # Cleanup runtime files (NOT lock file)
    lifecycle.cleanup_runtime_files()

    logger.info("Shutdown complete")


def main() -> None:
    """Main entry point for the service."""
    parser = argparse.ArgumentParser(description="Forge-DL background download service")
    parser.add_argument("--runtime-dir", type=str, help="Runtime directory for socket and lock files")
    parser.add_argument(
        "--log-level",
        type=str.lower,
        choices=list(logs.LOG_LEVELS),
        default=logs.DEFAULT_LOG_LEVEL,
        help=(
            "The least important records the log file keeps "
            f"(default: {logs.DEFAULT_LOG_LEVEL}; debug for the most)"
        ),
    )
    args = parser.parse_args()

    # Warnings and errors go to standard error from here on: the launcher
    # reads a failed start's "[Service] Error:" line back from there.
    logs.log_to_stderr(logs.parse_level(args.log_level))

    runtime_dir = args.runtime_dir or os.environ.get(
        "XDG_RUNTIME_DIR",
        str(Path.home() / ".cache" / "forgedl")
    )
    lifecycle = ServiceLifecycle(runtime_dir)

    if lifecycle.socket_path_error:
        logger.error("%s", lifecycle.socket_path_error)
        sys.exit(1)

    Path(runtime_dir).mkdir(parents=True, exist_ok=True)

    if not lifecycle.acquire_singleton_lock():
        # The launcher that started this one waits for that instance instead.
        logger.warning("Another instance is already running, exiting")
        sys.exit(ALREADY_RUNNING_EXIT_CODE)

    log_path = logs.open_service_log()
    if log_path is not None:
        logger.info("Logging to %s at level %s", log_path, args.log_level)
    logger.debug(
        "Runtime folder %s, socket %s, pid %d",
        runtime_dir,
        lifecycle.get_socket_path(),
        os.getpid(),
    )

    try:
        lifecycle.pid_path.write_text(str(os.getpid()))
    except OSError as e:
        logger.warning("Could not write PID file %s: %s", lifecycle.pid_path, e)

    shutdown = Shutdown()

    def handle_signal(sig: signal.Signals):
        logger.info("Received %s: shutting down", sig.name)
        shutdown.request()

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    failed = False
    try:
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, handle_signal, sig)
            except (NotImplementedError, ValueError, OSError) as e:
                logger.warning("Cannot handle %s: %s", sig.name, e)

        download_service = DownloadService(lifecycle, Path(runtime_dir))

        loop.run_until_complete(download_service.initialize())

        loop.run_until_complete(
            run_service(lifecycle, download_service, shutdown)
        )

    except KeyboardInterrupt:
        logger.info("Interrupted")
    except Exception as e:
        # The start's (or the run's) error: its line, "[Service] Error: ...",
        # is what the launcher shows; the traceback follows it.
        failed = True
        logger.error("%s", e, exc_info=True)
    finally:
        if failed:
            lifecycle.cleanup_runtime_files()

        try:
            lifecycle.release_singleton_lock()
        except OSError as e:
            logger.warning("Could not release the service's lock: %s", e)

        loop.run_until_complete(loop.shutdown_asyncgens())
        loop.close()

    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
