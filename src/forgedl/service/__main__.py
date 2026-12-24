"""Main entry point for the Forge-DL background service."""

import argparse
import asyncio
import os
import signal
import sys
from pathlib import Path

from .download_handler import DownloadService
from .ipc import IPCServer
from .lifecycle import SERVICE_ERROR_PREFIX, ServiceLifecycle
from .telemetry import TelemetryServer


class ServiceHandler:
    """IPC request handler that delegates to DownloadService."""

    def __init__(self, download_service: DownloadService, shutdown_event: asyncio.Event) -> None:
        self.download_service = download_service
        self._shutdown_event = shutdown_event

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

    def delete_history(self, params: dict) -> dict:
        return self.download_service.delete_history(params)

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
        print("[Service] SHUTDOWN request received")
        self._shutdown_event.set()
        return {"status": "shutdown_initiated"}


async def run_service(lifecycle: ServiceLifecycle, download_service: DownloadService, 
                      shutdown_event: asyncio.Event) -> None:
    """Run the main service loop."""
    socket_path = lifecycle.get_socket_path()

    # Create IPC server
    def handler_factory():
        return ServiceHandler(download_service, shutdown_event)

    ipc_server = IPCServer(socket_path, handler_factory)
    
    # Set IPC server reference in download service for broadcasting
    download_service.set_ipc_server(ipc_server)
    
    # Connect state provider for reconnection synchronization
    # This enables INITIAL_SYNC to be sent to new clients
    # Use synchronous version for initial sync (database is already open)
    ipc_server.set_state_provider(download_service.get_snapshot)

    # Start the IPC server
    await ipc_server.start()

    # Create and start the telemetry server (DEDICATED SOCKET)
    telemetry_socket_path = lifecycle.get_telemetry_socket_path()
    telemetry_server = TelemetryServer(
        telemetry_socket_path,
        download_service._telemetry_collector,
        update_interval=1.0,  # Send updates every second
    )
    await telemetry_server.start()

    print(f"[Service] Download service running on {socket_path}")
    print(f"[Service] Telemetry server running on {telemetry_socket_path}")

    # Wait for shutdown signal
    await shutdown_event.wait()
    print("[Service] Shutdown initiated")

    # Cancel telemetry server task
    telemetry_server.stop()

    # Shutdown download service gracefully
    try:
        await download_service.shutdown()
    except Exception as e:
        print(f"[Service] Error during shutdown: {e}")

    # Stop servers
    ipc_server.stop()

    # Cleanup runtime files (NOT lock file)
    lifecycle.cleanup_runtime_files()

    print("[Service] Shutdown complete")


def main() -> None:
    """Main entry point for the service."""
    parser = argparse.ArgumentParser(description="Forge-DL background download service")
    parser.add_argument("--runtime-dir", type=str, help="Runtime directory for socket and lock files")
    args = parser.parse_args()

    # The launcher reads the log back when a start fails, so every line is
    # written out as soon as it is printed, even if the service is killed.
    try:
        sys.stdout.reconfigure(line_buffering=True)
    except (AttributeError, ValueError):
        pass

    runtime_dir = args.runtime_dir or os.environ.get(
        "XDG_RUNTIME_DIR",
        str(Path.home() / ".cache" / "forgedl")
    )
    lifecycle = ServiceLifecycle(runtime_dir)

    if lifecycle.socket_path_error:
        print(f"{SERVICE_ERROR_PREFIX} {lifecycle.socket_path_error}")
        sys.exit(1)

    Path(runtime_dir).mkdir(parents=True, exist_ok=True)

    if not lifecycle.acquire_singleton_lock():
        print("[Service] Another instance is already running, exiting")
        sys.exit(0)

    try:
        lifecycle.pid_path.write_text(str(os.getpid()))
    except OSError as e:
        print(f"[Service] Warning: Could not write PID file: {e}")

    shutdown_event = asyncio.Event()

    def handle_signal():
        print("[Service] Signal received")
        shutdown_event.set()

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    download_service: DownloadService | None = None
    failed = False
    try:
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, handle_signal)
            except (NotImplementedError, ValueError, OSError):
                pass

        download_service = DownloadService(lifecycle, Path(runtime_dir))

        loop.run_until_complete(download_service.initialize())

        loop.run_until_complete(
            run_service(lifecycle, download_service, shutdown_event)
        )

    except KeyboardInterrupt:
        print("[Service] Interrupted")
    except Exception as e:
        failed = True
        print(f"{SERVICE_ERROR_PREFIX} {e}")
        import traceback
        traceback.print_exc()
    finally:
        # A start that failed after initialize() leaves the download service's
        # broadcast task on the loop; left there, it spins once the loop is
        # closed and the process never exits. Stop it first.
        if download_service is not None and download_service.running:
            try:
                loop.run_until_complete(download_service.shutdown(timeout=5.0))
            except Exception:
                pass
        if failed:
            lifecycle.cleanup_runtime_files()

        try:
            lifecycle.release_singleton_lock()
        except OSError:
            pass

        try:
            loop.run_until_complete(loop.shutdown_asyncgens())
            loop.close()
        except Exception:
            pass

    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
