"""A local HTTP server for the browser extension's tests (#22).

It serves files from a table, with byte ranges, slowly if asked, and records
each request's path and headers, so a test sees what a download sent (its
cookies, referer and user agent). It also serves:

- ``/page.html``: a page with a link to each file, for a browser;
- ``/login``: sets a cookie, as a site's sign-in does;
- ``/redirect?to=URL``: a redirect to URL;
- ``/once/NAME``: the file NAME to the first request only, then 403, as a
  download link that works once;
- ``/hold/NAME``: the file NAME, once the test calls :meth:`FileServer.release`
  (or stops the server): a request that keeps a client's one connection busy.

It runs in a thread of its own, so a test's synchronous code can use it.
"""

from __future__ import annotations

import http.server
import threading
import time
from dataclasses import dataclass, field
from urllib.parse import parse_qs, urlsplit


@dataclass
class Seen:
    """One request the server got."""

    method: str
    path: str
    headers: dict[str, str]


@dataclass
class FileServer:
    """Serves ``files`` (path -> bytes) on 127.0.0.1; ``rate`` bytes a second
    (None: as fast as it can). With ``refuse_empty_range`` a range request for
    an empty file gets 416 (``bytes */0``), as RFC 9110 has it. With ``plain``
    it sends no ``Accept-Ranges`` and no ETag, and answers a range request
    with the whole file (a 200)."""

    files: dict[str, bytes]
    rate: int | None = None
    cookie: str = "session=s3cret-cookie-value"
    seen: list[Seen] = field(default_factory=list)
    served_once: set[str] = field(default_factory=set)
    refuse_empty_range: bool = False
    plain: bool = False

    def __post_init__(self) -> None:
        self._lock = threading.Lock()
        self._server: http.server.ThreadingHTTPServer | None = None
        self.released = threading.Event()

    def release(self) -> None:
        """Let the requests for ``/hold/`` go on."""
        self.released.set()

    def start(self) -> FileServer:
        handler = _handler(self)
        self._server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
        self._server.daemon_threads = True
        threading.Thread(target=self._server.serve_forever, daemon=True).start()
        return self

    def stop(self) -> None:
        self.release()
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()

    @property
    def port(self) -> int:
        assert self._server is not None
        return self._server.server_address[1]

    def url(self, path: str, host: str = "127.0.0.1") -> str:
        return f"http://{host}:{self.port}{path}"

    def record(self, seen: Seen) -> None:
        with self._lock:
            self.seen.append(seen)

    def requests_for(self, path: str) -> list[Seen]:
        with self._lock:
            return [s for s in self.seen if urlsplit(s.path).path == path]


def _handler(server: FileServer):
    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format, *args):
            pass

        def _seen(self) -> None:
            server.record(Seen(self.command, self.path, dict(self.headers.items())))

        def do_HEAD(self):
            self._seen()
            self._serve(head=True)

        def do_GET(self):
            self._seen()
            self._serve(head=False)

        def _plain(self, status: int, body: bytes, headers: dict | None = None) -> None:
            self.send_response(status)
            for key, value in (headers or {}).items():
                self.send_header(key, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def _serve(self, head: bool) -> None:
            parts = urlsplit(self.path)
            path = parts.path
            if path == "/page.html":
                links = "".join(
                    f'<li><a id="{name.strip("/").replace("/", "-")}" '
                    f'href="{name}">{name}</a></li>'
                    for name in server.files
                )
                body = f"<!doctype html><title>Files</title><ul>{links}</ul>".encode()
                self._plain(200, body, {"Content-Type": "text/html"})
                return
            if path == "/login":
                self._plain(
                    200,
                    b"<!doctype html><title>Signed in</title><p>Signed in</p>",
                    {"Content-Type": "text/html", "Set-Cookie": f"{server.cookie}; Path=/"},
                )
                return
            if path == "/redirect":
                target = parse_qs(parts.query).get("to", [""])[0]
                self._plain(302, b"", {"Location": target})
                return
            if path.startswith("/once/"):
                name = "/" + path[len("/once/"):]
                if path in server.served_once and not head:
                    self._plain(403, b"Forbidden: this link worked once")
                    return
                if not head:
                    server.served_once.add(path)
                path = name
            elif path.startswith("/hold/"):
                server.released.wait(timeout=180)
                path = "/" + path[len("/hold/"):]
            data = server.files.get(path)
            if data is None:
                self._plain(404, b"Not found")
                return
            self._file(data, head)

        def _file(self, data: bytes, head: bool) -> None:
            start, end = 0, len(data) - 1
            ranged = self.headers.get("Range", "")
            status = 200
            # An empty file has no byte a range could name: as many servers
            # do, the Range is ignored and the answer is a 200 of 0 bytes, or,
            # as RFC 9110 has it, a 416 that gives its size, 0.
            if ranged.startswith("bytes=") and not data and server.refuse_empty_range:
                self.send_response(416)
                self.send_header("Content-Range", "bytes */0")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            if ranged.startswith("bytes=") and data and not server.plain:
                first, _, last = ranged[len("bytes="):].partition("-")
                start = int(first) if first else 0
                end = min(int(last), len(data) - 1) if last else len(data) - 1
                status = 206
            body = data[start : end + 1]
            self.send_response(status)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(len(body)))
            if not server.plain:
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("ETag", '"browser-test"')
            if status == 206:
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
            self.end_headers()
            if head:
                return
            step = 16 * 1024
            try:
                for offset in range(0, len(body), step):
                    self.wfile.write(body[offset : offset + step])
                    if server.rate:
                        time.sleep(step / server.rate)
            except (BrokenPipeError, ConnectionResetError):
                pass  # the client stopped reading: a pause or a cancel

    return Handler
