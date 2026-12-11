"""HTTP API that lets the salidaSDDP Android app run this tool on this PC."""

import argparse
import hmac
import json
import os
import secrets
import socket
import stat
import sys
import threading
import traceback
from datetime import datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable
from urllib.parse import parse_qs, urlparse

from main import run_batch
from utils import (
    add_to_history,
    convert_to_short_path,
    get_output_folders,
    load_history,
    my_print,
    open_log_file,
    save_history,
)

API_VERSION = 1
DEFAULT_PORT = 8765
TOKEN_FILE = os.path.expanduser("~/.salidasddp_server_token")
MAX_LOG_LINES = 10_000
MAX_BODY_BYTES = 64 * 1024
MAX_README_BYTES = 2 * 1024 * 1024
MAX_READMES_TOTAL_BYTES = 8 * 1024 * 1024
COMMAND_FILES = ("folders.csv", "psrcloud_commands.csv", "psrio_commands.csv")
HIDDEN_ATTRIBUTES = stat.FILE_ATTRIBUTE_HIDDEN | stat.FILE_ATTRIBUTE_SYSTEM


class ApiError(Exception):
    def __init__(self, status: HTTPStatus, message: str):
        super().__init__(message)
        self.status = status


class OutputRouter:
    """Console stream that also copies writes to the active run, if any.

    Installed once as sys.stdout/sys.stderr so logging handlers created during
    any run (e.g. psr.cloud's console handler) keep reaching the active run.
    """

    def __init__(self, stream):
        self.stream = stream
        self.sink = None

    def write(self, data):
        sink = self.sink
        if sink is not None:
            sink.write(data)
        return self.stream.write(data)

    def flush(self):
        sink = self.sink
        if sink is not None:
            sink.flush()
        self.stream.flush()

    def __getattr__(self, name):
        return getattr(self.stream, name)


def _timestamp() -> str:
    return datetime.now().isoformat(timespec="seconds")


class Run:
    def __init__(self, folder: str, include_subfolders: bool):
        self.id = secrets.token_hex(8)
        self.folder = folder
        self.include_subfolders = include_subfolders
        self.status = "running"
        self.error: str | None = None
        self.log_path: str | None = None
        self.started_at = _timestamp()
        self.finished_at: str | None = None
        self._log_file = None
        self._lines: list[str] = []
        self._dropped = 0
        self._partial = ""
        self._lock = threading.Lock()

    def attach_log(self, log_path: str, log_file) -> None:
        with self._lock:
            self.log_path = log_path
            self._log_file = log_file

    def write(self, data: str) -> int:
        with self._lock:
            if self._log_file is not None:
                self._log_file.write(data)
            *lines, self._partial = (self._partial + data).split("\n")
            self._lines.extend(line.rstrip("\r") for line in lines)
            excess = len(self._lines) - MAX_LOG_LINES
            if excess > 0:
                del self._lines[:excess]
                self._dropped += excess
        return len(data)

    def flush(self) -> None:
        with self._lock:
            if self._log_file is not None:
                self._log_file.flush()

    def finish(self, error: str | None) -> None:
        with self._lock:
            if self._partial:
                self._lines.append(self._partial)
                self._partial = ""
            if self._log_file is not None:
                self._log_file.close()
                self._log_file = None
            self.error = error
            self.finished_at = _timestamp()
            self.status = "failed" if error is not None else "succeeded"

    def to_dict(self, since: int = 0) -> dict[str, Any]:
        """Run state plus the log lines from absolute line index `since` onwards."""
        with self._lock:
            start = min(max(since - self._dropped, 0), len(self._lines))
            return {
                "id": self.id,
                "folder": self.folder,
                "include_subfolders": self.include_subfolders,
                "status": self.status,
                "error": self.error,
                "log_path": self.log_path,
                "started_at": self.started_at,
                "finished_at": self.finished_at,
                "lines": self._lines[start:],
                "next": self._dropped + len(self._lines),
            }


class RunInProgressError(Exception):
    def __init__(self, run: Run):
        super().__init__("A run is already in progress.")
        self.run = run


def remember_folder(folder: str) -> None:
    """Move `folder` to the top of the recent-folders history, like the desktop picker."""
    history = load_history()
    key = os.path.normcase(os.path.normpath(folder))
    # The desktop picker stores forward slashes; reuse a matching entry instead of duplicating it.
    existing = next(
        (path for path in history if os.path.normcase(os.path.normpath(path)) == key),
        folder,
    )
    save_history(add_to_history(history, existing))


class RunManager:
    """Runs one batch at a time in the background, mirroring main.main()."""

    def __init__(
        self,
        routers: list[OutputRouter],
        execute: Callable[[str, bool], None] = run_batch,
    ):
        self._routers = routers
        self._execute = execute
        self._lock = threading.Lock()
        self.current: Run | None = None

    def start(self, folder: str, include_subfolders: bool) -> Run:
        with self._lock:
            if self.current is not None and self.current.status == "running":
                raise RunInProgressError(self.current)
            run = Run(folder, include_subfolders)
            self.current = run
            threading.Thread(target=self._run, args=(run,), daemon=True).start()
        return run

    def get(self, run_id: str) -> Run | None:
        run = self.current
        if run is not None and run_id in ("current", run.id):
            return run
        return None

    def _run(self, run: Run) -> None:
        error = None
        try:
            remember_folder(run.folder)
            run.attach_log(*open_log_file(convert_to_short_path(run.folder)))
            for router in self._routers:
                router.sink = run
            self._execute(run.folder, run.include_subfolders)
        except (ValueError, OSError) as e:
            error = str(e) or type(e).__name__
            my_print(f"Error: {e}")
        except Exception as e:
            # Keep the server alive and report the failure instead of losing the run.
            error = f"{type(e).__name__}: {e}"
            traceback.print_exc()
        finally:
            for router in self._routers:
                router.sink = None
            run.finish(error)


def validate_folder(path: str) -> str:
    if not os.path.isabs(path):
        raise ApiError(HTTPStatus.BAD_REQUEST, f"pathname must be an absolute path, got: {path!r}")
    path = os.path.normpath(path)
    if not os.path.isdir(path):
        raise ApiError(HTTPStatus.NOT_FOUND, f"Folder not found: {path}")
    return path


def read_readme(folder: str) -> str:
    path = os.path.join(folder, "README.txt")
    if os.path.islink(path):
        raise ApiError(HTTPStatus.FORBIDDEN, "README.txt must not be a symbolic link.")
    try:
        with open(path, "rb") as f:
            data = f.read(MAX_README_BYTES + 1)
    except FileNotFoundError:
        raise ApiError(HTTPStatus.NOT_FOUND, f"README.txt not found in '{folder}'.")
    except PermissionError:
        raise ApiError(HTTPStatus.FORBIDDEN, f"Access denied: {path}")
    if len(data) > MAX_README_BYTES:
        raise ApiError(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, "README.txt exceeds the 2 MiB limit.")
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError as e:
        raise ApiError(HTTPStatus.INTERNAL_SERVER_ERROR, "README.txt is not valid UTF-8.") from e


def read_run_readmes(run: Run) -> list[dict[str, str]]:
    try:
        folders = get_output_folders(run.folder, run.include_subfolders)
    except (OSError, ValueError) as e:
        raise ApiError(HTTPStatus.NOT_FOUND, f"Could not locate run folders: {e}") from e

    readmes = []
    total_bytes = 0
    for folder in folders:
        try:
            contents = read_readme(folder.path)
        except ApiError as e:
            if e.status == HTTPStatus.NOT_FOUND:
                continue
            raise
        total_bytes += len(contents.encode("utf-8"))
        if total_bytes > MAX_READMES_TOTAL_BYTES:
            raise ApiError(
                HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                "Combined README.txt reports exceed the 8 MiB limit.",
            )
        readmes.append({"folder": folder.path, "contents": contents})
    if not readmes:
        raise ApiError(HTTPStatus.NOT_FOUND, "README.txt has not been generated for this run.")
    return readmes


def list_folder(path: str) -> dict[str, Any]:
    """Visible subfolders of `path`, or the drives when `path` is empty."""
    if not path:
        drives = [{"name": drive, "path": drive} for drive in os.listdrives()]
        return {"path": "", "parent": None, "folders": drives, "command_files": []}

    path = validate_folder(path)
    folders = []
    try:
        with os.scandir(path) as entries:
            for entry in entries:
                try:
                    if not entry.is_dir():
                        continue
                    attributes = getattr(entry.stat(follow_symlinks=False), "st_file_attributes", 0)
                except OSError:
                    continue
                if not attributes & HIDDEN_ATTRIBUTES:
                    folders.append({"name": entry.name, "path": entry.path})
    except PermissionError:
        raise ApiError(HTTPStatus.FORBIDDEN, f"Access denied: {path}")
    folders.sort(key=lambda folder: folder["name"].casefold())

    parent = os.path.dirname(path)
    return {
        "path": path,
        "parent": "" if parent == path else parent,
        "folders": folders,
        "command_files": [
            name for name in COMMAND_FILES if os.path.isfile(os.path.join(path, name))
        ],
    }


class ApiHandler(BaseHTTPRequestHandler):
    server: "ApiServer"
    server_version = "salidaSDDP"

    def do_GET(self):
        self._dispatch()

    def do_POST(self):
        self._dispatch()

    def _dispatch(self) -> None:
        url = urlparse(self.path)
        try:
            # Closing with an unread body makes Windows reset the connection, hiding the response.
            body = self._read_body()
            if not self._authorized():
                raise ApiError(HTTPStatus.UNAUTHORIZED, "Invalid or missing token.")
            status, response = self._route(url.path, parse_qs(url.query), body)
        except ApiError as e:
            status, response = e.status, {"error": str(e)}
        except Exception as e:
            self.server.console.write(traceback.format_exc())
            status, response = HTTPStatus.INTERNAL_SERVER_ERROR, {"error": f"{type(e).__name__}: {e}"}
        self._send_json(status, response)

    def _route(
        self, path: str, query: dict[str, list[str]], data: bytes
    ) -> tuple[HTTPStatus, dict[str, Any]]:
        runs = self.server.runs
        if self.command == "GET":
            if path == "/api/info":
                current = runs.current
                return HTTPStatus.OK, {
                    "app": "salidaSDDP",
                    "api_version": API_VERSION,
                    "host": socket.gethostname(),
                    "running": current is not None and current.status == "running",
                }
            if path == "/api/history":
                return HTTPStatus.OK, {"folders": load_history()}
            if path == "/api/browse":
                return HTTPStatus.OK, list_folder(query.get("path", [""])[0])
            if path.startswith("/api/runs/"):
                run_path = path.removeprefix("/api/runs/")
                wants_readme = run_path.endswith("/readme")
                run_id = run_path.removesuffix("/readme") if wants_readme else run_path
                run = runs.get(run_id)
                if run is None:
                    raise ApiError(HTTPStatus.NOT_FOUND, "Run not found.")
                if wants_readme:
                    return HTTPStatus.OK, {
                        "filename": "README.txt",
                        "readmes": read_run_readmes(run),
                    }
                return HTTPStatus.OK, {"run": run.to_dict(self._since(query))}
        elif self.command == "POST" and path == "/api/runs":
            body = self._parse_json(data)
            folder = body.get("folder")
            include_subfolders = body.get("include_subfolders", False)
            if not isinstance(folder, str) or not isinstance(include_subfolders, bool):
                raise ApiError(
                    HTTPStatus.BAD_REQUEST,
                    "Expected 'folder' (string) and 'include_subfolders' (boolean).",
                )
            try:
                run = runs.start(validate_folder(folder), include_subfolders)
            except RunInProgressError as e:
                return HTTPStatus.CONFLICT, {"error": str(e), "run": e.run.to_dict()}
            return HTTPStatus.CREATED, {"run": run.to_dict()}
        raise ApiError(HTTPStatus.NOT_FOUND, "Not found.")

    def _authorized(self) -> bool:
        scheme, _, token = self.headers.get("Authorization", "").partition(" ")
        return scheme.lower() == "bearer" and hmac.compare_digest(
            token.strip().encode("utf-8"), self.server.token.encode("utf-8")
        )

    @staticmethod
    def _since(query: dict[str, list[str]]) -> int:
        try:
            return max(int(query.get("since", ["0"])[0]), 0)
        except ValueError:
            raise ApiError(HTTPStatus.BAD_REQUEST, "'since' must be an integer.")

    def _read_body(self) -> bytes:
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = -1
        if length < 0:
            raise ApiError(HTTPStatus.BAD_REQUEST, "Invalid Content-Length.")
        if length > MAX_BODY_BYTES:
            raise ApiError(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, "Request body is too large.")
        return self.rfile.read(length) if length else b""

    @staticmethod
    def _parse_json(data: bytes) -> dict[str, Any]:
        try:
            body = json.loads(data.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            body = None
        if not isinstance(body, dict):
            raise ApiError(HTTPStatus.BAD_REQUEST, "Request body must be a JSON object.")
        return body

    def _send_json(self, status: HTTPStatus, body: dict[str, Any]) -> None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        if status == HTTPStatus.UNAUTHORIZED:
            self.send_header("WWW-Authenticate", "Bearer")
        self.end_headers()
        self.wfile.write(data)

    def log_request(self, code="-", size="-"):
        # Skip the app's frequent successful polls.
        if self.command != "GET" or (isinstance(code, int) and code >= 400):
            super().log_request(code, size)

    def log_message(self, format, *args):
        # Write to the console only, so request logs never reach a run's log.
        self.server.console.write(
            f"{self.address_string()} - [{self.log_date_time_string()}] {format % args}\n"
        )


class ApiServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address: tuple[str, int], token: str, runs: RunManager, console):
        super().__init__(address, ApiHandler)
        self.token = token
        self.runs = runs
        self.console = console

    def handle_error(self, request, client_address):
        self.console.write(
            f"Error handling request from {client_address[0]}:\n{traceback.format_exc()}"
        )


def load_or_create_token(path: str = TOKEN_FILE) -> str:
    try:
        with open(path, "r", encoding="utf-8") as f:
            token = f.read().strip()
        if token:
            return token
    except FileNotFoundError:
        pass
    token = secrets.token_urlsafe(24)
    with open(path, "w", encoding="utf-8") as f:
        f.write(token)
    return token


def lan_addresses() -> list[str]:
    try:
        infos = socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET)
    except socket.gaierror:
        return []
    return sorted({str(info[4][0]) for info in infos if not str(info[4][0]).startswith("127.")})


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Serve salidaSDDP to the Android app.")
    parser.add_argument("--host", default="0.0.0.0", help="interface to listen on (default: all)")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"TCP port (default: {DEFAULT_PORT})")
    args = parser.parse_args(argv)

    console = sys.stdout
    routers = [OutputRouter(sys.stdout), OutputRouter(sys.stderr)]
    sys.stdout, sys.stderr = routers
    token = load_or_create_token()
    server = ApiServer((args.host, args.port), token, RunManager(routers), console)
    port = server.server_address[1]
    hosts = lan_addresses() if args.host == "0.0.0.0" else [args.host]
    console.write("salidaSDDP server for the Android app\n")
    for host in hosts or [socket.gethostname()]:
        console.write(f"  Server URL: http://{host}:{port}\n")
    console.write(f"  Token:      {token}\nPress Ctrl+C to stop.\n")
    console.flush()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        console.write("Stopping server.\n")
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
