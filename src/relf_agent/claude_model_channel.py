"""In-container loopback bridge. The only connection outside is Docker exec stdio."""

import os
import socket
import sys
import threading
import time
from contextlib import suppress
from http.server import BaseHTTPRequestHandler, HTTPServer

from .claude_model_egress import FRAME, MAX_REQUEST
from .claude_readonly_worker import main as run_worker

_SOCKET = "/tmp/relf-model-channel.sock"
_ROUTES = {"/v1/messages", "/v1/messages?beta=true"}


def _frame(reader, limit):
    header = reader.read(FRAME.size)
    if len(header) != FRAME.size:
        raise OSError("Claude model channel closed")
    (size,) = FRAME.unpack(header)
    if size > limit:
        raise OSError("Claude model channel frame exceeds limit")
    result = reader.read(size)
    if len(result) != size:
        raise OSError("Claude model channel frame truncated")
    return result


class _Messages(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        if self.path not in _ROUTES:
            self.send_error(404)
            return
        try:
            length = int(self.headers["Content-Length"])
            if (
                not 0 < length <= MAX_REQUEST
                or self.headers.get("Transfer-Encoding") is not None
                or self.headers.get("Content-Encoding") not in (None, "identity")
            ):
                raise ValueError
            data = self.rfile.read(length)
            if len(data) != length:
                raise ValueError
        except (TypeError, ValueError, OSError):
            self.send_error(400)
            return
        try:
            if self.server.channel is None:
                peer, _ = self.server.listener.accept()
                peer.settimeout(125)
                self.server.channel = peer, peer.makefile("rb")
            peer, reader = self.server.channel
            peer.sendall(FRAME.pack(length) + data)
            if _frame(reader, 2) != b"ok":
                raise OSError("Claude model channel rejected request")
        except OSError:
            self.send_error(502)
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Connection", "close")
        self.end_headers()
        with suppress(OSError):
            while chunk := _frame(reader, 32768):
                self.wfile.write(chunk)
                self.wfile.flush()


def _serve():
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
        listener.bind(_SOCKET)
        listener.listen(1)
        listener.settimeout(15)
        with HTTPServer(("127.0.0.1", 0), _Messages) as server:
            server.listener, server.channel = listener, None
            threading.Thread(target=server.serve_forever, daemon=True).start()
            os.environ.pop("ANTHROPIC_API_KEY", None)
            os.environ["ANTHROPIC_BASE_URL"] = f"http://127.0.0.1:{server.server_port}"
            os.environ["ANTHROPIC_AUTH_TOKEN"] = "relf-loopback-only"
            os.environ["CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC"] = "1"
            return run_worker()


def _pipe():
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as channel:
        deadline = time.monotonic() + 10
        while True:
            try:
                channel.connect(_SOCKET)
                break
            except (FileNotFoundError, ConnectionRefusedError):
                if time.monotonic() >= deadline:
                    return 1
                time.sleep(0.05)

        def receive():
            try:
                while data := os.read(0, 32768):
                    channel.sendall(data)
            except OSError:
                pass
            finally:
                with suppress(OSError):
                    channel.shutdown(socket.SHUT_WR)

        threading.Thread(target=receive, daemon=True).start()
        try:
            while data := channel.recv(32768):
                sys.stdout.buffer.write(data)
                sys.stdout.buffer.flush()
        except OSError:
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(_pipe() if sys.argv[1:] == ["--pipe"] else _serve())
