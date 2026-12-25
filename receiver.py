"""Loopback-only demo receiver: transient, permanent, and deduplicated events."""
from __future__ import annotations

import argparse
import json
import threading
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Receiver(ThreadingHTTPServer):
    def __init__(self, address):
        super().__init__(address, Handler)
        self.calls = Counter()
        self.applied = set()
        self.lock = threading.Lock()


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 64 * 1024:
                raise ValueError("invalid size")
            payload = json.loads(self.rfile.read(length))
            key = self.headers.get("Idempotency-Key")
            if not isinstance(payload, dict) or not key:
                raise ValueError("invalid request")
        except (ValueError, UnicodeDecodeError):
            self.send_error(400, "Bad request")
            return
        with self.server.lock:
            self.server.calls[key] += 1
            calls = self.server.calls[key]
            if key in self.server.applied:
                code, status = 200, "already applied"
            elif payload.get("simulate") == "always_fail":
                code, status = 503, "temporary failure"
            elif payload.get("simulate") == "fail_once" and calls == 1:
                code, status = 503, "temporary failure"
            elif payload.get("simulate") == "invalid":
                code, status = 400, "invalid payload"
            else:
                self.server.applied.add(key)
                code, status = 200, "applied"
        body = json.dumps({"status": status}).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args()
    with Receiver(("127.0.0.1", args.port)) as server:
        print(f"Mock receiver at http://127.0.0.1:{args.port}/webhook (Ctrl+C to stop).")
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
