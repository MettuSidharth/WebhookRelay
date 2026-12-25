"""Interactive localhost lab over the real WebhookRelay SQLite scheduler."""
from __future__ import annotations

import argparse
import json
import threading
import tempfile
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

from relay import Delivery, DuplicateConflict, connect, enqueue, inspect, process_one

SCENARIOS = {
    "healthy": "Receiver accepts immediately",
    "temporary": "Fails once with HTTP 503, then recovers",
    "rate_limit": "HTTP 429; receiver will recover after 10 simulated seconds",
    "outage": "HTTP 503; receiver will recover after 8 simulated seconds",
    "permanent": "HTTP 400; invalid request, never retry",
    "exhausted": "Persistent HTTP 503; exhaust the attempt budget",
    "timeout": "Receiver applies event but response is lost; duplicate retry is safe",
}
TARGET = "http://127.0.0.1:9999/fictional-receiver"
MAX_EVENTS = 100
HTML = Path(__file__).with_name("webhook_lab.html")


class Lab:
    """Session state. Every request opens and closes a real SQLite connection."""
    def __init__(self, directory):
        self.directory = Path(directory)
        self.lock = threading.RLock()
        self.generation = 0
        self.new_run()

    def new_run(self, policy="adaptive"):
        if policy not in ("baseline", "adaptive"):
            raise ValueError("Choose baseline or adaptive.")
        with self.lock:
            self.generation += 1
            self.db = self.directory / f"lab-{self.generation}.db"
            self.policy = policy
            self.clock = 0.0
            self.scenarios = {}
            self.receiver_calls = {}
            self.applied = set()
            self.records = []
            self.duplicates = 0
            self.last = "Ready. Add a fictional event to start."
            with closing(connect(self.db)):
                pass
            return self.state()

    def add(self, key, scenario, max_attempts):
        if not isinstance(key, str) or not isinstance(scenario, str) or scenario not in SCENARIOS:
            raise ValueError("Provide a valid event key and scenario.")
        if type(max_attempts) is not int or not 1 <= max_attempts <= 10:
            raise ValueError("Attempt budget must be between 1 and 10.")
        with self.lock, closing(connect(self.db)) as connection:
            if key not in self.scenarios and len(self.scenarios) >= MAX_EVENTS:
                raise ValueError("Maximum 100 events per lab. Reset to create a new run.")
            payload = {"type": "order.created", "fictional_order": key, "scenario": scenario}
            event_id, created = enqueue(connection, key, payload, TARGET,
                                        max_attempts=max_attempts, now=self.clock)
            if created:
                self.scenarios[key] = (scenario, self.clock)
                self.receiver_calls[key] = 0
                self.last = f"Event {key} stored in SQLite (row {event_id}). No delivery has happened yet."
            else:
                self.duplicates += 1
                self.last = f"Duplicate {key} ignored. SQLite reused row {event_id}; no extra event created."
            return self.state()

    def sender(self, target, key, payload):
        scenario, created = self.scenarios[key]
        self.receiver_calls[key] += 1
        if key in self.applied:
            return Delivery(True, False, "HTTP 200 (already applied)")
        if scenario == "temporary" and self.receiver_calls[key] == 1:
            return Delivery(False, True, "HTTP 503")
        if scenario == "rate_limit" and self.clock < created + 10:
            return Delivery(False, True, "HTTP 429", created + 10 - self.clock)
        if scenario == "outage" and self.clock < created + 8:
            return Delivery(False, True, "HTTP 503", created + 8 - self.clock)
        if scenario == "permanent":
            return Delivery(False, False, "HTTP 400")
        if scenario == "exhausted":
            return Delivery(False, True, "HTTP 503")
        self.applied.add(key)
        if scenario == "timeout" and self.receiver_calls[key] == 1:
            return Delivery(False, True, "Timeout after receiver applied")
        return Delivery(True, False, "HTTP 200")

    def step(self):
        with self.lock, closing(connect(self.db)) as connection:
            due = connection.execute("SELECT MIN(next_attempt) FROM events WHERE status='pending'").fetchone()[0]
            if due is None:
                self.last = "No pending events. The queue is finished."
                return self.state()
            old_time = self.clock
            self.clock = max(self.clock, due)
            result = process_one(connection, now=self.clock, sender=self.sender, policy=self.policy)
            assert result is not None
            row = dict(connection.execute("SELECT * FROM events WHERE event_key=?", (result["key"],)).fetchone())
            result["time"] = self.clock
            result["clock_advanced"] = self.clock - old_time
            result["scenario"] = self.scenarios[result["key"]][0]
            result["receiver_applied"] = result["key"] in self.applied
            if result["status"] == "pending":
                result["why"] = f"Temporary error. Next delivery is scheduled for +{result['next_attempt']:.2f}s."
            elif result["status"] == "delivered":
                result["why"] = "Acknowledged. Queue marks the event delivered."
                if "already applied" in result["result"]:
                    result["why"] += " Receiver recognized the key and did not repeat the action."
            else:
                result["why"] = ("Permanent HTTP error: retrying will not help." if result["result"] == "HTTP 400"
                                 else f"Retry budget exhausted after {row['attempts']} attempts.")
            self.records.append(result)
            self.last = f"{result['key']}: {result['result']}. {result['why']}"
            return self.state()

    def restart(self):
        with self.lock, closing(connect(self.db)) as connection:
            rows = inspect(connection)
            self.last = f"Worker reopened its SQLite file. Recovered {len(rows['events'])} events and {len(rows['attempt_log'])} logged HTTP outcomes. Simulated receiver retained."
            return self.state()

    def state(self):
        with self.lock, closing(connect(self.db)) as connection:
            data = inspect(connection)
            rows = data["events"]
            return {
                "policy": self.policy, "clock": self.clock, "events": rows,
                "timeline": list(self.records), "attempt_log": data["attempt_log"],
                "pending": sum(e["status"] == "pending" for e in rows),
                "delivered": sum(e["status"] == "delivered" for e in rows),
                "dead": sum(e["status"] == "dead" for e in rows),
                "duplicates": self.duplicates, "applied": len(self.applied),
                "last": self.last,
            }


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def send_bytes(self, body, content_type, status=200):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Security-Policy", "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'")
        self.end_headers()
        self.wfile.write(body)

    def send_json(self, data, status=200):
        self.send_bytes(json.dumps(data).encode("utf-8"), "application/json; charset=utf-8", status)

    def safe_host(self):
        port = self.server.server_port
        return self.headers.get("Host") in (f"127.0.0.1:{port}", f"localhost:{port}")

    def do_GET(self):
        if not self.safe_host():
            self.send_json({"error": "Loopback host required."}, 403)
        elif urlsplit(self.path).path == "/":
            self.send_bytes(HTML.read_bytes(), "text/html; charset=utf-8")
        elif self.path == "/api/state":
            self.send_json(self.server.lab.state())
        else:
            self.send_json({"error": "Not found."}, 404)

    def do_POST(self):
        if not self.safe_host():
            return self.send_json({"error": "Loopback host required."}, 403)
        origin = self.headers.get("Origin")
        if origin and origin not in (f"http://127.0.0.1:{self.server.server_port}", f"http://localhost:{self.server.server_port}"):
            return self.send_json({"error": "Cross-origin requests are disabled."}, 403)
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 8192 or self.headers.get_content_type() != "application/json":
                raise ValueError("JSON request required (8 KiB maximum).")
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            if not isinstance(body, dict):
                raise ValueError("JSON object required.")
            lab = self.server.lab
            if self.path == "/api/reset":
                response = lab.new_run(body.get("policy", "adaptive"))
            elif self.path == "/api/enqueue":
                response = lab.add(body.get("key"), body.get("scenario"), body.get("max_attempts", 4))
            elif self.path == "/api/step":
                response = lab.step()
            elif self.path == "/api/restart":
                response = lab.restart()
            else:
                return self.send_json({"error": "Not found."}, 404)
            self.send_json(response)
        except (ValueError, UnicodeError, TypeError, DuplicateConflict) as exc:
            self.send_json({"error": str(exc)}, 400)


def make_server(port, directory):
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    server.lab = Lab(directory)
    return server


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8767)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="webhook-relay-lab-") as directory:
        with make_server(args.port, directory) as server:
            print(f"WebhookRelay lab: http://127.0.0.1:{server.server_port}/ (Ctrl+C to stop)", flush=True)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass


if __name__ == "__main__":
    main()

