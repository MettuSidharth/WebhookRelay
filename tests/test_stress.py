import math
import socket
import socketserver
import tempfile
import threading
import time
import unittest
from datetime import datetime, timezone
from email.utils import format_datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from relay import (Delivery, connect, deliver, enqueue, inspect, parse_retry_after,
                   process_one, retry_delay)
from stress import SEED, generate, run_trial


class PolicyTests(unittest.TestCase):
    def test_header_formats_and_invalid_values(self):
        self.assertEqual(parse_retry_after("15", now=0), 15)
        value = format_datetime(datetime.fromtimestamp(100, timezone.utc), usegmt=True)
        self.assertEqual(parse_retry_after(value, now=90), 10)
        self.assertEqual(parse_retry_after(value, now=110), 0)
        for bad in ("garbage", "-1", "2.5", "", None):
            self.assertIsNone(parse_retry_after(bad))
        self.assertTrue(math.isinf(parse_retry_after("999999999999999999999")))

    def test_jitter_and_server_floor(self):
        values = [retry_delay("adaptive", 1.0, 4, f"event-{i}", None) for i in range(100)]
        self.assertTrue(all(4 <= v <= 8 for v in values))
        self.assertGreater(len(set(values)), 95)
        self.assertEqual(retry_delay("adaptive", 1, 4, "event-1", None), values[1])
        self.assertGreaterEqual(retry_delay("adaptive", 1, 1, "a", 10), 10)
        self.assertIsNone(retry_delay("adaptive", 1, 1, "a", 7200))
        self.assertLessEqual(retry_delay("adaptive", 1000, 10, "a", None), 60)
        self.assertEqual(retry_delay("baseline", 1, 4, "a", 100), 8)

    def test_retry_hint_survives_restart_and_excessive_hint_dead(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "queue.db"
            con = connect(db)
            target = "http://127.0.0.1:8080/webhook"
            try:
                enqueue(con, "a", {}, target, now=0)
                result = process_one(con, now=0, sender=lambda *_: Delivery(False, True, "HTTP 429", 10))
                self.assertEqual(result["status"], "pending")
                self.assertGreaterEqual(result["next_attempt"], 10)
                due = result["next_attempt"]
                con.close()
                con = connect(db)
                self.assertIsNone(process_one(con, now=due-0.01, sender=lambda *_: None))
                self.assertEqual(process_one(con, now=due, sender=lambda *_: Delivery(True, False, "HTTP 200"))["status"],
                                 "delivered")
                enqueue(con, "b", {}, target, now=0)
                result = process_one(con, now=20, sender=lambda *_: Delivery(False, True, "HTTP 503", 7200))
                self.assertEqual(result["status"], "dead")
                self.assertIn("exceeds 1h", inspect(con)["events"][1]["last_error"])
            finally:
                con.close()


class TestHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        content_length = int(self.headers.get("Content-Length", "0"))
        self.rfile.read(content_length)
        if self.path == "/timeout":
            time.sleep(0.2)
            return
        if self.path == "/429":
            self.send_response(429)
            self.send_header("Retry-After", "5")
        elif self.path == "/503":
            self.send_response(503)
            self.send_header("Retry-After", "invalid")
        elif self.path == "/redirect":
            self.send_response(302)
            self.send_header("Location", "http://127.0.0.1:1/")
        elif self.path == "/opaque":
            # A webhook's acknowledgement is its HTTP status; the response body
            # has no JSON contract in this project.
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
        else:
            self.send_response(400)
        self.end_headers()
        if self.path == "/opaque":
            self.wfile.write(b"<not-json>")

    def log_message(self, *_):
        pass


class MalformedHandler(socketserver.BaseRequestHandler):
    def handle(self):
        # Read the complete HTTP request before closing the socket. Windows can
        # reset a TCP connection with unread data instead of delivering the
        # intentionally malformed response to the HTTP parser.
        self.request.settimeout(2)
        with self.request.makefile("rb") as stream:
            length = 0
            while True:
                header = stream.readline(8192)
                if header in (b"\r\n", b""):
                    break
                if header.lower().startswith(b"content-length:"):
                    length = int(header.split(b":", 1)[1].strip())
            if length:
                stream.read(length)
        self.request.sendall(b"NOT HTTP\r\n\r\n")
        self.request.shutdown(socket.SHUT_WR)


class TransportTests(unittest.TestCase):
    def test_real_loopback_rate_limit_bad_header_timeout_redirect_and_opaque_body(self):
        with ThreadingHTTPServer(("127.0.0.1", 0), TestHandler) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{server.server_port}"
            try:
                rate = deliver(base + "/429", "k", "{}")
                self.assertTrue(rate.retryable)
                self.assertEqual(rate.retry_after, 5)
                malformed_header = deliver(base + "/503", "k", "{}")
                self.assertTrue(malformed_header.retryable)
                self.assertIsNone(malformed_header.retry_after)
                timeout = deliver(base + "/timeout", "k", "{}", timeout=0.05)
                self.assertTrue(timeout.retryable)
                self.assertFalse(timeout.successful)
                self.assertEqual(deliver(base + "/redirect", "k", "{}").detail, "HTTP 302")
                self.assertTrue(deliver(base + "/opaque", "k", "{}").successful)
                self.assertFalse(deliver(base + "/permanent", "k", "{}").retryable)
            finally:
                server.shutdown()
                thread.join(timeout=3)

    def test_malformed_status_line_is_retryable(self):
        with socketserver.TCPServer(("127.0.0.1", 0), MalformedHandler) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                result = deliver(f"http://127.0.0.1:{server.server_address[1]}/", "k", "{}")
                self.assertFalse(result.successful)
                self.assertTrue(result.retryable)
                self.assertIn("Malformed", result.detail)
            finally:
                server.shutdown()
                thread.join(timeout=3)


class StressTests(unittest.TestCase):
    def test_seeded_hard_trace_both_policies(self):
        records = generate(SEED)
        with tempfile.TemporaryDirectory() as directory:
            base, _, _ = run_trial(records, "baseline", Path(directory) / "base.db")
            better, _, _ = run_trial(records, "adaptive", Path(directory) / "adaptive.db")
        self.assertEqual(base["events"], 500)
        self.assertEqual(base["duplicates_ignored"], better["duplicates_ignored"])
        self.assertEqual(base["conflicting_keys_rejected"], better["conflicting_keys_rejected"])
        self.assertEqual(better["scenario"]["outage_hint"]["delivered"], 100)
        self.assertEqual(better["scenario"]["permanent_400"]["dead"], 30)
        self.assertEqual(better["receiver_duplicate_actions"], 0)
        self.assertGreater(better["delivered"], base["delivered"])
        self.assertLess(better["attempts"], base["attempts"])
        self.assertLess(better["peak_retries_per_simulated_second"], base["peak_retries_per_simulated_second"])


if __name__ == "__main__":
    unittest.main()
