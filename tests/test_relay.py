import tempfile
import threading
import unittest
from pathlib import Path

from receiver import Receiver
from relay import (Delivery, DuplicateConflict, InvalidTarget, connect, deliver,
                   enqueue, inspect, process_one)


class RelayTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db = Path(self.temp.name) / "test.db"
        self.connection = connect(self.db)
        self.target = "http://127.0.0.1:8080/webhook"

    def tearDown(self):
        self.connection.close()
        self.temp.cleanup()

    @staticmethod
    def success(*_):
        return Delivery(True, False, "HTTP 200")

    @staticmethod
    def temporary_failure(*_):
        return Delivery(False, True, "HTTP 503")

    def test_identical_duplicate_does_not_create_second_event(self):
        first = enqueue(self.connection, "abc", {"a": 1, "b": 2}, self.target, now=0)
        second = enqueue(self.connection, "abc", {"b": 2, "a": 1}, self.target, now=0)
        self.assertEqual(first, (1, True))
        self.assertEqual(second, (1, False))
        self.assertEqual(len(inspect(self.connection)["events"]), 1)

    def test_conflicting_duplicate_rejected(self):
        enqueue(self.connection, "abc", {"a": 1}, self.target, now=0)
        with self.assertRaises(DuplicateConflict):
            enqueue(self.connection, "abc", {"a": 2}, self.target, now=0)
        with self.assertRaises(DuplicateConflict):
            enqueue(self.connection, "abc", {"a": 1}, self.target, max_attempts=4, now=0)
        self.assertEqual(len(inspect(self.connection)["events"]), 1)

    def test_queue_survives_restart(self):
        enqueue(self.connection, "abc", {"a": 1}, self.target, now=0)
        self.connection.close()
        self.connection = connect(self.db)
        self.assertEqual(process_one(self.connection, now=0, sender=self.success)["status"], "delivered")
        self.assertIsNone(process_one(self.connection, now=1, sender=self.success))

    def test_exponential_backoff_and_retry_exhaustion(self):
        enqueue(self.connection, "abc", {"a": 1}, self.target, now=0)
        self.assertEqual(process_one(self.connection, now=0, sender=self.temporary_failure, policy="baseline")["status"], "pending")
        self.assertIsNone(process_one(self.connection, now=0.9, sender=self.temporary_failure, policy="baseline"))
        result = process_one(self.connection, now=1, sender=self.temporary_failure, policy="baseline")
        self.assertEqual(result["attempt"], 2)
        self.assertIsNone(process_one(self.connection, now=2.9, sender=self.temporary_failure, policy="baseline"))
        self.assertEqual(process_one(self.connection, now=3, sender=self.temporary_failure, policy="baseline")["status"], "dead")
        self.assertIsNone(process_one(self.connection, now=100, sender=self.temporary_failure, policy="baseline"))
        state = inspect(self.connection)
        self.assertEqual(state["events"][0]["last_error"], "HTTP 503")
        self.assertEqual([a["number"] for a in state["attempt_log"]], [1, 2, 3])

    def test_permanent_error_skips_retries(self):
        enqueue(self.connection, "abc", {"a": 1}, self.target, now=0)
        result = process_one(self.connection, now=0, sender=lambda *_: Delivery(False, False, "HTTP 400"))
        self.assertEqual(result["status"], "dead")
        self.assertEqual(result["attempt"], 1)
        self.assertIsNone(process_one(self.connection, now=1, sender=self.success))

    def test_success_after_failure(self):
        enqueue(self.connection, "abc", {"a": 1}, self.target, now=0)
        process_one(self.connection, now=0, sender=self.temporary_failure, policy="baseline")
        process_one(self.connection, now=1, sender=self.success)
        state = inspect(self.connection)
        self.assertEqual(state["events"][0]["status"], "delivered")
        self.assertIsNone(state["events"][0]["last_error"])
        self.assertEqual([a["result"] for a in state["attempt_log"]], ["HTTP 503", "HTTP 200"])

    def test_invalid_destinations_rejected(self):
        for target in ("https://127.0.0.1:8080/webhook", "http://example.com:8080/",
                       "http://127.0.0.1.evil.com:8080/", "http://user@127.0.0.1:8080/",
                       "http://127.0.0.1/", "http://127.0.0.1:99999/"):
            with self.subTest(target=target), self.assertRaises(InvalidTarget):
                enqueue(self.connection, "abc", {}, target)

    def test_bad_payload_and_key(self):
        with self.assertRaises(ValueError):
            enqueue(self.connection, "line\nbreak", {}, self.target)
        with self.assertRaises(ValueError):
            enqueue(self.connection, "abc", [], self.target)
        with self.assertRaises(ValueError):
            enqueue(self.connection, "abc", {"large": "a" * 70000}, self.target)
        with self.assertRaises(ValueError):
            enqueue(self.connection, "abc", {}, self.target, max_attempts=0)


class HTTPTests(unittest.TestCase):
    def test_real_loopback_retry_and_receiver_deduplication(self):
        with tempfile.TemporaryDirectory() as directory, Receiver(("127.0.0.1", 0)) as receiver:
            thread = threading.Thread(target=receiver.serve_forever, daemon=True)
            thread.start()
            connection = connect(Path(directory) / "relay.db")
            target = f"http://127.0.0.1:{receiver.server_port}/webhook"
            try:
                payload = {"type": "order.created", "simulate": "fail_once"}
                enqueue(connection, "test-order", payload, target, now=0)
                self.assertEqual(process_one(connection, now=0)["result"], "HTTP 503")
                self.assertEqual(process_one(connection, now=1)["result"], "HTTP 200")
                self.assertEqual(receiver.applied, {"test-order"})
                self.assertEqual(receiver.calls["test-order"], 2)
                # Models a worker crash after success but before recording it:
                # another HTTP call with the same idempotency key is harmless.
                self.assertTrue(deliver(target, "test-order", '{"type":"order.created"}').successful)
                self.assertEqual(receiver.applied, {"test-order"})
                self.assertEqual(receiver.calls["test-order"], 3)
            finally:
                connection.close()
                receiver.shutdown()
                thread.join(timeout=3)


if __name__ == "__main__":
    unittest.main()
