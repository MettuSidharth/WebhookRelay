import json
import tempfile
import threading
import unittest
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from webhook_lab import make_server


class LabHTTPTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.server = make_server(0, self.tmp.name)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.root = f"http://127.0.0.1:{self.server.server_port}"

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)
        self.tmp.cleanup()

    def post(self, action, payload):
        req = Request(self.root + "/api/" + action, data=json.dumps(payload).encode(),
                      headers={"Content-Type":"application/json"}, method="POST")
        with urlopen(req, timeout=4) as response:
            return json.load(response)

    def add(self, scenario, key="order-101"):
        return self.post("enqueue", {"key":key,"scenario":scenario,"max_attempts":4})

    def drain(self):
        state = self.post("step", {})
        for _ in range(10):
            if not state["pending"]:
                return state
            state = self.post("step", {})
        self.fail("Queue failed to drain")

    def test_real_http_page_and_dedup_restart(self):
        with urlopen(self.root + "/", timeout=4) as response:
            page = response.read().decode("utf-8-sig")
        self.assertIn("WebhookRelay", page)
        self.assertIn("Step one attempt", page)
        self.assertEqual(self.add("temporary")["pending"], 1)
        duplicate = self.add("temporary")
        self.assertEqual(duplicate["duplicates"], 1)
        self.assertEqual(len(duplicate["events"]), 1)
        first = self.post("step", {})
        self.assertEqual(first["timeline"][0]["result"], "HTTP 503")
        self.assertIn("Recovered 1 events", self.post("restart", {})["last"])
        finish = self.drain()
        self.assertEqual(finish["delivered"], 1)
        self.assertEqual(finish["applied"], 1)
        self.assertEqual(len(finish["attempt_log"]), 2)

    def test_adaptive_vs_baseline_rate_limit(self):
        self.add("rate_limit")
        good = self.drain()
        self.assertEqual(good["delivered"], 1)
        self.assertGreaterEqual(good["clock"], 10)
        self.assertEqual(len(good["timeline"]), 2)
        self.post("reset", {"policy": "baseline"})
        self.add("rate_limit")
        bad = self.drain()
        self.assertEqual(bad["dead"], 1)
        self.assertEqual(bad["applied"], 0)
        self.assertEqual(bad["clock"], 7)
        self.assertEqual(len(bad["timeline"]), 4)

    def test_permanent_timeout_and_conflict(self):
        self.add("permanent", key="bad")
        self.add("timeout", key="lost")
        with self.assertRaises(HTTPError) as exc:
            self.add("healthy", key="bad")
        self.assertEqual(exc.exception.code, 400)
        final = self.drain()
        self.assertEqual((final["dead"], final["delivered"], final["applied"]), (1,1,1))
        self.assertEqual(len(final["attempt_log"]), 3)
        self.assertTrue(any("already applied" in r["result"] for r in final["timeline"]))

    def test_reject_cross_origin_and_invalid_policy(self):
        request = Request(self.root + "/api/reset", data=b'{}', method="POST",
                          headers={"Content-Type": "application/json", "Origin":"https://example.com"})
        with self.assertRaises(HTTPError) as error:
            urlopen(request, timeout=4)
        self.assertEqual(error.exception.code, 403)
        error.exception.close()
        with self.assertRaises(HTTPError) as error:
            self.post("reset", {"policy":"unknown"})
        self.assertEqual(error.exception.code, 400)
        error.exception.close()


if __name__ == "__main__":
    unittest.main()

