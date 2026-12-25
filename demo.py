"""End-to-end demo against an ephemeral local HTTP receiver."""
from __future__ import annotations

import tempfile
import threading
from pathlib import Path

from receiver import Receiver
from relay import connect, enqueue, inspect, process_one


def main():
    with tempfile.TemporaryDirectory() as directory:
        db_path = Path(directory) / "demo.db"
        with Receiver(("127.0.0.1", 0)) as receiver:
            thread = threading.Thread(target=receiver.serve_forever, daemon=True)
            thread.start()
            target = f"http://127.0.0.1:{receiver.server_port}/webhook"
            connection = connect(db_path)
            try:
                one = {"type": "order.created", "order_id": "DEMO-101", "simulate": "fail_once"}
                print("Enqueue DEMO-101:", enqueue(connection, "order-101", one, target, now=0))
                print("Duplicate DEMO-101:", enqueue(connection, "order-101", one, target, now=0))
                enqueue(connection, "order-102", {"type": "order.created", "simulate": "always_fail"}, target, now=0)
                enqueue(connection, "order-103", {"type": "order.created", "simulate": "invalid"}, target, now=0)
                connection.close()
                connection = connect(db_path)  # Simulate queue restart before processing.
                print("\nWorker restarted. SQLite recovered the pending events. (baseline timing)")
                for now in (0, 1, 3):
                    while (result := process_one(connection, now=now, policy="baseline")) is not None:
                        print(f"t={now}s: {result['key']:12} attempt {result['attempt']} -> {result['result']:9} {result['status']}")
                print("\nFinal event statuses")
                for event in inspect(connection)["events"]:
                    print(f"  {event['event_key']}: {event['status']} ({event['attempts']} attempts)")
                print("Receiver applied:", sorted(receiver.applied))
                assert receiver.applied == {"order-101"}
            finally:
                connection.close()
                receiver.shutdown()
                thread.join(timeout=3)


if __name__ == "__main__":
    main()
