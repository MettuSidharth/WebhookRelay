"""Reproducible, seeded synthetic stress comparison; real SQLite, simulated receiver/time."""
from __future__ import annotations

import argparse
import csv
import json
import math
import random
import statistics
import tempfile
from collections import Counter, defaultdict
from pathlib import Path

from relay import Delivery, DuplicateConflict, connect, enqueue, inspect, process_one

SEED = 20261223
TARGET = "http://127.0.0.1:8080/webhook"  # Transport injected; no network calls.


def generate(seed=SEED):
    rng = random.Random(seed)
    # Deliberately difficult, not a representative distribution of real incidents.
    scenarios = [
        ("rate_burst", 180, 4), ("outage_hint", 100, 4),
        ("timeout_after_apply", 60, 4), ("malformed_hint", 40, 5),
        ("healthy", 50, 4), ("permanent_400", 30, 4),
        ("permanent_503", 25, 4), ("long_retry_hint", 15, 4),
    ]
    rows = []
    for category, count, budget in scenarios:
        for idx in range(count):
            arrival = 0.0 if category == "rate_burst" else float(rng.randint(0, 2))
            recover_at = arrival + rng.randint(8, 12) if category == "outage_hint" else arrival + 2
            rows.append({"key": f"{category}-{idx:03d}", "scenario": category,
                         "arrival_s": arrival, "recover_at_s": recover_at,
                         "max_attempts": budget,
                         "duplicates": rng.randint(0, 2)})
    rng.shuffle(rows)
    return rows


class SimulatedReceiver:
    def __init__(self, records):
        self.records = {r["key"]: r for r in records}
        self.calls = Counter()
        self.business_actions = Counter()
        self.rate_accepted = Counter()
        self.now = 0.0
        self.deduplicated = 0

    def send(self, _target, key, _payload):
        event = self.records[key]
        category = event["scenario"]
        self.calls[key] += 1
        if self.business_actions[key]:
            self.deduplicated += 1
            return Delivery(True, False, "HTTP 200 (already applied)")
        if category == "rate_burst":
            second = math.floor(self.now)
            # Burst overload model: at most 10 successful distinct events per
            # simulated second. Send a two-second cooldown on excess arrivals.
            if self.rate_accepted[second] >= 10:
                return Delivery(False, True, "HTTP 429", 2)
            self.rate_accepted[second] += 1
        elif category == "outage_hint" and self.now < event["recover_at_s"]:
            return Delivery(False, True, "HTTP 503", event["recover_at_s"] - self.now)
        elif category == "malformed_hint" and self.now < event["recover_at_s"]:
            # Same result as a parsed malformed Retry-After (None).
            return Delivery(False, True, "HTTP 503 (invalid header)")
        elif category == "timeout_after_apply":
            self.business_actions[key] += 1
            return Delivery(False, True, "Timeout after receiver applied")
        elif category == "permanent_400":
            return Delivery(False, False, "HTTP 400")
        elif category == "permanent_503":
            return Delivery(False, True, "HTTP 503")
        elif category == "long_retry_hint":
            return Delivery(False, True, "HTTP 429", 7200)
        self.business_actions[key] += 1
        return Delivery(True, False, "HTTP 200")


def percentile(values, fraction):
    if not values:
        return None
    return round(sorted(values)[math.ceil(fraction * len(values)) - 1], 3)


def run_trial(records, policy, db):
    receiver = SimulatedReceiver(records)
    con = connect(db)
    duplicates = conflicts = 0
    trace = []
    try:
        for event in records:
            key = event["key"]
            payload = {"type": "order.created", "fictional_order": key}
            enqueue(con, key, payload, TARGET, event["max_attempts"], now=event["arrival_s"])
            for _ in range(event["duplicates"]):
                _, created = enqueue(con, key, payload, TARGET, event["max_attempts"], now=event["arrival_s"])
                assert not created
                duplicates += 1
            # Deliberately conflict with 1 in 11 queue keys.
            if (sum(key.encode("ascii")) % 11) == 0:
                try:
                    enqueue(con, key, {"type": "wrong.payload"}, TARGET,
                            event["max_attempts"], now=event["arrival_s"])
                    raise AssertionError("conflicting event accepted")
                except DuplicateConflict:
                    conflicts += 1
        restarted = False
        while True:
            row = con.execute("SELECT MIN(next_attempt) FROM events WHERE status='pending'").fetchone()
            if row[0] is None:
                break
            now = row[0]
            if not restarted and now >= 2.5:
                con.close()
                con = connect(db)
                restarted = True
            receiver.now = now
            result = process_one(con, now=now, sender=receiver.send, policy=policy)
            trace.append({"policy": policy, "time_s": now, **result})
        state = inspect(con)
        assert restarted, "restart scenario not exercised"
        assert len(state["events"]) == len(records)
        assert len(state["attempt_log"]) == len(trace)
        assert sum(row["attempts"] for row in state["events"]) == len(trace)
        assert all(row["attempts"] <= row["max_attempts"] for row in state["events"])
        assert max(receiver.business_actions.values()) <= 1
        delivered = {}
        by_scenario = defaultdict(Counter)
        total_by_sec = Counter()
        retries_by_sec = Counter()
        for attempt in trace:
            sec = math.floor(attempt["time_s"])
            total_by_sec[sec] += 1
            if attempt["attempt"] > 1:
                retries_by_sec[sec] += 1
            if attempt["status"] == "delivered":
                key = attempt["key"]
                delivered[key] = attempt["time_s"] - receiver.records[key]["arrival_s"]
        for event in state["events"]:
            category = receiver.records[event["event_key"]]["scenario"]
            by_scenario[category][event["status"]] += 1
            by_scenario[category]["attempts"] += event["attempts"]
        recoverable = sum(r["scenario"] not in ("permanent_400", "permanent_503", "long_retry_hint")
                          for r in records)
        report = {
            "events": len(records), "duplicates_ignored": duplicates,
            "conflicting_keys_rejected": conflicts, "durable_restart_completed": restarted,
            "delivered": len(delivered), "dead": len(records) - len(delivered),
            "recoverable_events": recoverable,
            "recoverable_delivery_percent": round(100 * len(delivered) / recoverable, 2),
            "attempts": len(trace), "peak_retries_per_simulated_second": max(retries_by_sec.values(), default=0),
            "peak_attempts_per_simulated_second": max(total_by_sec.values(), default=0),
            "receiver_duplicate_actions": sum(max(0, v-1) for v in receiver.business_actions.values()),
            "receiver_deduplicated_retries": receiver.deduplicated,
            "p50_delivery_time_s_delivered": percentile(list(delivered.values()), 0.50),
            "p95_delivery_time_s_delivered": percentile(list(delivered.values()), 0.95),
            "scenario": {k: dict(v) for k, v in sorted(by_scenario.items())},
        }
        return report, trace, delivered
    finally:
        con.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=SEED)
    parser.add_argument("--output", type=Path, default=Path("benchmark"))
    args = parser.parse_args(argv)
    records = generate(args.seed)
    args.output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        baseline, bt, bd = run_trial(records, "baseline", Path(tmp) / "base.db")
        adaptive, at, ad = run_trial(records, "adaptive", Path(tmp) / "adaptive.db")
    shared = sorted(bd.keys() & ad.keys())
    report = {"seed": args.seed, "source": "seeded synthetic receiver/time; actual SQLite scheduler",
              "baseline": baseline, "adaptive": adaptive,
              "shared_success_count": len(shared),
              "shared_success_median_time_baseline_s": percentile([bd[k] for k in shared], 0.50),
              "shared_success_median_time_adaptive_s": percentile([ad[k] for k in shared], 0.50)}
    for name, rows in [("events.csv", records), ("attempts.csv", bt+at)]:
        with (args.output / name).open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    (args.output / "summary.json").write_text(json.dumps(report, indent=2)+"\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
