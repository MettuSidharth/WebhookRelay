"""A small, durable, single-worker webhook queue using the Python standard library."""
from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import math
import sqlite3
import time
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import Request, build_opener, HTTPRedirectHandler

SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY,
    event_key TEXT NOT NULL UNIQUE,
    payload TEXT NOT NULL,
    target TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('pending', 'delivered', 'dead')),
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt REAL NOT NULL,
    max_attempts INTEGER NOT NULL,
    last_error TEXT
);
CREATE INDEX IF NOT EXISTS idx_due_events ON events(status, next_attempt, id);
CREATE TABLE IF NOT EXISTS attempts (
    event_id INTEGER NOT NULL REFERENCES events(id),
    number INTEGER NOT NULL,
    attempted_at REAL NOT NULL,
    result TEXT NOT NULL,
    PRIMARY KEY (event_id, number)
);
"""


class InvalidTarget(ValueError):
    """Destination is outside the intentionally loopback-only demo."""


class DuplicateConflict(ValueError):
    """An idempotency key was reused with different event content."""


@dataclass(frozen=True)
class Delivery:
    successful: bool
    retryable: bool
    detail: str
    retry_after: float | None = None


MAX_BACKOFF = 60.0
MAX_SERVER_DELAY = 3600.0


def parse_retry_after(value: str | None, now: float | None = None) -> float | None:
    """Accept non-negative delay-seconds or HTTP-date; ignore malformed values.

    Very large valid delays are returned as infinity and dead-lettered rather
    than violating the server's requested wait by silently truncating it.
    """
    if not value:
        return None
    value = value.strip()
    if value.isascii() and value.isdecimal():
        if len(value) > 12:
            return math.inf
        return float(int(value))
    try:
        parsed = parsedate_to_datetime(value)
        if parsed.tzinfo is None:
            return None
        return max(0.0, parsed.timestamp() - (time.time() if now is None else now))
    except (ValueError, TypeError, OverflowError, OSError):
        return None


def retry_delay(policy: str, base_delay: float, attempt: int, key: str,
                hint: float | None) -> float | None:
    """Baseline or capped backoff with stable jitter and a server delay floor.

    None means an excessively long server hint needs manual review rather than an
    automatic retry. A stable hash avoids Python's process-randomized hash().
    """
    exponential = base_delay * (2 ** (attempt - 1))
    if policy == "baseline":
        return exponential
    if policy != "adaptive":
        raise ValueError("Unknown retry policy.")
    if hint is not None and (not math.isfinite(hint) or hint > MAX_SERVER_DELAY):
        return None
    digest = hashlib.sha256(f"{key}:{attempt}".encode("ascii")).digest()
    fraction = int.from_bytes(digest[:8], "big") / (2 ** 64)
    backoff = min(MAX_BACKOFF, exponential)
    # Equal jitter: 50–100% of capped backoff. When the server asks for a
    # longer delay, add bounded jitter above that floor to avoid a new burst.
    jittered = backoff * (0.5 + 0.5 * fraction)
    if hint is None:
        return jittered
    return max(jittered, hint + min(2.0, backoff) * fraction)


def validate_target(target: str) -> None:
    parsed = urlparse(target)
    # Exact numeric loopback avoids DNS rebinding and limits this educational
    # project to local destinations. Redirects are disabled below as well.
    if parsed.scheme != "http" or parsed.hostname != "127.0.0.1" or parsed.username is not None:
        raise InvalidTarget("Use a local URL such as http://127.0.0.1:8080/webhook.")
    try:
        port = parsed.port
    except ValueError as exc:
        raise InvalidTarget("Invalid port.") from exc
    if port is None or not 1 <= port <= 65535 or parsed.fragment:
        raise InvalidTarget("Specify a valid local port and omit URL fragments.")


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def deliver(target: str, key: str, payload: str, timeout: float = 2.0) -> Delivery:
    validate_target(target)
    request = Request(
        target, data=payload.encode("utf-8"),
        headers={"Content-Type": "application/json", "Idempotency-Key": key}, method="POST",
    )
    # Ignore proxy environment variables for this strictly local project.
    from urllib.request import ProxyHandler
    opener = build_opener(ProxyHandler({}), NoRedirect())
    try:
        with opener.open(request, timeout=timeout) as response:
            return Delivery(True, False, f"HTTP {response.status}")
    except HTTPError as exc:
        code = exc.code
        hint = parse_retry_after(exc.headers.get("Retry-After")) if code in (429, 503) else None
        exc.close()
        return Delivery(False, code in (408, 429) or 500 <= code <= 599, f"HTTP {code}", hint)
    except http.client.HTTPException:
        return Delivery(False, True, "Malformed or incomplete HTTP response")
    except (URLError, OSError, TimeoutError):
        return Delivery(False, True, "Connection or timeout error")


def connect(path: str | Path) -> sqlite3.Connection:
    connection = sqlite3.connect(path)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    connection.executescript(SCHEMA)
    return connection


def enqueue(connection: sqlite3.Connection, key: str, payload: dict, target: str,
            max_attempts: int = 3, now: float | None = None) -> tuple[int, bool]:
    """Return (event_id, created). Identical duplicates reuse the existing row."""
    validate_target(target)
    if not key or len(key) > 128 or not key.isascii() or not all(c.isalnum() or c in "-_." for c in key):
        raise ValueError("Idempotency key must be 1–128 ASCII letters, digits, dots, hyphens or underscores.")
    if not 1 <= max_attempts <= 10:
        raise ValueError("max_attempts must be between 1 and 10.")
    if not isinstance(payload, dict):
        raise ValueError("Payload must be a JSON object.")
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)
    if len(canonical.encode("utf-8")) > 64 * 1024:
        raise ValueError("Payload exceeds 64 KiB.")
    when = time.time() if now is None else now
    with connection:
        cursor = connection.execute(
            """INSERT INTO events(event_key, payload, target, status, next_attempt, max_attempts)
               VALUES (?, ?, ?, 'pending', ?, ?) ON CONFLICT(event_key) DO NOTHING""",
            (key, canonical, target, when, max_attempts),
        )
        row = connection.execute("SELECT * FROM events WHERE event_key = ?", (key,)).fetchone()
        if (row["payload"], row["target"], row["max_attempts"]) != (canonical, target, max_attempts):
            raise DuplicateConflict(f"Key {key!r} already exists with different content or retry policy.")
        return int(row["id"]), cursor.rowcount == 1


def process_one(connection: sqlite3.Connection, now: float | None = None, base_delay: float = 1.0,
                sender=deliver, policy: str = "adaptive") -> dict | None:
    """Deliver the next due event, then atomically save its outcome and attempt log.

    Exactly one worker may run at a time. A crash after HTTP success but before
    the SQLite commit can resend the key; the receiver must deduplicate.
    """
    when = time.time() if now is None else now
    if not math.isfinite(base_delay) or base_delay <= 0:
        raise ValueError("base_delay must be positive and finite.")
    if policy not in ("baseline", "adaptive"):
        raise ValueError("Unknown retry policy.")
    row = connection.execute(
        "SELECT * FROM events WHERE status = 'pending' AND next_attempt <= ? ORDER BY next_attempt, id LIMIT 1",
        (when,),
    ).fetchone()
    if row is None:
        return None
    outcome = sender(row["target"], row["event_key"], row["payload"])
    number = row["attempts"] + 1
    # Retry-After delay-seconds starts when the response arrives, not when the
    # HTTP request was sent. Simulated runs supply an explicit deterministic clock.
    completed = time.time() if now is None else when
    if outcome.successful:
        status, error, next_attempt = "delivered", None, completed
    elif outcome.retryable and number < row["max_attempts"]:
        delay = retry_delay(policy, base_delay, number, row["event_key"], outcome.retry_after)
        if delay is None:
            status, error, next_attempt = "dead", f"{outcome.detail}; Retry-After exceeds 1h", completed
        else:
            status, error, next_attempt = "pending", outcome.detail, completed + delay
    else:
        status, error, next_attempt = "dead", outcome.detail, completed
    with connection:
        connection.execute(
            "UPDATE events SET status=?, attempts=?, last_error=?, next_attempt=? WHERE id=?",
            (status, number, error, next_attempt, row["id"]),
        )
        connection.execute(
            "INSERT INTO attempts(event_id, number, attempted_at, result) VALUES (?, ?, ?, ?)",
            (row["id"], number, when, outcome.detail),
        )
    return {"key": row["event_key"], "attempt": number, "result": outcome.detail,
            "status": status, "next_attempt": next_attempt if status == "pending" else None}


def inspect(connection: sqlite3.Connection) -> dict:
    events = [dict(r) for r in connection.execute(
        "SELECT id, event_key, status, attempts, max_attempts, next_attempt, last_error FROM events ORDER BY id")]
    attempts = [dict(r) for r in connection.execute(
        """SELECT events.event_key, attempts.number, attempts.attempted_at, attempts.result
           FROM attempts JOIN events ON events.id = attempts.event_id ORDER BY event_id, number""")]
    return {"events": events, "attempt_log": attempts}


def main(argv=None):
    parser = argparse.ArgumentParser(description="Local SQLite webhook queue.")
    parser.add_argument("--db", default="relay.db", help="Database file (default: relay.db).")
    commands = parser.add_subparsers(dest="command", required=True)
    add = commands.add_parser("enqueue", help="Add a JSON event to the durable queue.")
    add.add_argument("key")
    add.add_argument("target")
    add.add_argument("payload", help="JSON object, or @path/to/payload.json to read a file.")
    add.add_argument("--max-attempts", type=int, default=3)
    worker = commands.add_parser("work", help="Process all events that are due now.")
    worker.add_argument("--base-delay", type=float, default=1)
    worker.add_argument("--policy", choices=("adaptive", "baseline"), default="adaptive")
    worker.add_argument("--watch", action="store_true", help="Keep polling once a second until Ctrl+C.")
    commands.add_parser("status", help="Print stored event statuses and attempt history.")
    args = parser.parse_args(argv)
    connection = connect(args.db)
    try:
        if args.command == "enqueue":
            raw = Path(args.payload[1:]).read_text(encoding="utf-8") if args.payload.startswith("@") else args.payload
            event_id, created = enqueue(connection, args.key, json.loads(raw), args.target, args.max_attempts)
            print(json.dumps({"id": event_id, "created": created}))
        elif args.command == "status":
            print(json.dumps(inspect(connection), indent=2))
        else:
            if args.base_delay <= 0:
                raise ValueError("Set a positive --base-delay.")
            while True:
                result = process_one(connection, base_delay=args.base_delay, policy=args.policy)
                if result:
                    print(json.dumps(result), flush=True)
                elif not args.watch:
                    break
                else:
                    time.sleep(1)
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
    except KeyboardInterrupt:
        return 0
    finally:
        connection.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
