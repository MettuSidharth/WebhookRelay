# Retry policy stress experiment

## Research and provenance

The two retry policies model documented protocol behavior rather than use private service logs:

- [RFC 9110, HTTP Semantics, §10.2.3 Retry-After](https://www.rfc-editor.org/rfc/rfc9110.html#name-retry-after) specifies the delay-seconds and HTTP-date header forms and how the header can signal recovery time for HTTP 503.
- [RFC 6585, §4, 429 Too Many Requests](https://www.rfc-editor.org/rfc/rfc6585.html#section-4) defines HTTP 429 rate limiting and the optional Retry-After header.
- [AWS Architecture Blog: Exponential Backoff and Jitter](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/) describes simulation-based comparison of synchronized retries against jittered retries.

A search found example projects and mock/sample webhook logs, but no independently verified, suitably labelled real-world delivery trace with confirmed provenance and redistribution rights. The dataset here is newly generated fictional data, not a download or reconstruction of customer logs. It is available to inspect and reproduce using the same seed. No credential, external endpoint, or paid service is used by the experiment.

## Reproduction

```text
python stress.py --seed 20261223
python -m unittest discover -s tests -v
```

This writes:

- `benchmark/events.csv`: 500 synthetic event records with scenario, arrival, recovery time, attempt budget and duplicate count.
- `benchmark/attempts.csv`: all baseline and adaptive attempt decisions, status and next retry time.
- `benchmark/summary.json`: reported metrics and scenario breakdown.
- `benchmark/seed_sweep.json`: sensitivity check on five neighbouring seeds.

Actual SQLite enqueue, unique constraints, worker scheduler, status transitions and attempt logs are used; the network transport is replaced with a deterministic simulated receiver. Both policies receive the exact same dataset and reset receiver state before each run. The simulated clock jumps to each next eligible attempt. A database is closed and reopened during each run before more events are processed. This verifies persisted scheduling and restart recovery, not actual crash-safe exactly-once delivery.

## Difficult scenarios

| Scenario | Count | Expected behavior |
|---|---:|---|
| Simultaneous rate-limited burst | 180 | Receiver handles 10 distinct events per simulated second and returns 429 with 2-second Retry-After to overflow |
| Outage with valid recovery hint | 100 | 503 until recovery 8–12 seconds after arrival, then 200 |
| Timeout after applying the event | 60 | First attempt times out after the simulated business action; receiver deduplicates repeated key |
| Malformed Retry-After | 40 | 503 with unusable hint; fallback to local delay until recovery at 2 seconds |
| Healthy | 50 | Immediate 200 |
| Permanent 400 | 30 | One attempt and dead-letter |
| Persistent 503 | 25 | Stop after bounded attempts |
| Excessive Retry-After | 15 | 429 with 7200-second hint; adaptive policy dead-letters for manual review rather than violating cooldown |

Each seed also injects zero to two identical enqueue retries per event and a deterministic subset of conflicting keys. Baseline and adaptive use the same max attempt budgets, normally four (five for malformed-hint cases).

## Measured result, seed 20261223

| Metric | Original exponential backoff | Adaptive backoff |
|---|---:|---:|
| Total events | 500 | 500 |
| Delivered | 190 | 335 |
| Dead-lettered | 310 | 165 |
| Recoverable delivery (out of 430) | 44.19% | 77.91% |
| Total delivery attempts | 1,540 | 1,290 |
| Peak retry attempts / simulated second | 309 | 237 |
| Peak all attempts / simulated second | 363 | 342 |
| Identical enqueue duplicates ignored | 507 | 507 |
| Conflicting keys rejected | 46 | 46 |
| Duplicate simulated business actions | 0 | 0 |
| Receiver deduplicated timeout retries | 60 | 60 |
| p50 delivery time, delivered only (simulated seconds) | 1.000 | 4.406 |
| p95 delivery time, delivered only (simulated seconds) | 7.000 | 12.202 |
| Median delivery time on 173 events delivered by both policies | 1.000 | 0.698 |

The adaptive policy delivered **145 more events** and used **16.23% fewer attempts** and **23.30% fewer peak retry attempts** in this designed workload. The main improvement comes from respecting the server recovery interval instead of exhausting retry budget earlier. Adaptive delivers 100/100 hinted outage events where baseline delivers 0/100. In the simultaneous burst, adaptive delivers 85 vs baseline 40, but 95 burst events still exhaust their budget. The five-seed sweep yielded 335 vs 190 delivered for each seed, and adaptive peak retries ranged 232–242 vs baseline 294–311. Scenario mix and capacity schedule are still fixed; this is a sensitivity check, not statistical generalization.

Higher p95 for adaptive is expected: more outage-delayed events finish instead of dying early. Its fallback jitter also makes slightly earlier retries on malformed hints; 135 requests vs 120 baseline in that scenario. The benchmark's timings are simulated elapsed delivery times, not measured network latency or real requests/second. A future endpoint-wide pacing mechanism could further address burst exhaustion.

## Actual transport tests

The suite adds tests using real loopback HTTP servers for 429/Retry-After, malformed hints, HTTP timeouts, invalid status lines, blocked redirects, permanent HTTP errors, and a 200 response with opaque/non-JSON body. WebhookRelay treats HTTP 2xx as acknowledgment and does not require a receiver response body to be JSON; an invalid status line is a delivery failure. Additional tests cover retry time persistence, header formats, jitter caps and excessive wait handling. These tests verify local behavior, not remote throughput.

## What changed

The original policy retries at deterministic intervals (1, 2, 4 seconds by default). The new policy uses capped exponential delay (60 seconds) with stable per-event/attempt jitter, validates delay-seconds or date-based Retry-After headers, and honors a valid server-specified floor. It keeps a bound on automatic retry attempts and rejects hints exceeding the one-hour policy limit rather than violating the requested cooldown. SHA-256 of the event key and attempt gives reproducible jitter across process restarts. A SQLite index improves due-event lookup. No production architecture, credentials, external connectivity or production performance claim is implied.

## Windows verification

On Python 3.11.9, the first loopback run exposed a TCP fixture portability issue: closing the server with unread request bytes could reset the connection rather than deliver the deliberately malformed response. The test now drains the full request and half-closes its write side before shutdown. The failure remained retryable in the relay; no production retry logic was changed. All 15 tests passed on rerun.
