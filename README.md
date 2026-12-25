# WebhookRelay

**Reliable event delivery when a receiving service is temporarily unavailable.**

A Python and SQLite mini-project for exploring durable event queues, idempotent delivery, and adaptive retry scheduling. Designed as a reproducible local engineering lab, not a hosted service.

![WebhookRelay system map showing event ingestion, durable queue, worker, receiver, and retry path](workflow.svg)

## Abstract

When an online store sends an order event to a downstream service, a transient outage can lose the notification. Blind retries can also cause duplicate actions or overload the receiver. WebhookRelay persists events before attempting delivery, detects duplicate and conflicting event keys, and compares ordinary exponential backoff with an adaptive policy that respects HTTP Retry-After and adds bounded, stable jitter. Every attempt is recorded in SQLite, and an interactive browser lab lets visitors reproduce failure and recovery scenarios without any external services or customer data.

## Run the interactive lab

Requires Python 3.10+; no packages or API keys. Open a terminal in this repository:

```sh
python -B webhook_lab.py --port 8767
```

Open [http://127.0.0.1:8767/](http://127.0.0.1:8767/) and choose a scenario. Start with **Adaptive / Rate limited**, enqueue the same key twice, step through delivery, then compare Baseline. The adaptive policy waits for the recovery window; the baseline may exhaust attempts first. Try a permanent error or timeout after processing, and reopen SQLite to verify queue persistence. The browser lab runs the real queue and scheduler with a deterministic simulated receiver and clock. [Demo walkthrough](WEB_LAB.md).

Other reproducible entry points:

```sh
python -B demo.py
python -B stress.py --seed 20261223
python -B -m unittest discover -s tests -v
```

The CLI demo uses real loopback HTTP, a temporary database, and simulated scheduling time. For manual CLI usage see [the walkthrough](WEB_LAB.md).

## How it works

1. **Enqueue:** validate payload and loopback-only target, store canonical JSON and a unique event key in SQLite. Repeated identical requests return the original row; conflicting content is rejected.
2. **Worker:** select the next due event and POST the payload with an Idempotency-Key header.
3. **Classify:** 2xx delivers; 408, 429, 5xx and transport failures may retry; permanent errors or exhausted attempts move to dead.
4. **Schedule:** the adaptive policy uses a 60-second backoff cap and stable equal jitter. A valid Retry-After on 429 or 503 is a lower bound on delay. Hints over an hour are moved to dead for review, rather than violating the receiver's requested cooldown.
5. **Persist:** each attempt and its resulting status commit together. The mock receiver deduplicates business actions by key.

## Stress experiment

Same 500 newly generated fictional events in each run, including simultaneous bursts, rate limits, outages, malformed headers, permanent failures, and timeouts after the receiver acts. Real SQLite scheduling and status updates, with a deterministic receiver and simulated time.

| Metric | Baseline | Adaptive |
| --- | ---: | ---: |
| Delivered / 500 | 190 | 335 |
| Recoverable events delivered | 44.19% | 77.91% |
| Total attempts | 1,540 | 1,290 |
| Peak retries / simulated second | 309 | 237 |
| Duplicate simulated business actions | 0 | 0 |
| p95 delivered-only time (simulated seconds) | 7.000 | 12.202 |

The adaptive policy delivered 145 more events with 16.23% fewer total attempts in this scenario. It waited longer for some recoveries and still failed 95 of 180 burst events. These results do not measure production latency or throughput. [Full methodology, synthetic traces and limitations](BENCHMARK.md).

## Implementation and verification

| File | Role |
| --- | --- |
| relay.py | SQLite queue, HTTP transport, retry logic and CLI |
| receiver.py / demo.py | Local HTTP mock receiver and reproducible scenario |
| webhook_lab.py / webhook_lab.html | Interactive local web lab |
| stress.py / benchmark/ | Seeded synthetic benchmark and reproducible result files |
| tests/ | Unit, real loopback transport, benchmark and browser-lab HTTP API tests |
| workflow.svg | Standalone architecture illustration |

Verification: 19 automated tests passed on Windows with Python 3.11.9. Tests include HTTP 429/503, timeouts, malformed status lines, blocked redirects, restart, idempotency and policy comparison. A GitHub Actions workflow is included for future Linux/Windows checks; hosted CI has not been run for this release.

## Scope and limitations

Educational, local-only prototype. Targets are restricted to numeric loopback HTTP; redirects and proxy forwarding are disabled. One worker is supported; concurrent workers need transactional claims and leases. Delivery is at-least-once style, not exactly-once: a crash after the receiver acts but before the sender commits can trigger repeat delivery. The mock receiver's idempotency state is in memory; a production receiver must persist it transactionally. Production authentication, HTTPS, webhook signatures, durable receiver deduplication, dead-letter recovery, endpoint-level pacing and observability remain future work. No real customer records, credentials, external network dependencies or deployment are included.

## Development note

AI-assisted initial implementation and documentation for a learning and portfolio exercise. Automated tests and local demos were executed and measured; no production use or independent human authorship is claimed. The [interview guide](INTERVIEW.md) documents concepts and tradeoffs for study.
