# Interview guide

## 30-second explanation

WebhookRelay is a small Python/SQLite delivery queue that demonstrates how to avoid losing events when an HTTP receiver temporarily fails. It persists events before attempting delivery, prevents duplicate queue entries with an idempotency key, retries transient failures using exponential backoff, and places exhausted or permanent failures into a dead state. A local HTTP receiver lets me reproduce and inspect failure scenarios without external services.

## Questions and answers to understand

**Why use a queue instead of immediately sending a POST?**  
The event is saved before any HTTP delivery. A temporary outage or process restart doesn't automatically erase pending events, and the delivery can be retried later.

**Why is the event key unique?**  
A sender may make the same enqueue request again after a timeout. A unique database constraint prevents duplicate queue rows, while canonical JSON lets us detect matching content even if keys are in a different order.

**What if the sender crashes after the receiver processes a request but before the database records success?**  
The event remains pending, so it can be sent again. We cannot atomically commit a remote HTTP operation and a local SQLite row. The receiver must persist its own event keys and apply side effects idempotently. This is not an exactly-once guarantee.

**Why exponential backoff?**  
Repeated requests during an outage overload the receiver. Waiting 1, 2, and then 4 seconds (or the chosen base delay) spreads retries over time. The baseline demo schedules attempts at t=0, t=1, and t=3. The adaptive policy caps backoff at 60 seconds and uses stable equal jitter to spread retries. A valid Retry-After header on 429/503 establishes a minimum delay. Excessively long hints are dead-lettered for manual review instead of retrying prematurely.

**Why no retry for HTTP 400?**  
A malformed request normally stays malformed if sent again; retrying it wastes resources. The status becomes dead immediately. HTTP 429 and 5xx responses are more likely to be temporary. Some real-service HTTP errors require provider-specific classification.

**What does SQLite protect?**  
It persists the queue after the process exits. It also commits the attempt log and status together, so a recorded outcome and its event state do not separate. It cannot make an HTTP request exactly-once.

**How would you support concurrent workers?**  
Claim each due event with an atomic conditional update or transaction; attach a lease expiration and worker ID; safely reclaim abandoned work. Use idempotent receivers. The current implementation assumes one worker.

**How do you know it works?**  
The automated tests exercise duplicate/conflicting keys, restart recovery, retry timing, exhaustion, permanent failures, local destination checks and real HTTP integration. The demo additionally displays the fake receiver's business-action IDs.

**How did you stress-test it?**  
I used a seeded synthetic 500-event trace instead of claiming customer logs. The actual SQLite scheduler runs twice, first with baseline backoff and then with adaptive delays. It includes 180 simultaneous requests against a capacity-limited simulated receiver, 100 outages lasting 8–12 seconds, permanent failures, timeout-after-apply, malformed hints, duplicates and a mid-run database close/reopen. The improved policy delivers 335 vs 190 and makes 1,290 vs 1,540 attempts. It still loses 95 recoverable burst events, so production rate control remains an opportunity. Separate loopback tests exercise real network timeouts and malformed HTTP replies. Explain that these are simulation results, not actual commercial throughput.

## Practice tasks

1. Explain the queue and attempt table without reading from the README.
2. Change the demo to allow five attempts and predict the due times before running it.
3. Add a test for HTTP 429 classification.
4. Sketch an atomic claim/lease for multiple workers before trying to implement it.
5. Distinguish which project features were produced with AI assistance and which you personally understand, modified, or verified.
