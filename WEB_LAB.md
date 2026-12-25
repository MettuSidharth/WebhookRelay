# Interactive WebhookRelay lab

Launch from the project folder on Windows:

```powershell
python -B webhook_lab.py --port 8767
```

Open http://127.0.0.1:8767/ in your browser. Press Ctrl+C in the terminal to stop it.

## Workflow overview

![WebhookRelay architecture: event, SQLite queue, worker, receiver and retry path](workflow.svg)

The diagram is a static architecture illustration, not a demonstration or a measurement. Use the lab above for actual queue outcomes.

## Best demonstration in 60 seconds

1. On the initial **Adaptive** policy, choose **Rate limited** (429, 10-second recovery), key `order-101`, four attempts.
2. Enqueue it; send the same key again. Only one queue row exists: the duplicate counter increases.
3. Step twice. The first attempt receives HTTP 429, and the second succeeds after at least 10 simulated seconds. Observe the flow from the queue to retry worker to receiver and the colored outcomes.
4. Start fresh with **Baseline**, repeat the same scenario. Baseline runs attempts at simulated times 0, 1, 3 and 7 seconds, exhausts its budget, and never reaches the 10-second recovery.
5. Reset again and choose **Timeout after applying the order**. The receiver acts only once while the delivery is retried. Reopen SQLite midway to see the stored event and attempt history survive.

The HTTP server is localhost-only. All events are fictional and stored in temporary SQLite databases. The demo executes the actual queue, idempotency, scheduling and retry functions in relay.py; receiver outcomes and timing are deterministic simulations. The underlying CLI and tests exercise real localhost network conditions separately. No production performance or live customer data is claimed.

## Tests

```text
python -B -m unittest discover -s tests -p test_webhook_lab.py -v
python -B -m unittest discover -s tests -v
```

Four HTTP integration tests verify the page, queue, duplicates, restart, policy comparison, permanent errors, timeout deduplication and cross-origin rejection. Existing tests are preserved.


## Manual CLI demonstration

Terminal 1:
```sh
python receiver.py --port 8080
```

Terminal 2 (same event key submitted twice):
```sh
python relay.py enqueue order-101 http://127.0.0.1:8080/webhook "@examples/order.json"
python relay.py enqueue order-101 http://127.0.0.1:8080/webhook "@examples/order.json"
python relay.py work --watch
```

Stop the worker using Ctrl+C. Inspect durable states with `python relay.py status`. Use a fresh database on repeat runs (`python relay.py --db another.db ...`) or a new event key. The example payload is fictional and deliberately causes a transient error.
