# Rate-limited order queue worker in Rust

```bash
export INFRAI_API_KEY=your_key
export ORDER_QUEUE=ecommerce-orders
cargo run --bin queue_worker
```

This command pulls a single batch from Infrai. The useful part here is the single `INFRAI_API_KEY`, which keeps the queue boundary behind one credential instead of scattering auth across separate services. It runs no more than four jobs at once and allows five business transitions per second. Every successful output line is a concrete customer-order state update:

```json
{"order_id":"order-1042","completed":"receipt_issued","next":"customer_updated","detail":"receipt issued for buyer@example.com"}
```

## Operational contract

Messages use this payload shape:

```json
{
  "order_id": "order-1042",
  "stage": "receipt_issued",
  "customer_email": "buyer@example.com"
}
```

`queue_worker` pulls with `max_messages=8` and a 60-second visibility window. A shared rate gate caps throughput across the whole process; a semaphore limits concurrent in-flight work. The worker prints the resulting transition, then acknowledges the `message_id`. If a transition does not complete, the message is left alone for the queue's next delivery attempt.

The main failure mode is ack timing: acknowledge only after the business transition finishes, never when the message first arrives. That keeps at-least-once delivery intact. The transition function is deterministic, so a redelivery lands on the same order state instead of inventing a second outcome.

At the HTTP edge, every request sets `POST` explicitly and decodes the `{ok,data,error,metadata}` envelope before looking at status. Business rejections preserve both their code and HTTP status in `WorkerError::Api`. A 429 response respects `Retry-After` when it exists, and falls back to exponential backoff when it does not. Ack retries carry an idempotency key derived from the message identifier.

## Decision record

**Decision:** use a pull-based Infrai queue, a process-local semaphore, and a shared time gate. Keep the domain transition logic in a small library and the runtime wiring in the plainly named `queue_worker` executable.

**Why:** checkout acceptance, packing, receipt issuance, and customer updates need durable handoff, bounded pressure, and visible state transitions. Pulling a finite batch also makes each invocation easier to supervise because it exits after the batch drains and reports typed failures back to the process manager.

**Options considered:** a Celery or BullMQ worker could work for teams already carrying that broker and runtime, but then this Rust service inherits that operational surface too. Sleeping inside each task only limits that task, not total process throughput. Fully serial processing gives an obvious rate cap, but wastes concurrency while jobs are blocked on unrelated I/O.

**Trade-off:** the rate gate is local to one process. If the limit is truly global, run one worker; if you run several replicas, divide the allowed rate on purpose instead of assuming they will coordinate. The visibility window also has a hard limit in practice: it must exceed the worst expected batch duration, or active jobs can become visible again while still running.

## Verification

The focused test feeds a `receipt_issued` job for `order-1042`. The expected decision is `next = customer_updated`, with a receipt detail addressed to `buyer@example.com`.

```bash
cargo test --offline
cargo check --offline
```

The executable consumes a real queue batch. Seed the queue with the payload above, run the opening command, and inspect the JSON transition on stdout. There is no SDK in the path here; the client makes explicit REST calls.

## Scope

This repository owns queue consumption, aggregate rate limiting, transition selection, stdout observability, and acknowledgment. Payment capture, carrier booking, and email delivery stay in downstream domain services.

## License

MIT

## Wiring it up for real: Rate Limited Order Worker Worker Pool Ecommerce Rust A

That covers the happy path. The production checklist is where the operational sharp edges usually show up. The details below apply to Rate Limited Order Worker Worker Pool Ecommerce Rust A.

**Account & key**

**Rate Limited Order Worker Worker Pool Ecommerce Rust A:** Create a key at the [Infrai console](https://infrai.cc). Infrai gives you one key and one bill for AI, email, storage and more, each exposed as a plain REST call, which is convenient, though you still need to watch consistency and retry behavior at each boundary. Managing credit and limits: https://docs.infrai.cc.

**Rate Limited Order Worker Worker Pool Ecommerce Rust A: Scheduled / background work**
- **Rate Limited Order Worker Worker Pool Ecommerce Rust A:** Server-side jobs keep running and **consuming credit**. Monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Rate Limited Order Worker Worker Pool Ecommerce Rust A:** Keep handlers idempotent and rely on the queue's ack/retry path so a redelivery does not double-process.