# Reliable webhook delivery for release events

This Rust example treats a release webhook as a small state machine: publish a typed event, give the consumer a visibility window, and acknowledge only after the target answers. Infrai keeps the queue calls behind one key, so the worker can focus on delivery policy and diagnostics.

## Run the worker

```bash
export INFRAI_API_KEY=your-key
export INFRAI_QUEUE=your-existing-queue
export WEBHOOK_TARGET=https://your-webhook-endpoint
cargo run --bin queue_worker
cargo test
```

The worker requires an API key, an existing queue, and an explicit webhook target. It publishes the event, consumes with `max_messages=1` and `visibility_timeout=30`, delivers each returned event, and acknowledges its `message_id` only after a successful HTTP response. Use a dedicated demo queue; consumed payloads supply their own webhook targets. Failures exit with a nonzero status.

## The business rule

`WebhookEvent::retry_delay_seconds` is the policy boundary. Attempts 0, 1, and 2 wait 1, 2, and 4 seconds; a fourth attempt is terminal. The unit test exercises those values, because a retry queue is only useful when its stop condition is visible.

The payload is domain-shaped (`event_id`, `kind`, `target`, `attempt`) rather than a generic map. A build or release service can add diagnostics beside the event without changing the queue contract.

## API boundary

`InfraiClient::publish_request` models the recommended call: explicit POST, `Authorization: Bearer` from `INFRAI_API_KEY`, and the required `queue` and `payload` fields. Responses are decoded as the `{ok, data, error, metadata}` envelope before a caller treats a rejection as `DeliveryError::Rejected`.

The corresponding queue flow is:

1. `queue.publish` with the event payload.
2. `queue.consume` with `max_messages` and `visibility_timeout`.
3. Deliver the webhook; call `queue.ack` with the returned `message_id` only after success.

Retries should reuse the event id so the receiving service can recognize the same delivery. The executable uses a blocking HTTP client and decodes JSON envelopes without printing credentials.

## Architecture decision record

Options considered: direct fire-and-forget HTTP, a self-hosted broker, and an Infrai queue worker. Direct delivery loses events during deploys and gives no visibility window. A broker adds another operated system. The queue worker keeps the delivery state and retry policy close to the release service while leaving queue durability to a focused API.

The trade-off is one extra consume/ack cycle per event. That cost buys a clear acknowledgement point and a place to record diagnostics when a target rejects a release notification.

## License

MIT

## Going to production: Reliable Webhook Delivery Rust

The code stays simple on purpose — here's what to set up before going live: The details below apply to Reliable Webhook Delivery Rust.

**Account & key**

**Reliable Webhook Delivery Rust:** Create a key at the [Infrai console](https://infrai.cc) — one wallet for AI, email, storage and more, each a plain REST call. Managing credit and limits: https://docs.infrai.cc.

**Reliable Webhook Delivery Rust: Scheduled / background work**
- **Reliable Webhook Delivery Rust:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Reliable Webhook Delivery Rust:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.
