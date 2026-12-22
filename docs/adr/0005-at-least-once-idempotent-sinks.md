# 0005. At-least-once delivery into idempotent sinks

**Status:** accepted

## Context

Flink checkpoints are exactly-once *inside* the job. Getting exactly-once *into* external
systems needs two-phase commit in each sink: Kafka transactions, which also need
read-committed consumers and add latency of one checkpoint interval. InfluxDB and an HTTP
webhook have no transactions at all.

## Decision

Every sink is at-least-once, and every record has a key that makes a replay harmless:

| Sink | Key | Effect of a replay |
|---|---|---|
| InfluxDB `stress_predictions` | (nurse id, window start) | point overwritten with the same value |
| Kafka `stress-alerts` | `alert_id` = nurse id : opened window start, plus status | notifier drops the duplicate |
| Webhook | same `alert_id` in the payload | receiver can de-duplicate |
| Kafka dead letters | none (diagnostic only) | a bad record may be listed twice |

The notifier commits its Kafka offset only after the webhook returned 2xx, and retries
without skipping, so an alert is delayed rather than lost when the webhook is down.

## Alternatives considered

- **Exactly-once Kafka sinks (transactions).** Adds a checkpoint interval of latency to
  every alert, and still does not cover InfluxDB or the webhook.
- **At-most-once alerts.** Simpler, but a webhook outage silently loses alerts.

## Consequences

- The checkpoint recovery test checks the *end state* (every window present exactly once,
  with the right event count), which is what idempotent at-least-once guarantees.
- A receiver that ignores `alert_id` may show a duplicate alert after a crash. This is
  documented in `docs/onboarding-a-new-site.md`.
