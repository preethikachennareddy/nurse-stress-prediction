# 8. Backfill by recomputing windows from the source topic

Status: accepted (2026-12-22)

## Context

Three things leave a stored window wrong or missing:

- **Late events.** An event that arrives after the watermark plus the 10 s allowed lateness goes to
  `stress-late-events`, and the stored window never includes it.
- **Failed predictions.** If the API is down or refuses, the window goes to `stress-dlq` as
  `prediction_failed`, and no point is written ([runbook 2](../runbook.md)).
- **Registry outages.** With the registry down, an event goes to the DLQ as
  `schema_registry_unavailable` ([ADR 7](0007-schema-registry-backward.md)).

These need to be repaired once the cause is fixed, and the repair must be safe to run twice:
an operator re-runs it after a timeout, or CI runs it as a test.

## Decision

`scripts/backfill.py` (`make backfill`) works in four steps:

1. Collect the affected (site, nurse, window start) keys from the late-event topic and the DLQ.
2. **Rebuild each affected window from `stress-topic`**, which holds every event, on time or late:
   - events are decoded and validated by the same rules as the Flink job;
   - each (partition, offset) counts once.
3. Compute the features with the Python reference implementation that the Flink aggregator
   is parity-tested against.
4. Score with `/v1/predict` and write the point under the same identity Flink uses
   (measurement, `id` and `site` tags, window start). InfluxDB replaces the stored point and
   does not add a second one.

A point that already holds every event and was scored by the same model is skipped. The same
Kafka contents therefore give the same result, and a second run writes nothing.

## Rejected

- **Merging the late events into the stored point.** The point stores means and standard
  deviations, not the running sums the features come from. Merging would need state that the
  sink does not keep, and it is easy to double-count events.
- **Replaying the topic through a second Flink job.** That would re-run windowing, alerts and
  sinks for the whole range to fix a few windows, and it needs its own cluster and checkpoints.
  It is the better tool for a model change over months of data, which is not this case.
- **Re-alerting.** An alert for a window in the past cannot be acted on. Backfilled windows
  change the history and the dashboards, not the alert stream.

## Cost

The backfill reads every retained record of the affected nurses. Records are keyed by nurse
id, so the other nurses are skipped without being decoded. Kafka retention limits what can be
repaired: a window whose events have aged out is reported as `no_events_in_retention`.
Dead letters with bad data (`corrupt_avro`, `out_of_range`, and so on) are counted, never
replayed.
