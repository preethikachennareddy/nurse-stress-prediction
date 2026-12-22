# 0001. Flink for windowing, state and recovery

**Status:** accepted

## Context

Wearables send about 32 events per second per nurse. A prediction needs a 30 s window of
one nurse's events grouped by *sensor* time, not by arrival time: phones buffer, Wi-Fi
drops, and events arrive late or out of order. Alerts need per-nurse memory across
windows ("high for K windows in a row"). A crash must not lose or double-count a window,
because a missing window can hide a stress episode, and a double-counted one changes the
features the model sees.

## Decision

Use Apache Flink (1.19, DataStream API) between Kafka and the model:

- event-time tumbling windows with a bounded-out-of-orderness watermark, allowed lateness
  and a side output for events later than that;
- keyed state for per-nurse alerting, with event-time timers and TTL;
- exactly-once checkpoints of Kafka offsets and all state, with automatic restart;
- async I/O for the model call, so a slow request does not block the task thread.

## Alternatives considered

- **Kafka Streams.** It has good event-time support and needs no cluster. It is weaker on
  async external calls (blocking in a processor stalls the stream thread). Its state lives
  in changelog topics, so recovery replays state rather than restoring a snapshot.
- **Spark Structured Streaming.** Micro-batches add latency of the order of the trigger
  interval. There's no per-key timer model as direct as Flink's `KeyedProcessFunction`.
- **A plain consumer with in-memory windows** (the `dask-fallback/` service). Simple, but
  state is lost on crash and late data is not handled. It is kept only as a fallback demo.

## Consequences

- A JVM service next to Python model code. The feature code exists twice (Java in Flink,
  Python in training), so parity tests are mandatory (`FeatureParityTest`,
  `AlertParityTest` against shared fixtures in `tests/fixtures/`).
- Recovery is a tested claim, not a hope: `scripts/checkpoint_recovery_test.py` kills the
  TaskManager in CI and checks every window's event count (`docs/checkpoint-recovery.md`).
- Operating Flink is a skill a site team may not have. `docs/runbook.md` covers the
  failure modes we have seen.
