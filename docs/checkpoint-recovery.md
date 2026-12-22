# Checkpoint recovery: how it is tested

**Claim:** if a Flink TaskManager dies mid-stream, the job recovers on its own and every
window ends up with exactly the events it should have: none lost, none counted twice.

**Test:** `scripts/checkpoint_recovery_test.py`, run in CI on every push (job
*End-to-end*), and locally with:

```bash
LATE_RATE=0 MALFORMED_RATE=0.01 docker compose up -d --build
python scripts/checkpoint_recovery_test.py      # needs: pip install -r data/requirements.txt
```

The result is written to `reports/checkpoint_recovery.json`, with a `source` field naming the
CI run and commit it came from. CI uploads it as the `e2e-reports` artifact; the
committed copy feeds the recovery line in the README (`scripts/update_readme_results.py`).

## What the job does to survive a crash

| Mechanism | Where |
|---|---|
| Exactly-once checkpoints every 10 s (Kafka offsets + window state in one snapshot) | `StressPredictorJob.java` |
| Checkpoints written to a volume shared by JobManager and TaskManager, retained on cancel | `state.checkpoints.dir` in `docker-compose.yml` |
| Automatic restart (fixed delay 5 s) | `restart-strategy.*` in `docker-compose.yml` |
| Sink flushes its buffer before each checkpoint completes (at-least-once) | `InfluxSink.snapshotState` |
| Each InfluxDB point is keyed by (nurse id, window start), so a replayed window overwrites itself instead of duplicating | `InfluxLineProtocol` |
| Kafka offsets also committed on checkpoint, so a recreated cluster resumes instead of starting over | `KafkaSource` config |

At-least-once delivery into an idempotent sink gives the same end state as exactly-once.

## Procedure

1. Wait until the job is `RUNNING` and has at least 2 completed checkpoints (Flink REST
   `/jobs/<id>/checkpoints`).
2. `docker compose kill taskmanager`. This sends SIGKILL, so there's no graceful shutdown,
   and in-memory window state and un-flushed sink buffers are lost. The producer keeps
   writing to Kafka the whole time.
3. Wait 20 s, then `docker compose start taskmanager`.
4. Assert the job is `RUNNING` again **and** that the REST API reports
   `latest.restored` (the checkpoint ID it restored from). This shows recovery came from a
   checkpoint and not from a fresh start.
5. Let it run 30 s, stop the producer so the input is finite, and wait until the output
   stops changing.
6. **Ground truth from Kafka, not from Flink:** read every message in `stress-topic`, apply
   the same validation rules as the job (`EventValidator.java`), and count valid events
   per (nurse, window). Events that went to `stress-late-events` are excluded.
7. Compare with `n_events` of every window written to InfluxDB. Only windows the watermark
   has definitely passed are compared; the last open window can't have fired yet.

**Pass criteria:** zero missing windows, zero count mismatches, zero unexpected windows.
A window the job dead-lettered on purpose (`prediction_failed` in `stress-dlq`, e.g. during the
runbook drill that stops the prediction API, which CI runs just before this test) is counted as
`dead_lettered_windows`, not as missing: it is accounted for, with its original payload.

## Why exact counts are a strong check

| Failure | What the counts would show |
|---|---|
| Restarted from the right offsets but window state lost | counts too **low** for windows open during the crash |
| Re-read events without restoring matching state (e.g. from earliest offset) | counts too **high** |
| Sink buffer lost and not replayed | **missing** windows |
| Duplicate writes on replay | impossible to hide: the point key would differ, giving **unexpected** windows |

## Things worth knowing (interview notes)

- The watermark trails the highest event time by 5 s (`OUT_OF_ORDERNESS_MS`). Windows
  stay open another 10 s (`ALLOWED_LATENESS_MS`) and re-fire with corrected counts if a
  late event arrives. Anything later goes to `stress-late-events`. The test runs with
  `LATE_RATE=0` so the ground truth is simple, but it subtracts late events anyway.
- Recovery time is mostly the heartbeat timeout (20 s, lowered from the 50 s default) plus
  the 5 s restart delay. The JSON result records `kill_to_restored_seconds`.
- This covers TaskManager loss. Losing the JobManager in application mode without HA
  restarts the job from the offsets committed to Kafka, but without the window state from
  the checkpoint. Windows that were open at the time are undercounted (their earlier
  events were consumed before the committed offset). Closed windows are unaffected.
  Production would add ZooKeeper or Kubernetes HA so the JobManager also restores from the
  checkpoint.
