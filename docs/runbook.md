# Runbook

What to do when something breaks, written for whoever is on call at a site, not for the
person who built it. Each scenario: what you see, how to confirm, what to do, how to know it
is fixed. **Tested** means a script breaks the stack this way in CI on every push and
checks that the description below is what happens. Measured times are in the files those
scripts write; they are not copied here, so they cannot go stale.

| # | Scenario | Tested by |
|---|---|---|
| 1 | [TaskManager crashed](#1-taskmanager-crashed) | `scripts/checkpoint_recovery_test.py` → `reports/checkpoint_recovery.json` |
| 2 | [Prediction service down](#2-prediction-service-down) | `scripts/runbook_drills.py api-down` → `reports/runbook_drills.json` |
| 3 | [Kafka broker restarted or unreachable](#3-kafka-broker-restarted-or-unreachable) | `scripts/runbook_drills.py kafka-restart` → `reports/runbook_drills.json` |
| 4 | [Alerts are not reaching the ward](#4-alerts-are-not-reaching-the-ward) | `scripts/integration_test.py` (mock webhook rejects the first posts) |
| 5 | [Dead letters spike](#5-dead-letters-spike) | classification unit-tested (`EventValidatorTest`, `SensorRecordDeserializerTest`); procedure not drilled |
| 6 | [Wrong or changed model](#6-wrong-or-changed-model) | `scripts/model_lifecycle_test.py` (promotion, refused contract, rollback) → `reports/model_lifecycle.json` |
| 7 | [Latency or lag keeps growing](#7-latency-or-lag-keeps-growing) | `scripts/benchmark.py` (on demand) → `docs/benchmarks.md` |

Where to look (local or over the SSH tunnel from `deploy/README.md`):
Grafana http://localhost:3000 (dashboards *Pipeline health* and *Nurse stress*), Flink
http://localhost:8081, Kafka UI http://localhost:8080, Prometheus http://localhost:9090,
API http://localhost:8000/docs. Commands below run in the repository directory on the
host.

---

## 1. TaskManager crashed

**You see:** *Pipeline health* → "Job restarts" goes up; "Valid events / s" drops to 0 for
about half a minute; "Kafka consumer lag" rises, then drains.

**Confirm:**
```bash
docker compose ps taskmanager
curl -s localhost:8081/jobs/overview | python -m json.tool     # state RESTARTING, then RUNNING
```

**Do:** usually nothing. Docker restarts the container (`restart: unless-stopped`), Flink
restarts the job from the last completed checkpoint (fixed-delay strategy, 5 s), and the
replayed windows overwrite their own InfluxDB points. If the container keeps exiting, read
why before restarting it again:
```bash
docker compose logs --tail 200 taskmanager | grep -iE "exception|outofmemory|killed"
```
Out of memory: raise `taskmanager.memory.process.size` in `docker-compose.yml`
(`x-flink-properties`) or lower parallelism.

**Fixed when:** job `RUNNING`, Flink UI → job → Checkpoints shows "Latest Restore" with a
checkpoint id, consumer lag back near 0, new rows on *Nurse stress*.

**Tested:** the CI recovery test SIGKILLs the TaskManager mid-stream, keeps it down, and
checks every window's event count against ground truth rebuilt from Kafka (none missing,
none double-counted). See `docs/checkpoint-recovery.md`.

## 2. Prediction service down

**You see:** *Pipeline health* → "Dead letters by reason" shows `prediction_failed`;
*Nurse stress* stops getting new points; Flink stays `RUNNING` (no restarts).

**Confirm:**
```bash
curl -s localhost:8000/health                                  # connection refused or not "ok"
docker compose ps stress-prediction-service
docker compose logs --tail 100 stress-prediction-service
```

If the API is up but every call fails, check for 401/429 in its JSON access log:
```bash
docker compose logs --tail 200 stress-prediction-service | grep '"path": "/v1/predict"' | grep -v '"status": 200'
```
`"principal": "invalid-key"` or `"anonymous"` on Flink's calls means `PREDICTION_API_KEY`
(jobmanager) does not match an entry in `API_KEYS` (API); fix the env and restart both.
`429` means the Flink key has a limit: give it `:0` (unlimited) in `API_KEYS`.

**Do:** bring the service back; nothing needs to happen in Flink.
```bash
docker compose up -d stress-prediction-service
```
If it crash-loops at startup, the usual cause is the model directory (see 6).

**Know this:** windows that closed while the service was down were tried 3 times (`JobConfig.predictionAttempts`)
and then written to `stress-dlq` with reason `prediction_failed`.
They are **not** in InfluxDB, so there is a gap in those nurses' charts and no alert could
fire for those windows. Tell the ward which time range had no scoring.

**Fixed when:** `/health` says `ok` and *Nurse stress* has new points.

**Tested:** the drill stops the service, checks the job stays `RUNNING` with the same job
id, that `prediction_failed` dead letters appear for the outage, and that predictions
resume on their own after the service starts.

## 3. Kafka broker restarted or unreachable

**You see:** everything stops for a while: "Valid events / s" at 0, possibly "Job
restarts" goes up, the producer logs connection errors.

**Confirm:**
```bash
docker compose ps kafka zookeeper
docker compose logs --tail 50 kafka
docker compose logs --tail 20 csv-producer
```

**Do:** start the broker if it is down (`docker compose up -d kafka`). Then wait: the
producer reconnects and resends from its buffer, and the Flink job reconnects (or restarts
from its checkpoint, which also restores the Kafka offsets). Do not restart Flink by hand.
That would only add a second recovery.

**Fixed when:** the job is `RUNNING` and new predictions appear.

**Tested:** the drill restarts the broker and checks that the job is `RUNNING` again and
new predictions are written, with no manual step. The drill report records how long that
took and whether the job restarted.

## 4. Alerts are not reaching the ward

**You see:** Grafana alert rule "Alert webhook failing" fires; *Nurse stress* → "Alert
webhook" shows FAILING; the ward says they got nothing while "Open stress alerts" is above 0.

**Confirm:**
```bash
docker compose logs --tail 50 notifier                         # HTTP status from the webhook
curl -s localhost:9090/api/v1/query --data-urlencode 'query=stress_alert_webhook_failures_total'
```

**Do:** fix the receiving side (expired Slack webhook, firewall, wrong `WEBHOOK_URL`). The
notifier retries the same alert with backoff (up to 30 s apart) and never skips one. Alerts
wait in the `stress-alerts` topic (kept 7 days), so nothing is lost and nothing needs to
be replayed. To change the URL:
```bash
WEBHOOK_URL=https://hooks.example.org/... docker compose up -d notifier
```

**Know this:** once the webhook works, the backlog arrives at once, oldest first. Each
message carries `alert_id`, so a receiver that saw one before can drop the duplicate.

**Fixed when:** "Alert webhook" is OK and `stress_alert_notifications_total{status="open"}`
increases.

**Tested:** in CI the mock webhook rejects the first two posts; the test checks that the
alert still arrives, once, and that the notifier counted the failures.

## 5. Dead letters spike

**You see:** *Pipeline health* → "Dead letters by reason (per minute)" jumps.

**Confirm:** which reason, then look at a few records (Kafka UI → topic `stress-dlq`, or):
```bash
docker compose exec kafka kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic stress-dlq --max-messages 5 --from-beginning
```

| Reason | Usual cause | Do |
|---|---|---|
| `corrupt_avro` | A producer writing a different schema, or not Avro at all | Find the producer (`source_topic`, `partition`, `offset`); make it use `schemas/sensor_event.avsc` |
| `invalid_site` | New site id with capitals, spaces or `/` | Fix the device gateway config; site ids are `[a-z0-9_-]` (see `docs/onboarding-a-new-site.md`) |
| `invalid_id` | Nurse id empty or with unexpected characters | Same: ids are `[A-Za-z0-9_-]{1,32}` |
| `missing_field` / `out_of_range` | Sensor off the wrist, battery dying, a firmware change | If one nurse: check the device. If all: compare to the ranges in `EventValidator` before widening them |
| `bad_timestamp` | Gateway sends local time or another format | The format is `yyyy-MM-dd HH:mm:ss.SSS` in UTC |
| `late_event` | Gateway buffered data and sent it later than watermark + 10 s | Normal in small amounts; if constant, raise `ALLOWED_LATENESS_MS` |
| `prediction_failed` | See 2 and 6 | |
| `unknown_schema` | A producer writes with a schema id the registry does not have (another registry, or a schema registered by hand and deleted) | Check the id in `detail` with `curl localhost:8085/schemas/ids/<id>`; point the producer at this registry and register its schema with `register-schemas` |
| `schema_registry_unavailable` | The registry is down. Ids the job has already seen keep decoding; only new ids fail | `docker compose ps schema-registry`, `docker compose restart schema-registry`; then replay those dead letters (the `payload` is the original message) |

Dead letters keep the original bytes (`payload`), so fixed data can be replayed later.

**Repair what can be repaired** once the cause is fixed. This covers `late_event`,
`prediction_failed` and `schema_registry_unavailable`; bad data is counted, never replayed.
Each affected window is rebuilt from `stress-topic` and re-scored, and the run is safe to repeat:
```bash
python scripts/backfill.py --dry-run          # what would be written
python scripts/backfill.py                    # write; reports/backfill.json has the outcome
python scripts/backfill.py --since-ms <ms>    # only dead letters / late events since then
```

## 6. Wrong or changed model

**You see:** after a promotion, *Pipeline health* → "Predicted class share" jumps, or the
ward reports alerts that make no sense; or "Model reloads refused" is above 0. After a
restart with a model of another window size, every window goes to `stress-dlq` as
`prediction_failed` with `HTTP 422 ... model expects Ns windows`.

**Confirm:**
```bash
curl -s localhost:8000/v1/model | python -m json.tool          # window_seconds, model_version, alerting
docker compose logs --tail 50 stress-prediction-service
```

**Do:** roll back to the previous registry version; the API swaps it in within 5 s, with
no restart:
```bash
python scripts/promote_model.py --list                       # which version had the champion alias
python scripts/promote_model.py --alias champion --version <previous>
curl -s localhost:8000/v1/models | python -m json.tool       # champion, and the last reload events
```
If `/v1/models` shows `rejected_contract` for the new model, nothing changed: the old model
is still serving. The new one uses another window size or feature set, which the running
Flink job cannot send. To deploy it deliberately, restart the job and the API together:
```bash
docker compose restart stress-prediction-service jobmanager taskmanager
```
This starts a new job from the Kafka offsets committed at the last checkpoint, not from the
checkpoint itself. Windows that were open, and open-alert state, start over. Expect one
partial window per nurse, and an alert that was open to reopen if stress is still high.
The same restart applies a new model's alert rule: the job reads it at start.

Before promoting, run the new version as `challenger` for a shift and compare it on
*Pipeline health* (agreement, class shares, |ΔP(high)|).

**Fixed when:** `prediction_failed` stops and `/v1/model` shows the version you expect.

## 7. Latency or lag keeps growing

**You see:** *Pipeline health* → "p95 end-to-end latency" or "Kafka consumer lag" climbs
and does not come back down.

**Confirm:** which part is saturated. Flink UI → job → BackPressure (or
`flink_taskmanager_job_task_busyTimeMsPerSecond` in Prometheus), and CPU per container:
```bash
docker stats --no-stream
```

**Do:** `docs/benchmarks.md` has the measured limits of one machine and which part
saturated first. To scale the pipeline, raise parallelism **and** the input partitions
together (partitions cap source parallelism). On a fresh stack:
```bash
PARALLELISM=4 TASK_SLOTS=4 STRESS_TOPIC_PARTITIONS=4 docker compose up -d
```
An existing topic is not re-partitioned by `create-topics`; changing the partition count
of a live topic moves keys between partitions, so do it during a quiet period.

**Fixed when:** lag drains to near 0 and stays there.
