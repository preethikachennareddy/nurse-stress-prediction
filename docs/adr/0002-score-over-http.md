# 0002. Flink calls the model over HTTP instead of embedding it

**Status:** accepted

## Context

The model is trained in Python (LightGBM plus a calibrator) and changes more often than
the streaming job. Flink needs a prediction for every closed window.

## Decision

Flink calls `POST /v1/predict` on a FastAPI service with async I/O (bounded in-flight
requests, timeout, retries with backoff; failures go to the dead-letter topic, and the job
never fails because of the model). The service loads `ml_model/artifacts/` and applies the
exact calibration exported at training time. Flink reads the window size and the alert
rule from `GET /v1/model` at startup, so the two cannot silently disagree.

## Alternatives considered

- **Embed the model in Flink** (LightGBM's Java bindings, or ONNX). No network hop. But
  there would be a second implementation of preprocessing and calibration to keep equal.
  A model change would also mean a job redeploy and a restore from savepoint.
- **Batch scoring from InfluxDB.** Simple, but no per-window latency guarantee and no
  alerting in the stream.

## Consequences

- One network round trip per window. At the loads benchmarked so far the API is not the
  bottleneck (see `docs/benchmarks.md` for the measured numbers and what is).
- The model can be swapped or scaled without touching the job, and the API is also the
  read path for clients (`GET /nurses/...`).
- The contract is held on both sides: the job takes its window size from the model at
  startup (falling back to config only if the API is unreachable), and the API rejects a
  window of any other size with 422, which lands in the dead-letter topic.
