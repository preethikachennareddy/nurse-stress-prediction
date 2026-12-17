# Nurse Stress Prediction: real-time streaming ML pipeline

[![CI](https://github.com/preethikachennareddy/nurse-stress-prediction/actions/workflows/ci.yml/badge.svg)](https://github.com/preethikachennareddy/nurse-stress-prediction/actions/workflows/ci.yml)
[![Kafka](https://img.shields.io/badge/Apache%20Kafka-7.6-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org)
[![Flink](https://img.shields.io/badge/Apache%20Flink-1.19-E6526F?logo=apacheflink&logoColor=white)](https://flink.apache.org)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com)
[![PyTorch](https://img.shields.io/badge/PyTorch-1D--CNN-EE4C2C?logo=pytorch&logoColor=white)](https://pytorch.org)
[![LightGBM](https://img.shields.io/badge/LightGBM-served%20model-2E86AB)](https://lightgbm.readthedocs.io)

Wearable data from nurses on shift (Empatica E4: electrodermal activity, heart rate, skin
temperature, accelerometer) is streamed through **Kafka**. A **Flink** job validates it,
builds event-time windows per nurse and scores each window with a **LightGBM** model behind
a **FastAPI** service. Results go to **InfluxDB**. **Prometheus + Grafana** monitor both
the pipeline (throughput, consumer lag, p95 latency, checkpoints, dead letters) and the
model (prediction mix, drift).

### [Live demo (Streamlit, simulated data)](https://nurse-stress-prediction-preethika.streamlit.app)

## Highlights

- **Honest evaluation.** Models are scored on nurses they never saw (leave-one-nurse-out
  CV). The original random row split leaked near-duplicate 32 Hz samples between train
  and test; the report shows by how much. → [`reports/model_report.md`](reports/model_report.md)
- **Deep learning baseline.** A 1D-CNN in PyTorch on raw signal windows, compared with
  LightGBM and Random Forest on the same held-out nurses.
- **Train/serve parity.** The 16 window features are computed by the same running sums in
  Python (training) and Java (Flink). Both are tested against one shared fixture, and the
  API rejects windows of the wrong size (HTTP 422).
- **Fault tolerance, proven by a test.** CI kills the Flink TaskManager mid-stream, waits
  for recovery from a checkpoint, then rebuilds ground truth straight from Kafka and checks
  every window's event count exactly. → [`docs/checkpoint-recovery.md`](docs/checkpoint-recovery.md)
- **Bad data never crashes the job.** Corrupt Avro, missing fields, out-of-range values,
  bad timestamps and failed predictions go to a dead-letter topic with the reason and the
  original bytes. Late events go to their own topic instead of being silently dropped.
- **One command.** `docker compose up --build -d` builds and starts everything, including
  the Flink job and pre-provisioned Grafana dashboards.

## Architecture

```mermaid
flowchart LR
  P[Replay producer<br/>32 Hz, real-time] -->|Avro| K[(Kafka<br/>stress-topic)]
  K --> F
  subgraph F[Flink job]
    direction LR
    V[Decode + validate] --> W[Event-time windows<br/>per nurse] --> S[Async scoring]
  end
  S <-->|POST /v1/predict| A[FastAPI<br/>LightGBM]
  S --> I[(InfluxDB)]
  V -->|invalid| D[(stress-dlq)]
  W -->|late| L[(stress-late-events)]
  S -->|failed| D
  I --> A
  I --> G[Grafana]
  F -->|metrics| PR[Prometheus] --> G
  A -->|metrics + drift PSI| PR
```

| Component | What it does |
|---|---|
| `data/producer.py` | Replays recorded E4 data at real-time speed, keeping the original 32 Hz spacing. Can inject malformed and late events, and fan out to N virtual nurses for load tests. |
| `schemas/sensor_event.avsc` | The one Avro schema, used by the producer, the Flink job and the Dask fallback. |
| `flink-stress-data-processor/` | Flink 1.19 job: never-throwing Avro deserializer + validation, bounded-out-of-orderness watermarks, tumbling event-time windows with allowed lateness, async I/O to the model API with retries, batched InfluxDB sink, Kafka dead-letter sink, custom metrics. |
| `api/` | FastAPI: `POST /v1/predict`, `GET /nurses/{id}/stress`, `GET /nurses`, `GET /v1/model`, `/metrics`; background drift monitor (PSI). |
| `ml_model/stress_ml/` | Data loading, shared feature definition, nurse-level CV, LightGBM / Random Forest / 1D-CNN, permutation + SHAP importance, export, report. |
| `infra/` | Prometheus scrape config; Grafana datasources and dashboards (generated from `infra/grafana/build_dashboards.py`). |
| `dask-fallback/` | Optional batch processor that uses the same features and API (`--profile fallback`). |

## Quick start

Requirements: Docker with Compose v2, about 6 GB of free RAM.

```bash
git clone https://github.com/preethikachennareddy/nurse-stress-prediction.git
cd nurse-stress-prediction
docker compose up --build -d
```

| Open | For |
|---|---|
| http://localhost:3000 | Grafana, with **Pipeline health** and **Nurse stress** dashboards pre-loaded |
| http://localhost:8000/docs | API (try `GET /nurses/6D/stress`) |
| http://localhost:8081 | Flink UI: job graph, watermarks, checkpoints |
| http://localhost:8080 | Kafka UI: `stress-topic`, `stress-dlq`, `stress-late-events` |
| http://localhost:9090 | Prometheus |

The first predictions appear about one window length (30 s by default) plus 5 s after the
job starts.

Useful knobs (set before `docker compose up`):

| Variable | Default | Effect |
|---|---|---|
| `REPLAY_SPEED` | `1.0` | Replay faster than real time (event-time spacing is preserved) |
| `LOAD_MULTIPLIER` | `1` | Fan out to N virtual nurses to load-test throughput |
| `MALFORMED_RATE` | `0.001` | Share of deliberately broken messages (dead-letter demo) |
| `LATE_RATE` | `0.0005` | Share of events held back 60 s (late-data demo) |
| `CHECKPOINT_INTERVAL_MS` | `10000` | Flink checkpoint interval |

## Model

Dataset: Hosseini et al., *A multimodal sensor dataset for continuous stress detection of
nurses in a hospital* (Scientific Data, 2022), via Kaggle [`priyankraval/nurse-stress-prediction-wearable-sensors`](https://www.kaggle.com/datasets/priyankraval/nurse-stress-prediction-wearable-sensors):
about 11.5M samples from 15 nurses, labelled no / moderate / high stress.

Features per window and per signal (EDA, HR, skin temperature, accelerometer magnitude):
mean, standard deviation, min and max. That makes 16 features, all computable incrementally
in Flink.

Full results, figures and per-nurse scores: **[`reports/model_report.md`](reports/model_report.md)**.

Reproduce (the dataset is too big for the repo; the CNN's cross-validation takes most of the time):

```bash
cd ml_model
pip install -r requirements.txt
python -m stress_ml.train --data /path/to/merged_data.csv   # or omit --data to download via kagglehub
docker compose up --build -d                                # serves the new model
```

This writes `ml_model/artifacts/` (LightGBM model in text format and `metadata.json` with
the feature contract, window size, CV metrics and drift reference) and `reports/`.

## Testing

| Layer | What | Command |
|---|---|---|
| Python unit | Feature contract, API endpoints and validation, drift/PSI, producer encoding, training pipeline smoke test | `pytest tests` |
| Java unit | Validation rules, Avro decoding of bad messages, InfluxDB line format, **feature parity with Python** | `cd flink-stress-data-processor && mvn verify` |
| Flink mini-cluster | Whole processing graph on a local Flink: windowing, late side output, dead letters, failed predictions via a stub HTTP server | (part of `mvn verify`) |
| End-to-end | Full stack in Docker: every hop from producer to API, DLQ, Prometheus, Grafana | `python scripts/integration_test.py` |
| Fault tolerance | Kill TaskManager mid-stream, verify exact per-window counts against Kafka | `python scripts/checkpoint_recovery_test.py` |

All of these run in GitHub Actions on every push ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)).

## Design notes

- **Event time, not arrival time.** Each event carries its sensor timestamp. The watermark
  trails the newest event by 5 s. A window fires when the watermark passes its end, and
  re-fires with corrected features for events up to 10 s later. The InfluxDB point is
  overwritten because it is keyed by window start. Later events go to `stress-late-events`
  and are counted in Grafana.
- **Why LightGBM is served and the CNN is not.** The served model has to work on what
  Flink can compute in O(1) state per window: running sums. The CNN needs the raw window
  buffered in state and was used as an offline comparison.
- **Drift.** The API compares the last 30 minutes of predictions and key features with the
  training distribution stored in `metadata.json` (Population Stability Index, alert line
  at 0.2), and Flink counts predictions per class. Both are charted in Grafana.
- **Old setup, for comparison.** The previous version scored single raw samples with a
  model evaluated on a random row split, used processing-time fallbacks for bad timestamps,
  had a prediction service that could not find its model inside Docker, and needed a
  manual jar upload. The git history has it.

## Repository layout

```
api/                         FastAPI service (+ drift monitor)
data/                        replay producer, topic setup, recorded data for 2 nurses
docs/checkpoint-recovery.md  how fault tolerance is tested
flink-stress-data-processor/ Flink job (Java 17, Maven)
infra/                       Prometheus + Grafana provisioning, dashboards as code
ml_model/stress_ml/          training, evaluation, CNN, report
ml_model/artifacts/          served model (model.txt + metadata.json)
reports/                     model report, figures, recovery test result
schemas/                     Avro schema (single source of truth)
scripts/                     end-to-end and recovery tests
tests/                       Python tests and the shared feature-parity fixture
dask-fallback/               optional Dask batch processor
streamlit_dashboard.py       standalone demo (simulated data)
```
