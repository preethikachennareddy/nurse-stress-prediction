# Architecture decision records

Short records of decisions that shape the system: the context at the time, what was
chosen, what was rejected and what it costs. A decision is changed by a new ADR that
supersedes the old one, not by editing it.

| # | Decision | Status |
|---|---|---|
| [0001](0001-flink-for-stream-processing.md) | Flink for windowing, state and recovery | Accepted |
| [0002](0002-score-over-http.md) | Flink calls the model over HTTP instead of embedding it | Accepted |
| [0003](0003-evaluate-on-held-out-nurses.md) | Every model result is on nurses the model never saw | Accepted |
| [0004](0004-running-sum-features-lightgbm.md) | Serve LightGBM on running-sum window features, not the CNN | Accepted |
| [0005](0005-at-least-once-idempotent-sinks.md) | At-least-once delivery into idempotent sinks | Accepted |
| [0006](0006-model-registry-and-hot-reload.md) | MLflow registry, file hand-off to serving, hot reload with a fixed contract | Accepted |
| [0007](0007-schema-registry-backward.md) | Schema Registry with BACKWARD compatibility; the deserializer never throws | Accepted |
| [0008](0008-backfill-from-source.md) | Backfill by recomputing affected windows from the source topic, idempotently | Accepted |
| [0009](0009-flink-kubernetes-operator.md) | Flink on Kubernetes as a FlinkDeployment run by the Flink Kubernetes Operator, with Kubernetes HA | Accepted |
