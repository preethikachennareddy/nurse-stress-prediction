# 6. MLflow registry, file hand-off to serving, hot reload with a fixed contract

Status: accepted (2026-12-22)

## Context

A new model has to reach the API without a deploy, be compared with the current one on
live traffic first, and be rolled back in seconds. Two constraints come from the rest of
the system:

- The Flink job reads the window size and the alert rule from `/v1/model` once, at start
  ([ADR 2](0002-score-over-http.md)). A model with another window size would make the API
  reject every window.
- There are no labels online. A challenger can only be compared with the champion on
  agreement and score distributions. Its quality comes from the held-out-nurse evaluation
  done at training time ([ADR 3](0003-evaluate-on-held-out-nurses.md)).

## Decision

- **MLflow is the system of record** for runs and versions. Training (`--mlflow`) logs every
  held-out metric and registers the exported `model.txt` + `metadata.json` as plain files,
  not as an MLflow model flavor. Aliases `champion` and `challenger` say what should be served.
- **Serving reads files, not MLflow.** `scripts/promote_model.py` sets the alias and copies
  the version into `models/<alias>/` with a rename, so the swap is atomic. The API polls that
  directory and swaps the model by assigning one reference. The API image needs no MLflow
  client and keeps working if the tracking server is down.
- **The serving contract is fixed at process start**: window size, feature names and order,
  classes. A model that changes it is refused with a reason (`rejected_contract`), the
  current model keeps serving, and changing the contract is a deliberate restart of the job
  and the API.
- **The challenger runs in shadow** in the same request: it scores the same features, only
  the champion's answer is returned, and agreement, class shares and |ΔP(high)| are
  exported. It adds one more LightGBM call (about 1–3 ms, `docs/benchmarks.md`) per
  window while a challenger is installed.

## Consequences

- Promotion and rollback take seconds and need no restart (`reports/model_lifecycle.json`).
  CI tests this against the running stack, including the refusal.
- A new alert rule in a promoted model does not apply until the job restarts. The API logs
  this when it happens. The runbook (scenario 6) says what to do.
- Shadow scoring doubles model CPU while a challenger is installed. At the measured load the
  API used under 3% of a core, so this is acceptable; at much higher load the challenger
  could score a sample of windows instead.
- The default store is SQLite on the training machine. For a team, point `MLFLOW_TRACKING_URI`
  at a shared tracking server. Nothing in serving changes.

## Alternatives considered

- **Serve with `mlflow models serve` or load from the registry in the API.** This couples
  serving to MLflow's availability and to its model flavors, and it would need a new image.
- **Bake each model into the image and redeploy.** This is what the project did before. It is
  simple, but a rollback is a rebuild, and there is no way to shadow a candidate.
- **A/B split of live traffic.** Without online labels there is nothing to measure per
  arm. It would also put an unevaluated model in front of nurses.
