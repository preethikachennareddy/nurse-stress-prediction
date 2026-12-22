# 9. Flink on Kubernetes through the Flink Kubernetes Operator

Status: accepted (2026-12-22)

## Context

The pipeline runs in docker compose: a standalone application-mode JobManager and TaskManager,
restarted by Docker, with checkpoints on a shared volume. On a cluster, someone has to:

- start the job;
- replace lost pods;
- resume from the right checkpoint after a JobManager loss;
- stop with a savepoint before an upgrade.

## Decision

Run the job as a `FlinkDeployment` (application mode) managed by the
**Apache Flink Kubernetes Operator 1.10**, installed from Apache's Helm chart. The repo's chart
(`deploy/helm/nurse-stress`) owns everything else: Kafka, the Schema Registry, InfluxDB, the API
and the replay.

- **Native Kubernetes resource management.** The JobManager asks the API server for
  TaskManager pods, so a lost TaskManager is replaced without anything outside Flink.
- **Kubernetes HA** (`high-availability.type: kubernetes`). Leader election and checkpoint
  pointers live in ConfigMaps. A restarted JobManager resumes the same job from its latest
  checkpoint and does not start over.
- **`upgradeMode: savepoint`.** A changed image or config is applied as: savepoint, stop, start
  the new spec from the savepoint.
- **Same image, same settings.** The image and `flinkConfiguration` match compose's
  `FLINK_PROPERTIES`, and the environment matches the compose JobManager.
  `tests/test_helm_chart.py` keeps them in step.

CI installs the operator and the chart into kind. It then deletes the TaskManager pod and the
JobManager pod, and checks that the job continues: for the JobManager, from a restored
checkpoint with the same job id (`scripts/k8s_smoke_test.py`).

## Rejected

- **Plain Deployments for the JobManager and TaskManager** (the compose layout on Kubernetes).
  Recovery after a JobManager loss would need HA wired by hand. Upgrades with a savepoint would
  be a manual runbook, which the operator already automates and tests.
- **Session cluster plus `FlinkSessionJob`.** This is one job with its own resources. A session
  cluster shares a JobManager between jobs, which this repo doesn't need.
- **Kafka through Strimzi.** That would mean a second operator and its CRDs, for a single-broker
  demo. A managed Kafka or Strimzi is the right choice in production, and the chart only needs
  `kafka:9092` to resolve to it. That is a TODO, not done here.

## Cost

- The operator is another component to install and upgrade.
- Its admission webhook needs cert-manager. Without the webhook (as in CI), an invalid spec is
  rejected only when the operator reconciles it, not when it is applied.
- `file://` state on a ReadWriteOnce volume ties the job to one node. Multi-node clusters need
  object storage.
