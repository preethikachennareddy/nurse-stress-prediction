# Kubernetes

The Helm chart [`deploy/helm/nurse-stress`](../deploy/helm/nurse-stress) runs the data path on
Kubernetes:

- Kafka (KRaft, one broker), with the four topics;
- the Schema Registry and the job that registers v1..v3;
- InfluxDB;
- the prediction API;
- the CSV replay;
- the Flink job, as a `FlinkDeployment` that the
  [Apache Flink Kubernetes Operator](https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-release-1.10/)
  runs. [ADR 9](adr/0009-flink-kubernetes-operator.md) explains why.

CI installs it into a kind cluster on every push (job **kubernetes**), and
`scripts/k8s_smoke_test.py` then checks it. `docker compose up --build -d` is still the one-command local
stack; the chart is for running the same pipeline on a cluster.

## Run it locally (kind)

```bash
docker compose build stress-prediction-service jobmanager csv-producer
```
```bash
deploy/kind/up.sh
```
```bash
python scripts/k8s_smoke_test.py
```
```bash
kind delete cluster --name nurse-stress
```

`make k8s-up` and `make k8s-test` do the same. `up.sh` does the following:

1. Creates the cluster (kindest/node v1.31.4).
2. Loads every image from your local Docker into the node, so nothing is pulled inside the cluster.
3. Installs the operator 1.10.0 from archive.apache.org, watching only the `nurse-stress` namespace, with its admission webhook off so that cert-manager isn't needed.
4. Installs the chart with [`values-kind.yaml`](../deploy/helm/nurse-stress/values-kind.yaml) and `config/sites.ci.json`.

It needs docker, kind, kubectl and Helm 3.

```bash
kubectl -n nurse-stress get flinkdeployment stress-job        # JOB STATUS RUNNING, LIFECYCLE STABLE
```
```bash
kubectl -n nurse-stress port-forward svc/stress-job-rest 8081:8081   # Flink UI
```
```bash
kubectl -n nurse-stress port-forward svc/stress-api 8000:5000        # API (X-API-Key: ci-ops-key)
```

## What the smoke test checks

1. The operator reports the `FlinkDeployment` **STABLE** with the job **RUNNING**.
2. `/health` is open. `/v1/model` refuses requests without a key, because the chart installs with anonymous reads off.
3. Windows from both sites reach InfluxDB, scored by the model version the API serves. The job completes checkpoints, and malformed replay events reach `stress-dlq`.
4. **The TaskManager pod is deleted.** Flink asks Kubernetes for a new one, the job runs again, and new windows are written.
5. **The JobManager pod is deleted.** With Kubernetes HA, the new JobManager resumes **the same job id from its latest checkpoint**: the test requires a restored checkpoint. Windows keep coming.

Results go to `reports/k8s_smoke.json`, and the README results block cites them.

## Installing on a real cluster

```bash
helm install flink-kubernetes-operator \
  https://archive.apache.org/dist/flink/flink-kubernetes-operator-1.10.0/flink-kubernetes-operator-1.10.0-helm.tgz \
  -n flink-operator --create-namespace --set "watchNamespaces={nurse-stress}"
```
```bash
helm install nurse-stress deploy/helm/nurse-stress -n nurse-stress \
  --set-string api.keys="flink:$(openssl rand -hex 16):0,ops:$(openssl rand -hex 16)" \
  --set-string api.flinkKey=<the flink key above> \
  --set images.api=<registry>/nurse-stress-api:<tag> --set images.flink=<registry>/nurse-stress-flink:<tag> \
  --set images.producer=<registry>/nurse-stress-producer:<tag> \
  --set flink.storage.pvc=false --set flink.stateDir=s3://<bucket>/nurse-stress
```

The chart refuses to render without API keys. Other things to set for a real cluster:

- **State.** `file://` on a ReadWriteOnce volume works on one node only. With several nodes, use
  object storage, and add the `flink-s3-fs-presto` plugin to the Flink image
  (`ENABLE_BUILT_IN_PLUGINS`).
- **Upgrades.** `upgradeMode: savepoint`: `helm upgrade` with a new Flink image stops the job
  with a savepoint and starts the new image from it.
- **Webhook.** Install cert-manager and keep the operator's webhook on, so that invalid
  `FlinkDeployment`s are rejected when they are applied.

Not covered yet, still compose-only:

- Grafana, Prometheus and the Kafka exporter (the Flink pods expose metrics on port 9249);
- the alert notifier;
- the Dask fallback.

None of these is on the scoring path.
