"""The Helm chart (deploy/helm/nurse-stress) against the compose stack it mirrors: same topics,
sites, Flink settings and environment. Rendering checks run when helm is installed (CI)."""
import json
import os
import re
import shutil
import subprocess

import pytest
import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CHART = os.path.join(ROOT, "deploy", "helm", "nurse-stress")
VALUES = yaml.safe_load(open(os.path.join(CHART, "values.yaml"), encoding="utf-8"))
COMPOSE = yaml.safe_load(open(os.path.join(ROOT, "docker-compose.yml"), encoding="utf-8"))
HELM = shutil.which("helm")


def template(name):
    return open(os.path.join(CHART, "templates", name), encoding="utf-8").read()


def env_names(service):
    return set(COMPOSE["services"][service].get("environment", {}))


def test_topics_match_create_topic_script():
    script = open(os.path.join(ROOT, "data", "create_topic.sh"), encoding="utf-8").read()
    want = []
    for m in re.finditer(r'^create\s+(\S+)\s+"?(\S+?)"?\s+(\d+)', script, re.M):
        parts = m.group(2)
        default = re.match(r"\$\{\w+:-(\d+)\}", parts)
        want.append({"name": m.group(1), "partitions": int(default.group(1) if default else parts),
                     "retentionMs": int(m.group(3))})
    assert want and VALUES["kafka"]["topics"] == want


def test_default_sites_are_config_sites_json():
    with open(os.path.join(ROOT, "config", "sites.json"), encoding="utf-8") as fh:
        assert VALUES["sites"] == json.load(fh)["sites"]


def test_flink_settings_match_compose():
    props = dict(line.split(": ", 1) for line in COMPOSE["x-flink-properties"].strip().splitlines())
    flink = template("flink.yaml")
    # Different by design on Kubernetes: addresses, sizes (resources) and the state directory.
    skip = {"jobmanager.rpc.address", "taskmanager.numberOfTaskSlots", "parallelism.default",
            "jobmanager.memory.process.size", "taskmanager.memory.process.size", "state.checkpoints.dir"}
    for k, v in props.items():
        if k in skip:
            continue
        assert re.search(rf"^\s+{re.escape(k)}: \"?{re.escape(v)}\"?$", flink, re.M), f"{k}: {v} not in flink.yaml"


@pytest.mark.parametrize("service,tpl,ignore", [
    ("jobmanager", "flink.yaml", {"FLINK_PROPERTIES"}),
    ("stress-prediction-service", "api.yaml", set()),
    ("csv-producer", "producer.yaml", {"LOAD_MULTIPLIER"}),
    ("schema-registry", "schema-registry.yaml", set()),
])
def test_every_compose_env_var_is_set_in_the_chart(service, tpl, ignore):
    text = template(tpl)
    missing = {n for n in env_names(service) - ignore if f"name: {n}" not in text}
    assert not missing, f"{tpl} does not set {sorted(missing)} (set in compose {service})"


@pytest.mark.skipif(not HELM, reason="helm not installed")
def test_chart_renders_for_kind_with_the_ci_sites_file():
    out = subprocess.run([HELM, "template", "t", CHART, "--kube-version", "1.31.0",
                          "-f", os.path.join(CHART, "values-kind.yaml"),
                          "--set-file", f"sitesJson={os.path.join(ROOT, 'config', 'sites.ci.json')}"],
                         capture_output=True, text=True, check=True).stdout
    docs = {(d["kind"], d["metadata"]["name"]): d for d in yaml.safe_load_all(out) if d}
    sites = json.loads(docs[("ConfigMap", "stress-sites")]["data"]["sites.json"])
    with open(os.path.join(ROOT, "config", "sites.ci.json"), encoding="utf-8") as fh:
        assert sites == json.load(fh)
    # Helm reads YAML numbers as float64: 86400000 would render as 8.64e+07, which Kafka refuses.
    script = docs[("Job", "create-topics-1")]["spec"]["template"]["spec"]["containers"][0]["command"][2]
    assert "retention.ms=86400000\n" in script
    assert not re.search(r"\d\.?\d*e\+\d", out), "a number rendered in float notation"
    fd = docs[("FlinkDeployment", "stress-job")]["spec"]
    assert fd["job"]["entryClass"] == "com.nurse.stress.prediction.StressPredictorJob"
    assert fd["flinkConfiguration"]["high-availability.type"] == "kubernetes"
    assert fd["imagePullPolicy"] == "Never"


@pytest.mark.skipif(not HELM, reason="helm not installed")
def test_chart_refuses_to_install_without_api_keys():
    r = subprocess.run([HELM, "template", "t", CHART, "--kube-version", "1.31.0"], capture_output=True, text=True)
    assert r.returncode != 0 and "set api.keys" in r.stderr
