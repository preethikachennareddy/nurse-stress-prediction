"""
Load test: run the whole stack at several loads and Flink parallelisms, and
record what each part achieved.

    python scripts/benchmark.py                          # default matrix, label "baseline"
    python scripts/benchmark.py --label after-batching   # adds a second run to the same files
    python scripts/benchmark.py --configs 1x2,100x2 --measure 60

Each config ("<LOAD_MULTIPLIER>x<PARALLELISM>") gets a clean stack
(`docker compose down -v`, then up), REPLAY_SPEED=1, no injected bad or late
data, a warm-up, then a measurement window. Rates are counter deltas over
the window; lag, busy time and CPU are sampled every --sample seconds.

Measured per config:
    offered_events_per_s     nominal input: 2 recordings x 32 Hz x LOAD_MULTIPLIER
    kafka_events_per_s       what the producer actually wrote (topic offsets)
    flink_events_per_s       events that passed validation in Flink
    windows_per_s            predictions written to InfluxDB
    e2e_latency_p50/p95_ms   per window, newest event's Kafka time -> InfluxDB sink
    lag_records_max          Flink's own consumer lag (records_lag_max), max over samples
    busy_ms_per_s            per Flink task (chain), max over subtasks, mean over samples
    backpressured_ms_per_s   same, for time spent back-pressured
    cpu_percent              per container, mean over samples (100 = one core)

Writes reports/benchmark.json (all labels kept) and docs/benchmarks.md plus
docs/figures/benchmark.svg (regenerated from the JSON with --report-only).
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import latency  # noqa: E402

from common import API, get_json, influx, log, prom, run_source, running_job, wait_for  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OP = "flink_taskmanager_job_task_operator_"
TASK = "flink_taskmanager_job_task_"
NOMINAL_EVENTS_PER_S = 2 * 32  # two recordings at 32 Hz
DEFAULT_CONFIGS = "1x2,10x2,50x2,100x2,100x1,100x4"


def sh(*args, env=None, check=True, capture=False):
    return subprocess.run(list(args), env=env, check=check, text=True,
                          stdout=subprocess.PIPE if capture else None, stderr=subprocess.STDOUT if capture else None)


def machine() -> dict:
    info = {"platform": platform.platform(), "cpus": os.cpu_count(), "source": run_source()}
    try:
        with open("/proc/meminfo") as f:
            info["mem_gb"] = round(int(f.readline().split()[1]) / 1024 / 1024, 1)
        with open("/proc/cpuinfo") as f:
            info["cpu_model"] = next((ln.split(":", 1)[1].strip() for ln in f if ln.startswith("model name")), None)
    except OSError:
        pass
    return info


COUNTERS = {
    "kafka": 'kafka_topic_partition_current_offset{topic="stress-topic"}',
    "flink": f"{OP}stressEventsValid",
    "windows": f"{OP}stressPredictionsWritten",
    "api_requests": "stress_predict_latency_seconds_count",
    "api_seconds": "stress_predict_latency_seconds_sum",
}


def increases(seconds: int) -> dict:
    """Counter increase over the last `seconds`, per series, summed. increase() handles
    series that appear mid-window (a new subtask) and restarts; plain before/after sums
    of the raw values do not."""
    return {k: prom(f"sum(increase({v}[{seconds}s]))") or 0.0 for k, v in COUNTERS.items()}


def by_task(metric: str) -> dict:
    """{task chain name: max over subtasks}"""
    import urllib.parse

    from common import PROMETHEUS
    res = get_json(f"{PROMETHEUS}/api/v1/query?" + urllib.parse.urlencode({"query": f"{TASK}{metric}"}))
    out: dict = {}
    for r in res["data"]["result"]:
        name = r["metric"].get("task_name", "?").replace("_", " ").strip()
        try:
            v = float(r["value"][1])
        except ValueError:
            continue
        if v == v:  # not NaN
            out[name] = max(out.get(name, 0.0), v)
    return out


def docker_cpu() -> dict:
    r = sh("docker", "stats", "--no-stream", "--format", "{{json .}}", capture=True, check=False)
    out = {}
    for line in r.stdout.splitlines():
        try:
            d = json.loads(line)
        except ValueError:
            continue
        name = d["Name"].replace("nurse-stress-prediction-", "").rsplit("-", 1)[0]
        out[name] = float(d["CPUPerc"].rstrip("%") or 0)
    return out


def run_config(mult: int, par: int, args) -> dict:
    env = {**os.environ, "LOAD_MULTIPLIER": str(mult), "PARALLELISM": str(par), "TASK_SLOTS": str(max(2, par)),
           "STRESS_TOPIC_PARTITIONS": str(max(2, par)), "REPLAY_SPEED": "1", "MALFORMED_RATE": "0",
           "LATE_RATE": "0", "MAX_EVENTS": "0"}
    log(f"=== config {mult}x{par}: LOAD_MULTIPLIER={mult}, PARALLELISM={par}")
    sh("docker", "compose", "down", "-v", "--remove-orphans", env=env, check=False, capture=True)
    up = ["docker", "compose", "up", "-d"] + (["--no-build"] if args.no_build else ["--build"])
    sh(*up, env=env, capture=True)
    wait_for("API", lambda: get_json(f"{API}/health")["status"] == "ok", 240)
    window_s = get_json(f"{API}/v1/model")["window_seconds"]
    job = wait_for("Flink job RUNNING", running_job, 300)
    wait_for("first predictions", lambda: influx('SELECT count("stress_level") FROM stress_predictions'), 300)
    log(f"warm-up {args.warmup}s")
    time.sleep(args.warmup)

    t0 = time.time()
    samples = {"lag": [], "busy": [], "bp": [], "cpu": []}
    while time.time() - t0 < args.measure:
        samples["lag"].append(prom(f"max({OP}KafkaSourceReader_KafkaConsumer_records_lag_max)"))
        samples["busy"].append(by_task("busyTimeMsPerSecond"))
        samples["bp"].append(by_task("backPressuredTimeMsPerSecond"))
        samples["cpu"].append(docker_cpu())
        time.sleep(max(0.0, args.sample - 2))
    time.sleep(6)  # one Prometheus scrape (5 s) so the window's last samples are in
    t1 = time.time()
    dt = int(t1 - t0)
    inc = increases(dt)
    rate = {k: v / dt for k, v in inc.items()}

    rows = influx(f'SELECT "e2e_latency_ms" FROM stress_predictions WHERE time >= {int(t0 * 1000) - window_s * 1000}ms '
                  f'AND time <= {int(t1 * 1000)}ms GROUP BY "id"')
    lat = latency.summarize(latency.steady_state(rows, 0))

    def mean_by_key(dicts):
        keys = {k for d in dicts for k in d}
        return {k: round(statistics.mean(d.get(k, 0.0) for d in dicts), 1) for k in sorted(keys)}

    lags = [v for v in samples["lag"] if v is not None and v == v]
    api_ms = inc["api_seconds"] / max(inc["api_requests"], 1) * 1000
    result = {
        "load_multiplier": mult, "parallelism": par, "virtual_nurses": 2 * mult, "window_seconds": window_s,
        "measure_seconds": dt,
        "offered_events_per_s": NOMINAL_EVENTS_PER_S * mult,
        "kafka_events_per_s": round(rate["kafka"], 1),
        "flink_events_per_s": round(rate["flink"], 1),
        "windows_per_s": round(rate["windows"], 2),
        "api_requests_per_s": round(rate["api_requests"], 2),
        "api_model_ms_mean": round(api_ms, 3),
        "e2e_latency_p50_ms": lat["p50_ms"], "e2e_latency_p95_ms": lat["p95_ms"], "latency_windows": lat["windows"],
        "lag_records_max": max(lags) if lags else None,
        "lag_records_first_last": [lags[0], lags[-1]] if lags else None,
        "busy_ms_per_s": mean_by_key(samples["busy"]),
        "backpressured_ms_per_s": mean_by_key(samples["bp"]),
        "cpu_percent": mean_by_key(samples["cpu"]),
        "job_id": job["jid"],
    }
    log(json.dumps({k: v for k, v in result.items() if not isinstance(v, dict)}))
    return result


# ---------------------------------------------------------------- report
def write_report(data: dict, doc_path: str) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    labels = list(data["runs"])
    fig_dir = os.path.join(os.path.dirname(doc_path), "figures")
    os.makedirs(fig_dir, exist_ok=True)
    colors = ["#257de0", "#f47230", "#0aac23", "#666666"]
    plt.rcParams.update({"font.size": 10, "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
                         "grid.color": "#e6e6e6", "svg.fonttype": "none"})
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(10, 3.6))
    for i, lab in enumerate(labels):
        cfgs = sorted((c for c in data["runs"][lab]["configs"] if c["parallelism"] == 2),
                      key=lambda c: c["load_multiplier"])
        if not cfgs:
            continue
        x = [c["offered_events_per_s"] for c in cfgs]
        a1.plot(x, [c["flink_events_per_s"] for c in cfgs], marker="o", color=colors[i % 4], label=f"{lab}: Flink")
        a1.plot(x, [c["kafka_events_per_s"] for c in cfgs], marker="x", linestyle="--", color=colors[i % 4],
                alpha=0.6, label=f"{lab}: into Kafka")
        a2.plot(x, [(c["e2e_latency_p95_ms"] or 0) / 1000 for c in cfgs], marker="o", color=colors[i % 4], label=lab)
    lim = max(c["offered_events_per_s"] for r in data["runs"].values() for c in r["configs"])
    a1.plot([0, lim], [0, lim], color="#999999", linewidth=1, linestyle=":", label="offered")
    a1.set_xlabel("Offered events/s")
    a1.set_ylabel("Achieved events/s")
    a1.set_title("Throughput (parallelism 2)", loc="left")
    a1.legend(frameon=False, fontsize=8)
    a2.set_xlabel("Offered events/s")
    a2.set_ylabel("p95 end-to-end latency (s)")
    a2.set_title("Latency (parallelism 2)", loc="left")
    a2.legend(frameon=False, fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(fig_dir, "benchmark.svg"), format="svg", bbox_inches="tight")
    plt.close(fig)

    lines = ["# Benchmarks", "",
             "Generated by `python scripts/benchmark.py` from [`reports/benchmark.json`](../reports/benchmark.json). "
             "Do not edit the tables by hand.", "",
             "Every config runs on a clean stack (`docker compose down -v`, up), real-time replay, no injected bad or "
             "late data. Offered load is nominal (2 recordings × 32 Hz × `LOAD_MULTIPLIER`). Rates are counter "
             "deltas over the measurement window; latency is per window, from the Kafka timestamp of the window's "
             "newest event to its prediction reaching the InfluxDB sink.", "",
             "![benchmark](figures/benchmark.svg)", ""]
    lines += comparison_lines(data)
    if data.get("analysis"):
        lines += ["## What the numbers say", "", data["analysis"].strip(), ""]
    for lab in labels:
        run = data["runs"][lab]
        m = run["machine"]
        src = m.get("source", {})
        where = (f"[CI run {src['run_id']}]({src['run_url']})" if src.get("run_url") else "local run")
        lines += [f"## Run: {lab}", "",
                  f"{run['started_at'][:10]}, {where}, {m.get('cpus')} CPUs ({m.get('cpu_model') or '?'}), "
                  f"{m.get('mem_gb')} GB RAM; warm-up {run['warmup_seconds']} s, measured {run['measure_seconds']} s "
                  f"per config. {run.get('note', '')}".rstrip(), "",
                  "| Load × parallelism | Nurses | Offered ev/s | Into Kafka ev/s | Flink ev/s | Windows/s | "
                  "p50 / p95 latency | Max lag (records) | Busiest Flink task (ms/s busy) | Top CPU containers (%) |",
                  "|---|---|---|---|---|---|---|---|---|---|"]
        for c in run["configs"]:
            busiest = max(c["busy_ms_per_s"].items(), key=lambda kv: kv[1], default=("-", 0))
            cpu = ", ".join(f"{k} {v:.0f}" for k, v in sorted(c["cpu_percent"].items(), key=lambda kv: -kv[1])[:3])
            p50 = c["e2e_latency_p50_ms"]
            p95 = c["e2e_latency_p95_ms"]
            lat = "-" if p95 is None or p95 != p95 else f"{p50 / 1000:.1f} / {p95 / 1000:.1f} s"
            lag = "-" if c["lag_records_max"] is None else f"{c['lag_records_max']:,.0f}"
            lines.append(
                f"| {c['load_multiplier']}× · p{c['parallelism']} | {c['virtual_nurses']} | {c['offered_events_per_s']:,} | "
                f"{c['kafka_events_per_s']:,.0f} | {c['flink_events_per_s']:,.0f} | {c['windows_per_s']:.2f} | {lat} | "
                f"{lag} | "
                f"{busiest[0][:48]} ({busiest[1]:.0f}) | {cpu} |")
        lines.append("")
    lines += ["## Reproduce", "", "```bash", "python scripts/benchmark.py                    # ~5 min per config",
              "python scripts/benchmark.py --report-only      # rebuild this page from the JSON", "```", "",
              "In CI: the *Benchmark* workflow (`.github/workflows/benchmark.yml`) runs on demand only "
              "(`workflow_dispatch`), never on push.", ""]
    with open(doc_path, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines))


def comparison_lines(data: dict) -> list:
    """Side-by-side table of every config measured in more than one run."""
    labels = list(data["runs"])
    if len(labels) < 2:
        return []
    by = {lab: {(c["load_multiplier"], c["parallelism"]): c for c in data["runs"][lab]["configs"]} for lab in labels}
    shared = sorted(set.intersection(*(set(v) for v in by.values())))
    if not shared:
        return []
    head = "| Load × parallelism | " + " | ".join(
        f"{lab}: into Kafka ev/s · producer CPU % · p95 s" for lab in labels) + " |"
    lines = ["## Before / after", "", "Configs measured in every run. Offered load is the same in each.", "", head,
             "|---|" + "---|" * len(labels)]
    for key in shared:
        cells = []
        for lab in labels:
            c = by[lab][key]
            p95 = c["e2e_latency_p95_ms"]
            cells.append(f"{c['kafka_events_per_s']:,.0f} of {c['offered_events_per_s']:,} · "
                         f"{c['cpu_percent'].get('csv-producer', 0):.0f} · "
                         f"{'-' if p95 is None or p95 != p95 else f'{p95 / 1000:.1f}'}")
        lines.append(f"| {key[0]}× · p{key[1]} | " + " | ".join(cells) + " |")
    return lines + [""]


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--configs", default=DEFAULT_CONFIGS)
    ap.add_argument("--label", default="baseline")
    ap.add_argument("--note", default="")
    ap.add_argument("--warmup", type=int, default=60)
    ap.add_argument("--measure", type=int, default=120)
    ap.add_argument("--sample", type=int, default=10)
    ap.add_argument("--no-build", action="store_true", help="use already built images")
    ap.add_argument("--out", default=os.path.join(ROOT, "reports", "benchmark.json"))
    ap.add_argument("--doc", default=os.path.join(ROOT, "docs", "benchmarks.md"))
    ap.add_argument("--report-only", action="store_true")
    ap.add_argument("--keep-up", action="store_true", help="leave the last config running")
    args = ap.parse_args()

    data = {"runs": {}}
    if os.path.exists(args.out):
        with open(args.out, encoding="utf-8") as fh:
            data = json.load(fh)
    if not args.report_only:
        run = {"started_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "machine": machine(),
               "warmup_seconds": args.warmup, "measure_seconds": args.measure, "note": args.note, "configs": []}
        try:
            for spec in args.configs.split(","):
                mult, par = (int(v) for v in spec.lower().split("x"))
                run["configs"].append(run_config(mult, par, args))
                data["runs"][args.label] = run
                os.makedirs(os.path.dirname(args.out), exist_ok=True)
                with open(args.out, "w", encoding="utf-8") as fh:
                    json.dump(data, fh, indent=2)  # after every config, so a crash keeps what was measured
        finally:
            if not args.keep_up:
                sh("docker", "compose", "down", "-v", check=False, capture=True)
    write_report(data, args.doc)
    log(f"wrote {args.out} and {args.doc}")


if __name__ == "__main__":
    main()
