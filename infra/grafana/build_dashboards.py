"""Generates the provisioned Grafana dashboards (JSON) from code.

    python infra/grafana/build_dashboards.py

Keeping dashboards as code means panels are reviewable in a diff and every
metric name lives next to the others in one file.
"""
import json
import os

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dashboards")
PROM = {"type": "prometheus", "uid": "prometheus"}
INFLUX = {"type": "influxdb", "uid": "influxdb"}
OP = "flink_taskmanager_job_task_operator_"
_id = [0]


def nid():
    _id[0] += 1
    return _id[0]


def prom(expr, legend="", ref="A"):
    return {"datasource": PROM, "expr": expr, "legendFormat": legend, "refId": ref}


def influx(query, alias="$tag_id ($tag_site)", ref="A"):
    return {"datasource": INFLUX, "query": query, "rawQuery": True, "resultFormat": "time_series",
            "alias": alias, "refId": ref}


def stat(title, target, x, y, w=4, h=4, unit="short", decimals=None, ds=PROM, mappings=None,
         thresholds=None, description=""):
    defaults = {"unit": unit, "color": {"mode": "thresholds"},
                "thresholds": {"mode": "absolute", "steps": thresholds or [{"color": "text", "value": None}]}}
    if decimals is not None:
        defaults["decimals"] = decimals
    if mappings:
        defaults["mappings"] = mappings
    return {"id": nid(), "type": "stat", "title": title, "description": description, "datasource": ds,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [target],
            "fieldConfig": {"defaults": defaults, "overrides": []},
            "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                        "colorMode": "value", "graphMode": "area", "textMode": "auto"}}


def name_stat(title, target, x, y, w=6, h=4, description=""):
    """Stat that shows the series name (a label such as a model version) instead of its value."""
    panel = stat(title, target, x, y, w=w, h=h, description=description)
    panel["options"]["textMode"] = "name"
    panel["options"]["graphMode"] = "none"
    return panel


def ts(title, targets, x, y, w=12, h=8, unit="short", ds=PROM, step=False, min_=None, max_=None,
       thresholds=None, description=""):
    custom = {"lineWidth": 2, "fillOpacity": 0, "showPoints": "never", "spanNulls": True}
    if step:
        custom["lineInterpolation"] = "stepAfter"
    if thresholds:
        custom["thresholdsStyle"] = {"mode": "line+area"}
    defaults = {"unit": unit, "custom": custom, "color": {"mode": "palette-classic"}}
    if min_ is not None:
        defaults["min"] = min_
    if max_ is not None:
        defaults["max"] = max_
    if thresholds:
        defaults["thresholds"] = {"mode": "absolute", "steps": thresholds}
    return {"id": nid(), "type": "timeseries", "title": title, "description": description, "datasource": ds,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": targets,
            "fieldConfig": {"defaults": defaults, "overrides": []},
            "options": {"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                        "tooltip": {"mode": "multi", "sort": "desc"}}}


def dashboard(uid, title, panels, templating=None, refresh="10s", time_from="now-30m", links=None):
    return {"uid": uid, "title": title, "tags": ["nurse-stress"], "timezone": "browser", "links": links or [],
            "schemaVersion": 39, "version": 1, "editable": True, "refresh": refresh,
            "time": {"from": time_from, "to": "now"}, "panels": panels,
            "templating": {"list": templating or []}, "annotations": {"list": []}}


def pipeline_health():
    _id[0] = 0
    p = [
        stat("Valid events / s", prom(f"sum(rate({OP}stressEventsValid[1m]))"), 0, 0, decimals=0,
             description="Events that passed Avro decoding and validation."),
        stat("Dead letters / s", prom(f"sum(rate({OP}stressEventsInvalid[1m])) or vector(0)"), 4, 0,
             decimals=2, description="Malformed events routed to the stress-dlq topic."),
        stat("Late events (total)", prom(f"sum({OP}stressEventsLate) or vector(0)"), 8, 0,
             description="Events that arrived after watermark + allowed lateness (stress-late-events topic)."),
        stat("Kafka consumer lag", prom('sum(kafka_consumergroup_lag{consumergroup="flink-stress-consumer"})'),
             12, 0, description="Records behind the head of stress-topic (offsets committed on checkpoint)."),
        stat("p95 end-to-end latency", prom(f'max({OP}stressE2eLatencyMs{{quantile="0.95"}})'), 16, 0,
             unit="ms", decimals=0,
             description="Kafka ingest of the newest event in a window -> prediction written to InfluxDB. "
                         "Includes waiting for the window to close and the watermark delay."),
        stat("Job restarts", prom("max(flink_jobmanager_job_numRestarts)"), 20, 0,
             thresholds=[{"color": "text", "value": None}, {"color": "#ec4647", "value": 1}]),

        ts("Throughput", [
            prom(f"sum(rate({OP}stressEventsValid[1m]))", "valid events/s", "A"),
            prom(f"sum(rate({OP}stressWindowsFired[1m]))", "windows/s", "B"),
            prom(f"sum(rate({OP}stressPredictionsWritten[1m]))", "predictions written/s", "C"),
        ], 0, 4, unit="ops"),
        ts("Latency percentiles", [
            prom(f'max({OP}stressE2eLatencyMs{{quantile="0.5"}})', "end-to-end p50", "A"),
            prom(f'max({OP}stressE2eLatencyMs{{quantile="0.95"}})', "end-to-end p95", "B"),
            prom(f'max({OP}stressE2eLatencyMs{{quantile="0.99"}})', "end-to-end p99", "C"),
            prom(f'max({OP}stressPipelineLatencyMs{{quantile="0.95"}})', "window fired -> written p95", "D"),
        ], 12, 4, unit="ms",
            description="End-to-end includes the window length and watermark delay; the 'window fired' "
                        "series isolates scoring + sink time."),

        ts("Kafka consumer lag by partition", [
            prom('kafka_consumergroup_lag{consumergroup="flink-stress-consumer"}', "partition {{partition}}", "A"),
            prom(f"sum({OP}pendingRecords)", "Flink pendingRecords", "B"),
        ], 0, 12),
        ts("Checkpoints", [
            prom("max(flink_jobmanager_job_lastCheckpointDuration)", "last duration (ms)", "A"),
            prom("max(flink_jobmanager_job_numberOfCompletedCheckpoints)", "completed", "B"),
            prom("max(flink_jobmanager_job_numberOfFailedCheckpoints)", "failed", "C"),
        ], 12, 12),

        ts("Dead letters by reason (per minute)", [
            prom(f"sum by (reason) (rate({OP}stressEventsInvalid[1m])) * 60", "{{reason}}", "A"),
            prom(f"sum(rate({OP}stressEventsLate[1m])) * 60", "late_event", "B"),
            prom(f"sum(rate({OP}stressPredictionsFailed[1m])) * 60", "prediction_failed", "C"),
        ], 0, 20),
        ts("Model API scoring latency", [
            prom("histogram_quantile(0.5, sum by (le) (rate(stress_predict_latency_seconds_bucket[1m])))", "p50", "A"),
            prom("histogram_quantile(0.95, sum by (le) (rate(stress_predict_latency_seconds_bucket[1m])))", "p95", "B"),
        ], 12, 20, unit="s"),

        # Model lifecycle: what is served, and how a challenger compares on live traffic.
        name_stat("Champion model", prom('max by (version) (stress_model_info{role="champion"})', "{{version}}"),
                  0, 28, description="Model answering /v1/predict. Promote with scripts/promote_model.py; "
                                     "the API reloads it without a restart."),
        name_stat("Challenger model (shadow)",
                  prom('max by (version) (stress_model_info{role="challenger"}) or vector(0)', "{{version}}"),
                  6, 28, description="Scores every window in shadow; its answers are never returned. "
                                     "0 = no challenger installed."),
        stat("Champion / challenger agreement (15 min)",
             prom('sum(increase(stress_shadow_predictions_total{agree="true"}[15m])) / '
                  'sum(increase(stress_shadow_predictions_total[15m]))'), 12, 28, w=6, unit="percentunit",
             decimals=1, description="Share of windows where both models predict the same class. No labels "
                                     "exist online: held-out-nurse metrics per version are in MLflow."),
        stat("Model reloads refused", prom('sum(stress_model_reloads_total{result=~"rejected_contract|failed"}) '
                                           'or vector(0)'), 18, 28, w=6,
             thresholds=[{"color": "text", "value": None}, {"color": "#ec4647", "value": 1}],
             description="A promoted model with another window size or feature set is refused; the "
                         "current model keeps serving. GET /v1/models shows why."),
        ts("Predicted class share: champion vs challenger", [
            prom('sum by (role, stress_class) (rate(stress_predictions_by_role_total[5m])) / ignoring(stress_class) '
                 'group_left sum by (role) (rate(stress_predictions_by_role_total[5m]))',
                 "{{role}} class {{stress_class}}", "A"),
        ], 0, 32, unit="percentunit", min_=0, max_=1),
        ts("|P(high) champion - challenger|", [
            prom("histogram_quantile(0.5, sum by (le) (rate(stress_shadow_p_high_abs_diff_bucket[5m])))", "p50", "A"),
            prom("histogram_quantile(0.95, sum by (le) (rate(stress_shadow_p_high_abs_diff_bucket[5m])))", "p95", "B"),
        ], 12, 32, min_=0),

        # Schema evolution: which schema versions producers still write.
        ts("Events decoded by writer schema (per second)", [
            prom('sum by (writer_schema) (rate({__name__=~".*stressEventsDecoded", writer_schema!=""}[1m]))',
                 "{{writer_schema}}", "A"),
        ], 0, 40, unit="ops",
            description="Writer schema of each decoded event: vN = registry subject version, unframed = no "
                        "schema id (producer from before the registry). A version is safe to retire when "
                        "its line stays at 0."),
    ]
    return dashboard("pipeline-health", "Pipeline health", p)


def nurse_stress():
    _id[0] = 0
    where = "\"site\" =~ /^$site$/ AND \"id\" =~ /^$nurse$/ AND $timeFilter"
    level_map = [{"type": "value", "options": {
        "0": {"text": "No stress", "color": "#0aac23", "index": 0},
        "1": {"text": "Moderate", "color": "#fbb315", "index": 1},
        "2": {"text": "High stress", "color": "#ec4647", "index": 2}}}]
    # Site first: a charge nurse looks at one ward. The nurse list follows the chosen site(s).
    site_var = {
        "name": "site", "label": "Site", "type": "query", "datasource": INFLUX,
        "query": 'SHOW TAG VALUES FROM "stress_predictions" WITH KEY = "site"',
        "definition": 'SHOW TAG VALUES FROM "stress_predictions" WITH KEY = "site"',
        "refresh": 2, "multi": True, "includeAll": True, "current": {"text": "All", "value": "$__all"},
    }
    nurse_q = 'SHOW TAG VALUES FROM "stress_predictions" WITH KEY = "id" WHERE "site" =~ /^$site$/'
    nurse_var = {
        "name": "nurse", "label": "Nurse", "type": "query", "datasource": INFLUX,
        "query": nurse_q, "definition": nurse_q,
        "refresh": 2, "multi": True, "includeAll": True, "current": {"text": "All", "value": "$__all"},
    }
    p = [
        stat("Latest stress level", influx(
            f'SELECT last("stress_level") FROM "stress_predictions" WHERE {where} GROUP BY "site", "id"'),
            0, 0, w=12, h=5, ds=INFLUX, mappings=level_map, decimals=0,
            description="Most recent window per nurse. Green / amber / red are paired with a text label."),
        stat("Windows scored", influx(
            f'SELECT count("stress_level") FROM "stress_predictions" WHERE {where} GROUP BY "site", "id"'),
            12, 0, w=12, h=5, ds=INFLUX),
        ts("Stress level (0 none, 1 moderate, 2 high)", [influx(
            f'SELECT last("stress_level") FROM "stress_predictions" WHERE {where} '
            'GROUP BY time($__interval), "site", "id" fill(none)')], 0, 5, w=24, ds=INFLUX, step=True, min_=0, max_=2),
        ts("P(high stress)", [influx(
            f'SELECT mean("p_2") FROM "stress_predictions" WHERE {where} '
            'GROUP BY time($__interval), "site", "id" fill(none)')], 0, 13, ds=INFLUX, unit="percentunit", min_=0, max_=1),
        ts("Heart rate (window mean)", [influx(
            f'SELECT mean("hr_mean") FROM "stress_predictions" WHERE {where} '
            'GROUP BY time($__interval), "site", "id" fill(none)')], 12, 13, ds=INFLUX, unit="bpm"),
        ts("EDA (window mean, µS)", [influx(
            f'SELECT mean("eda_mean") FROM "stress_predictions" WHERE {where} '
            'GROUP BY time($__interval), "site", "id" fill(none)')], 0, 21, ds=INFLUX),
        ts("Skin temperature (window mean)", [influx(
            f'SELECT mean("temp_mean") FROM "stress_predictions" WHERE {where} '
            'GROUP BY time($__interval), "site", "id" fill(none)')], 12, 21, ds=INFLUX, unit="celsius"),

        ts("Drift: PSI vs training data", [prom("stress_drift_psi", "{{signal}}")], 0, 29,
           thresholds=[{"color": "transparent", "value": None}, {"color": "#fbb315", "value": 0.1},
                       {"color": "#ec4647", "value": 0.2}],
           description="Population Stability Index of the last 30 min of predictions and features vs the "
                       "training distribution. < 0.1 stable, 0.1-0.2 moderate, > 0.2 investigate."),
        ts("Prediction mix over time", [prom(
            f"sum by (stress_class) (rate({OP}stressPredictions[5m])) / ignoring(stress_class) "
            f"group_left sum(rate({OP}stressPredictions[5m]))", "class {{stress_class}}")],
           12, 29, unit="percentunit", min_=0, max_=1,
           description="Share of windows predicted as each class (5 min rate). A sudden shift is a drift signal."),
    ]
    # Alerts first: this row is what a charge nurse looks at.
    for panel in p:
        panel["gridPos"]["y"] += 6
    alerts = [
        stat("Open stress alerts", prom('sum(stress_alerts_active{site=~"$site"}) or vector(0)'), 0, 0, w=6, h=6, decimals=0,
             thresholds=[{"color": "#0aac23", "value": None}, {"color": "#ec4647", "value": 1}],
             description="Nurses with an open alert: calibrated P(high stress) stayed above the threshold for "
                         "K consecutive windows (rule chosen on held-out nurses, see reports/model_report.md)."),
        ts("Open alerts by nurse", [prom('max by (site, nurse_id) (stress_alerts_active{site=~"$site"})',
                                         "{{nurse_id}} ({{site}})")],
           6, 0, w=12, h=6, step=True, min_=0, max_=1,
           description="1 while an alert is open. Alerts close after K windows below the lower (hysteresis) "
                       "threshold, or when the nurse's data stops."),
        stat("Alert webhook", prom("min(stress_alert_webhook_up)"), 18, 0, w=6, h=6, decimals=0,
             mappings=[{"type": "value", "options": {"0": {"text": "FAILING", "color": "#ec4647", "index": 0},
                                                     "1": {"text": "OK", "color": "#0aac23", "index": 1}}}],
             description="0 while posts to the webhook fail; alerts then wait in Kafka (stress-alerts) and are "
                         "retried, not dropped."),
    ]
    why = {"title": "Why this score? (latest window, API)", "type": "link", "icon": "info", "targetBlank": True,
           "tooltip": "Top 3 SHAP contributions of the latest window, as sentences (GET /sites/{site}/nurses/{id}/explain)",
           "url": "http://localhost:8000/sites/${site}/nurses/${nurse}/explain"}
    return dashboard("nurse-stress", "Nurse stress", alerts + p, templating=[site_var, nurse_var], time_from="now-1h",
                     links=[why])


if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    for name, d in (("pipeline-health", pipeline_health()), ("nurse-stress", nurse_stress())):
        with open(os.path.join(OUT, f"{name}.json"), "w", encoding="utf-8") as f:
            json.dump(d, f, indent=2)
        print("wrote", name)
