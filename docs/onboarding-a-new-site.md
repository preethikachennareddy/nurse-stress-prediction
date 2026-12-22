# Onboarding a new site

A *site* is one hospital or ward. Every event carries a `site` id, and everything
downstream is per site: Flink keys its state by site and nurse, InfluxDB tags every
prediction with `site`, the API has `/sites/{site}/...`, Grafana has a *Site* selector,
and each site can have its own alert rule.

This is the checklist for adding one. Steps 1–3 are configuration; nothing is rebuilt.

## 0. Before you start (with the site)

| Question | Why it matters |
|---|---|
| Which wearables, and what sample rate? | The model was trained on Empatica E4 data at 32 Hz in 30 s windows. Another device needs a new training run, not just a new site. |
| How do events leave the ward (gateway, phone app)? | That component writes to Kafka and must send the fields in `schemas/sensor_event.avsc`. |
| What clock do the devices use? | Timestamps must be UTC (`yyyy-MM-dd HH:mm:ss.SSS`). Local time silently shifts every window. |
| How are nurse ids assigned? Can they repeat across sites? | Ids only need to be unique within a site, but they must be stable across shifts and contain no personal data. |
| Where should alerts go, and who acknowledges them? | Sets `WEBHOOK_URL`. Also agree what happens when an alert arrives and nobody is on the receiving end. |
| How many alerts per nurse per shift will staff accept? | This is the alert budget. The model's rule is chosen for at most 1 alert per nurse-hour on held-out nurses (`reports/model_report.md`, section 7); a site can be stricter. |

## 1. Pick the site id

Lower case letters, digits, `-` and `_`, at most 32 characters, starting with a letter or
digit: `st-marys-icu`, `ward-7`. The id becomes an InfluxDB tag, a URL segment and a
Grafana variable value. Events with any other site id are rejected to the dead-letter
topic as `invalid_site`, so a typo is visible on day one and never creates a new site by
accident.

## 2. Add it to `config/sites.json`

```json
{
  "sites": {
    "st-marys-icu": {
      "display_name": "St Mary's ICU",
      "timezone": "Europe/London",
      "alerting": {"threshold_on": 0.7, "k_on": 4}
    }
  }
}
```

- `display_name` and `timezone` are shown by `GET /sites`. The timezone is for people:
  all data stays in UTC.
- `alerting` is optional. Leave it out to use the rule the model shipped with. Each field
  you set overrides only that field: `threshold_on`, `threshold_off`, `k_on`, `k_off`,
  `max_gap_ms`. Raising `threshold_on` or `k_on` gives fewer, later alerts. The
  trade-off chart in `reports/model_report.md` (section 7, `figures/alert_tradeoff.svg`)
  shows what a change costs in missed episodes. Write down why you changed it.
- An invalid file (bad site id, `threshold_off` above `threshold_on`) stops the Flink job
  and the API at startup, on purpose: a typo must not silently fall back to another rule.

Apply it: the job reads the file when it starts.

```bash
docker compose restart jobmanager taskmanager stress-prediction-service
docker compose logs jobmanager | grep "alert rule"     # shows the rule per site
```

## 3. Point the site's gateway at Kafka

The gateway writes Avro (`schemas/sensor_event.avsc`, version 2) to topic `stress-topic`,
keyed by nurse id, with `site` set. The replay producer is the reference implementation
(`data/producer.py`). To simulate a site with it:

```bash
SITES=st-marys-icu docker compose up -d csv-producer
```

A gateway built against the old schema (no `site` field) still works: its events are read
with the previous schema version (`schemas/history/`) and land in the site `default`.

## 4. Check it end to end

```bash
curl -s localhost:8000/sites | python -m json.tool                       # the site, with nurses > 0
curl -s localhost:8000/sites/st-marys-icu/nurses
curl -s "localhost:8000/sites/st-marys-icu/nurses/<nurse-id>/stress?limit=3" | python -m json.tool
```

In Grafana, *Nurse stress* → *Site* → the new site: nurses appear within one window
(30 s) plus the watermark delay. On *Pipeline health*, "Dead letters by reason" should not
show `invalid_site`, `bad_timestamp` or `corrupt_avro` for the new gateway. If it does, see
`docs/runbook.md`, scenario 5.

Send one test alert to the site's receiver before go-live. Temporarily set the site's
`threshold_on` to `0` and `k_on` to `1`, restart the job, wait for an `[ALERT]` message,
then put the real values back. CI does exactly this with `config/sites.ci.json`.

## 5. Go-live checklist

- [ ] Site id in `config/sites.json`, reviewed by a second person
- [ ] Alert rule agreed with the ward, and the reason written in the PR
- [ ] Gateway sends UTC timestamps (spot-check one event against a wall clock)
- [ ] `GET /sites` shows the site with the expected number of nurses
- [ ] No new dead-letter reasons for 30 minutes
- [ ] One test alert received and acknowledged by the ward
- [ ] Who to call, and where the runbook is (`docs/runbook.md`), agreed with the site

## What is not per site (yet)

- **One model for every site.** If a site's population or devices differ, evaluate on that
  site's nurses before trusting the scores. A per-site model would need a training run on
  that site's data, using the same held-out-nurse rules (`docs/adr/0003-evaluate-on-held-out-nurses.md`).
- **One Kafka topic and one InfluxDB database.** Sites are separated by tag, not by
  storage. A site that needs its own retention or access control needs its own database.
- **Read access is not per site.** Anyone who can open the API or Grafana sees every site.
