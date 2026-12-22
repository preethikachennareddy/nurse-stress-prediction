# Data contract

The contract is what a producer must send, what the pipeline guarantees downstream, and what
happens when either side is broken. It is defined in one file,
[`schemas/data_contract.json`](../schemas/data_contract.json). Every component that enforces it
reads that file or is tested against it:

| Enforced by | Where | Checked against the contract by |
|---|---|---|
| Avro schema (types, defaults) | `schemas/sensor_event.avsc`, Schema Registry `stress-topic-value` | `tests/test_data_contract.py` |
| Flink job (live events) | `EventValidator.java`, `JobConfig` timeliness | `DataContractTest.java` |
| Python validation (backfill, recovery test) | `scripts/common.py` reads the file | `tests/test_data_contract.py` |
| Training data | pandera schemas in `ml_model/stress_ml/quality.py`, built from the file | `tests/test_data_contract.py` |

To change a rule, edit the JSON first. The tests then name every place that disagrees.

## Event fields

All fields are Avro `["null", T]` with default `null`. A null **required** field still decodes;
it then goes to `stress-dlq` as `missing_field`. This keeps BACKWARD compatibility simple
([ADR 7](adr/0007-schema-registry-backward.md)).

| Field | Type | Required | Rule | Unit |
|---|---|---|---|---|
| `X`, `Y`, `Z` | float | yes | −128 ≤ v ≤ 128 | 1/64 g (Empatica E4, ±2 g) |
| `EDA` | float | yes | 0 ≤ v ≤ 100 | µS |
| `HR` | float | yes | 25 ≤ v ≤ 250 | bpm |
| `TEMP` | float | yes | 15 ≤ v ≤ 45 | °C, skin |
| `id` | string | yes | `^[A-Za-z0-9_-]{1,32}$` | nurse id, pseudonymous |
| `datetime` | string | yes | `yyyy-MM-dd HH:mm:ss[.fraction]`, UTC | event time |
| `site` | string | no (v2+) | `^[a-z0-9][a-z0-9_-]{0,31}$`; missing → `default` | |
| `battery_level` | float | no (v3+) | 0 ≤ v ≤ 100, else the field is dropped and the event kept | % |

Bounds are inclusive. The ranges are wide on purpose: they reject sensor faults and wrong units
(Fahrenheit, raw ADC counts), not unusual people.

**Kafka:** topic `stress-topic`, key = nurse id, Confluent framing (magic byte, schema id, Avro).
Plain Avro is still accepted from producers older than the registry.

## When the contract is broken

| Violation | Live pipeline | Repair |
|---|---|---|
| Undecodable, unknown schema id, registry down | `stress-dlq`: `corrupt_avro`, `unknown_schema`, `schema_registry_unavailable` | Registry outage: `make backfill` once it is back ([ADR 8](adr/0008-backfill-from-source.md)) |
| Field missing, out of range, bad id or site, bad timestamp | `stress-dlq` with the reason; the event is never scored | None. The data is wrong; the dead letter keeps the original bytes for the producer team |
| More than 5 s out of order and past the 10 s allowed lateness | `stress-late-events` | `make backfill` |
| API refused or down | `stress-dlq`: `prediction_failed` (the whole window) | `make backfill` |

[Runbook 1](runbook.md) covers a dead-letter spike.

## Training data

`python -m stress_ml.train` runs two checkpoints (pandera):

1. **Rows** (`check_raw`). Rows the live pipeline would dead-letter are **dropped**, so the
   model is trained only on the kind of data it is served. Rules that make the file unusable
   **fail** the run:
   - required columns are missing;
   - a label outside {0, 1, 2};
   - more than 50% of rows break the event rules (wrong units or a different file).

   More than 5% dropped logs a warning. The counts by rule and by nurse go into `results.json`
   (`data_quality`) and the first lines of `model_report.md`.
2. **Windows** (`check_windows`). These invariants of the feature table must hold:
   - all 16 features are finite;
   - `std ≥ 0`;
   - `min ≤ mean ≤ max` per signal;
   - `n_events ≥ 1`;
   - one row per (nurse, window).

   A failure here is a bug in the feature code, so the run stops.

Profile a file without training:

```bash
cd ml_model && python -m stress_ml.quality --data /path/to/merged_data.csv --out ../reports/data_quality.json
```

TODO: this has not been run on the real `merged_data.csv` here, because the dataset can't be
downloaded in this environment. The share of real rows the contract drops is unmeasured until
it is.

## Window output (InfluxDB `stress_predictions`)

- **Identity:** tags `id` and `site`, plus the timestamp, which is the window start. A point
  written again under the same identity replaces the old one.
- **Fields:**
  - the 16 features;
  - `n_events`, the number of events in the window, and `window_seconds`;
  - `stress_level` and `p_0..p_2`, the score;
  - `model_version`;
  - `e2e_latency_ms`;
  - `battery_min`, when the producer sends a battery level;
  - `backfilled=true` on points rewritten by the backfill.
