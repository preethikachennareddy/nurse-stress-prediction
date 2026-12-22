# 7. Confluent Schema Registry, BACKWARD compatibility, a deserializer that never throws

Status: accepted (2026-12-22)

## Context

Device gateways at each site write sensor events. They are upgraded on their own schedule,
so for weeks old and new gateways write to `stress-topic` at the same time. Before this
change the messages carried no schema id. The Flink deserializer tried the current schema,
then each older one in `schemas/history/`, and took the first that read every byte. That
works for two versions that differ only at the end. It does not scale, and nothing stopped
someone from changing the schema in a way the job could not read.

## Decision

- **A Schema Registry** (`confluentinc/cp-schema-registry`, in compose) holds every version
  of `schemas/sensor_event.avsc` under subject `stress-topic-value`, with compatibility
  **BACKWARD**: the newest schema must be able to read data written with the previous one.
  In practice: fields can be added only with a default, and removed only if they had one.
- **Registration is a deploy step, not a producer's job.** `data/register_schemas.py` (the
  `register-schemas` service) registers v1..current, oldest first. If a change is not
  BACKWARD compatible, the registry answers 409 and the stack does not start. Producers
  only look ids up.
- **Messages use the Confluent wire format** (byte 0, 4-byte schema id, Avro). The Flink
  job fetches the writer schema by id once (ids never change, so the cache never expires)
  and resolves it to the current schema. Fields the writer does not have get their default.
- **The deserializer never throws.** An unknown id becomes `unknown_schema`, a registry it
  cannot reach becomes `schema_registry_unavailable`, a short or corrupt payload becomes
  `corrupt_avro`. All of them go to the DLQ with the original bytes. Unframed messages
  (producers from before the registry) are still read with the schemas in
  `schemas/history/`. A plain record whose first field is null also starts with byte 0, so
  a message that fails as framed is tried as plain before it is rejected.
- **Decoded events are counted per writer schema** (`writer_schema` label in Prometheus).
  That count shows when the last old gateway is gone and an old version can be retired.

## Rejected

- **FULL or FORWARD compatibility.** FORWARD protects old consumers from new data. Here
  there is one consumer (the Flink job) and it is upgraded first, so BACKWARD is what
  protects us. FULL would also forbid adding a field that old readers cannot ignore, which
  is stricter than we need.
- **Failing the job when the registry is down.** A registry outage would stop all scoring.
  The job keeps running instead. New ids go to the DLQ (and can be replayed), and ids
  already cached keep decoding.
- **Letting producers auto-register.** Any producer could then publish a schema change.

## Cost

One more service (about 256 MB heap). The registry is only on the path for the first
message with each id, and the ids stay cached when it is down. The demo field
`battery_level` (v3) is simulated by the producer, because the dataset has no battery
readings.
