#!/bin/bash
# Creates the input topic, the two dead-letter topics and the alerts topic. Idempotent.
set -euo pipefail
echo "Waiting for Kafka"
until kafka-topics --bootstrap-server kafka:9092 --list >/dev/null 2>&1; do sleep 1; done

create() {
  kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists \
    --topic "$1" --partitions "$2" --replication-factor 1 --config retention.ms="$3"
}
create stress-topic        "${STRESS_TOPIC_PARTITIONS:-2}" 86400000    # sensor events (1 day); partitions cap source parallelism
create stress-dlq          1 604800000   # malformed events + failed predictions (7 days)
create stress-late-events  1 604800000   # events that missed their window (7 days)
create stress-alerts       2 604800000   # alert open/resolved events, keyed by nurse (7 days)
kafka-topics --bootstrap-server kafka:9092 --list
