#!/usr/bin/env bash
# init_kafka.sh – Create required Kafka topics

set -euo pipefail

KAFKA_CONTAINER="${KAFKA_CONTAINER:-kafka}"
BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka:9092}"

wait_for_kafka() {
    echo "Waiting for Kafka broker at ${BOOTSTRAP}..."
    local retries=30
    until docker exec "${KAFKA_CONTAINER}" \
        kafka-broker-api-versions --bootstrap-server "${BOOTSTRAP}" &>/dev/null; do
        retries=$((retries - 1))
        if [ "${retries}" -eq 0 ]; then
            echo "ERROR: Kafka did not become ready in time"
            exit 1
        fi
        echo "  ... retrying (${retries} left)"
        sleep 3
    done
    echo "Kafka is ready"
}

create_topic() {
    local topic="$1"
    local partitions="${2:-3}"
    local replication="${3:-1}"

    echo "Creating topic: ${topic} (partitions=${partitions})"
    docker exec "${KAFKA_CONTAINER}" \
        kafka-topics \
        --bootstrap-server "${BOOTSTRAP}" \
        --create \
        --if-not-exists \
        --topic "${topic}" \
        --partitions "${partitions}" \
        --replication-factor "${replication}"
}

wait_for_kafka

create_topic "ireland-weather-stream" 3 1
create_topic "gtfs-realtime-updates"  3 1
create_topic "rail-alerts"            1 1

echo ""
echo "Kafka topics created:"
docker exec "${KAFKA_CONTAINER}" \
    kafka-topics --bootstrap-server "${BOOTSTRAP}" --list
