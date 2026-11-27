#!/usr/bin/env bash
# goal: create raw topics once kafka is healthy
# executed by: kafka-init
# verify setup: docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# stop at the first error
set -euo pipefail

# create_topic <address> <name> <partitions>
create_topic() {
  /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "$1" \
    --create \
    --if-not-exists \
    --topic "$2" \
    --partitions "$3" \
    --replication-factor 1
}

KAFKA_ADDRESS="kafka:9092"

# create topics for flights, aircrafts and airports
create_topic "$KAFKA_ADDRESS" flights.raw 3
create_topic "$KAFKA_ADDRESS" aircrafts.raw 1
create_topic "$KAFKA_ADDRESS" airports.raw 1

# show the result in the log
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "$KAFKA_ADDRESS" --list
