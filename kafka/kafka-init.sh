#!/usr/bin/env bash
# goal: create the raw topics
# executed by: kafka-init (once kafka is healthy)

# stop at the first error
set -euo pipefail

# create a topic in kafka
# -> usage: create_topic <name> <partitions>
create_topic() {
  /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "$KAFKA_ADDRESS" \
    --create \
    --if-not-exists \
    --topic "$1" \
    --partitions "$2" \
    --replication-factor 1
}

# flights: 3 partitions, so the flights can be sent and read in parallel
create_topic flights.raw 3
create_topic aircrafts.raw 1
create_topic airports.raw 1

# show the result in the log
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "$KAFKA_ADDRESS" --list
