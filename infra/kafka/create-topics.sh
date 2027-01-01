#!/bin/sh
# Creates the topics with a limit on their size, so a stack left running cannot fill the disk.
# Usage: create-topics.sh <bootstrap server>
set -eu

BOOTSTRAP=$1
MB=1048576

create() {
    topic=$1
    shift
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
        --topic "$topic" --replication-factor 1 "$@"
}

# Three partitions, one day and at most `megabytes` per partition.
limited() {
    topic=$1
    megabytes=$2
    shift 2
    create "$topic" --partitions 3 --config retention.ms=86400000 \
        --config retention.bytes=$((megabytes * MB)) --config segment.bytes=33554432 "$@"
}

limited payments 256
limited scored-payments 256
limited device-payments 96
limited fraud-alerts 32
limited fraud-reports 32
limited refused-payments 32
# A refused report is the message as it was and a header with the error, so it may be a bit larger
# than the 1 MB that Kafka allows by default.
limited refused-reports 32 --config max.message.bytes=$((2 * MB))

# The simulator's position. Compaction keeps the newest record and drops the ones before it.
create simulator-clock --partitions 1 --config cleanup.policy=compact \
    --config segment.bytes=1048576 --config min.cleanable.dirty.ratio=0.1 \
    --config max.compaction.lag.ms=600000
