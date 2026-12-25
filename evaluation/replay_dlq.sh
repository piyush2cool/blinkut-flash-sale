#!/usr/bin/env bash
set -euo pipefail

# Inspect and optionally replay records from blinkut.events.v1.dlq back to blinkut.events.v1.
# Usage:
#   ./evaluation/replay_dlq.sh list [limit]
#   ./evaluation/replay_dlq.sh replay [limit]

MODE="${1:-list}"
LIMIT="${2:-100}"
BROKERS="${KAFKA_BROKERS:-redpanda:9092}"
SOURCE_TOPIC="${DLQ_TOPIC:-blinkut.events.v1.dlq}"
TARGET_TOPIC="${EVENT_TOPIC:-blinkut.events.v1}"

if ! command -v docker >/dev/null 2>&1; then
  echo "docker is required to run rpk inside the Compose network" >&2
  exit 1
fi

case "$MODE" in
  list)
    echo "Inspecting up to ${LIMIT} records from ${SOURCE_TOPIC}..."
    docker compose exec -T redpanda rpk topic consume "$SOURCE_TOPIC" \
      --brokers "$BROKERS" --num "$LIMIT" --offset start \
      --format '%p\t%o\t%k\t%v\n'
    ;;
  replay)
    echo "Replaying up to ${LIMIT} records from ${SOURCE_TOPIC} -> ${TARGET_TOPIC}..."
    TMP_FILE="$(mktemp)"
    trap 'rm -f "$TMP_FILE"' EXIT
    docker compose exec -T redpanda rpk topic consume "$SOURCE_TOPIC" \
      --brokers "$BROKERS" --num "$LIMIT" --offset start \
      --format '%k\t%v\n' > "$TMP_FILE"
    COUNT="$(wc -l < "$TMP_FILE" | tr -d ' ')"
    if [ "$COUNT" -eq 0 ]; then
      echo "No DLQ records found."
      exit 0
    fi
    docker compose exec -T redpanda rpk topic produce "$TARGET_TOPIC" \
      --brokers "$BROKERS" --format '%k\t%v\n' < "$TMP_FILE"
    echo "Replayed ${COUNT} record(s) to ${TARGET_TOPIC}."
    echo "Consumers deduplicate by event_id via consumer_inbox."
    ;;
  *)
    echo "Usage: $0 {list|replay} [limit]" >&2
    exit 1
    ;;
esac
