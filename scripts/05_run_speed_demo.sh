#!/usr/bin/env bash
set -euo pipefail

echo "=== [05] Création du topic Kafka et rejeu temporel Mars 2025 ==="
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic nyc-taxi-trips \
  --partitions 3 \
  --replication-factor 1

echo "=== Lancement du rejoueur Mars 2025 (facteur 3600x + test T06 retard) ==="
docker compose run --rm python-tools python /workspace/speed-layer/replayer.py \
  --input-csv /workspace/data/prepared/replay/replay_march_2025.csv \
  --speed-factor 3600 \
  --session-id "${REPLAY_SESSION_ID:-session_mars_01}" \
  --inject-late-test
