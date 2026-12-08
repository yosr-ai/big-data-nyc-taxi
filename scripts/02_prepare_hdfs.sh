#!/usr/bin/env bash
set -euo pipefail

echo "=== [02] Préparation des répertoires HDFS & chargement historique ==="
TRAIN_CSV="${1:-/workspace/data/prepared/train/train_historical_2025_01_02.csv}"
CAL_CSV="${2:-/workspace/data/prepared/calendar_slots.csv}"

hdfs dfs -mkdir -p /p04/raw/historical /p04/prepared/train /p04/prepared/calendar /p04/mr1/hourly_counts /p04/mr2/historical_profiles
hdfs dfs -put -f "$TRAIN_CSV" /p04/prepared/train/
hdfs dfs -put -f "$CAL_CSV" /p04/prepared/calendar/calendar_slots.csv

echo "=== Contenu HDFS /p04/prepared ==="
hdfs dfs -ls -R /p04/prepared
