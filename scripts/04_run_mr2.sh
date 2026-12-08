#!/usr/bin/env bash
set -euo pipefail

RUN_ID="${1:-${RUN_ID:-run_2025_v1}}"
MIN_DAYS="${MIN_PROFILE_DAYS:-3}"
JAR="/workspace/mapreduce-java/target/p04-taxi-mapreduce-1.0.0.jar"
MR1_HDFS="/p04/mr1/hourly_counts/${RUN_ID}"
CAL_HDFS="/p04/prepared/calendar/calendar_slots.csv"
OUT_HDFS="/p04/mr2/historical_profiles/${RUN_ID}"
LOG_DIR="/workspace/logs"
SERVING_DIR="/workspace/data/serving"
mkdir -p "$LOG_DIR" "$SERVING_DIR"

echo "=== [04] Exécution Hadoop MapReduce MR2 (run_ID=${RUN_ID}) ==="
START_TS=$(date +%s)
hadoop jar "$JAR" com.isima.p04.mr2.HistoricalProfileJob \
  -Dp04.min.days="${MIN_DAYS}" \
  "$MR1_HDFS" \
  "$CAL_HDFS" \
  "$OUT_HDFS" 2>&1 | tee "${LOG_DIR}/mr2_${RUN_ID}.log"
END_TS=$(date +%s)

echo "[MR2] Durée d'exécution : $((END_TS - START_TS)) secondes"
echo "=== Export du profil batch figé vers la couche de service ==="
hdfs dfs -cat "${OUT_HDFS}/part-*" > "${SERVING_DIR}/historical_profiles_${RUN_ID}.csv"
head -n 15 "${SERVING_DIR}/historical_profiles_${RUN_ID}.csv"
echo "[OK] Profil figé exporté : ${SERVING_DIR}/historical_profiles_${RUN_ID}.csv"
