#!/usr/bin/env bash
set -euo pipefail

RUN_ID="${1:-${RUN_ID:-run_2025_v1}}"
JAR="/workspace/mapreduce-java/target/p04-taxi-mapreduce-1.0.0.jar"
OUT_HDFS="/p04/mr1/hourly_counts/${RUN_ID}"
LOG_DIR="/workspace/logs"
mkdir -p "$LOG_DIR"

echo "=== [03] Exécution Hadoop MapReduce MR1 (run_ID=${RUN_ID}) ==="
START_TS=$(date +%s)
hadoop jar "$JAR" com.isima.p04.mr1.HourlyDemandJob \
  -Dp04.allowed.train.months=2025-01,2025-02 \
  -Dp04.strict.leakage=true \
  /p04/prepared/train \
  "$OUT_HDFS" 2>&1 | tee "${LOG_DIR}/mr1_${RUN_ID}.log"
END_TS=$(date +%s)

echo "[MR1] Durée d'exécution : $((END_TS - START_TS)) secondes"
echo "=== Aperçu sortie HDFS MR1 ==="
hdfs dfs -ls "$OUT_HDFS"
(hdfs dfs -cat "${OUT_HDFS}/part-r-00000" || true) | head -n 15

mkdir -p "/workspace/data/serving/mr1_${RUN_ID}"
hdfs dfs -get -f "${OUT_HDFS}/part-*" "/workspace/data/serving/mr1_${RUN_ID}/"
