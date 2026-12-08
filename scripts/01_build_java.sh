#!/usr/bin/env bash
set -euo pipefail

echo "=== [01] Compilation Maven & tests unitaires Java (MR1 + MR2) ==="
cd /workspace/mapreduce-java
mvn clean test package
echo "[OK] JAR généré : /workspace/mapreduce-java/target/p04-taxi-mapreduce-1.0.0.jar"
