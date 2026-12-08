#!/usr/bin/env bash
set -euo pipefail

echo "=== Exécution complète de la suite de validation P04 (T01..T10) ==="

echo "[1/2] Tests unitaires & d'intégration Java Hadoop (T01, T02, T03, T04, T05, non-écrasement)..."
docker compose exec -T hadoop-client bash -c "cd /workspace/mapreduce-java && mvn test"

echo "[2/2] Tests Python couche rapide & règles (T06, T07, T08, T10, DST NY)..."
docker compose run --rm python-tools pytest -v /workspace/tests/test_speed_and_rules.py

echo "=== TOUS LES TESTS DE CONTRÔLE ONT RÉUSSI ==="
