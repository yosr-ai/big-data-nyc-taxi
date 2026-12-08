#!/usr/bin/env bash
set -e

ROLE="${1:-client}"

case "$ROLE" in
  namenode)
    if [ ! -d "/hadoop/dfs/name/current" ]; then
      echo "[NameNode] Formatage initial de HDFS..."
      hdfs namenode -format -force -nonInteractive
    fi
    exec hdfs namenode
    ;;
  datanode)
    echo "[DataNode] Attente du NameNode (namenode:9000)..."
    while ! nc -z namenode 9000; do sleep 2; done
    exec hdfs datanode
    ;;
  resourcemanager)
    echo "[ResourceManager] Attente du NameNode (namenode:9000)..."
    while ! nc -z namenode 9000; do sleep 2; done
    exec yarn resourcemanager
    ;;
  nodemanager)
    echo "[NodeManager] Attente du ResourceManager (resourcemanager:8032)..."
    while ! nc -z resourcemanager 8032; do sleep 2; done
    exec yarn nodemanager
    ;;
  client)
    exec sleep infinity
    ;;
  *)
    exec "$@"
    ;;
esac
