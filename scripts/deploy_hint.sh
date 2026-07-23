#!/usr/bin/env bash
# Деплой кода на кластер (путь поправить под вашу среду).
# Запускать с машины, у которой есть доступ к целевому хосту / HDFS.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
REMOTE_PATH="${REMOTE_PATH:-/opt/feedback_callcenters_data_lake}"
HDFS_NOTEBOOKS="${HDFS_NOTEBOOKS:-/user/data/feedback_callcenters/notebooks}"

echo "Repo: $REPO_ROOT"
echo "Remote path (cluster FS): $REMOTE_PATH"

# Пример: rsync на edge-ноду
# rsync -av --delete \
#   --exclude '.git' --exclude 'data/output' --exclude '.venv' \
#   "$REPO_ROOT/" "user@edge-node:$REMOTE_PATH/"

# Ноутбук в HDFS (опционально)
# hdfs dfs -mkdir -p "$HDFS_NOTEBOOKS"
# hdfs dfs -put -f "$REPO_ROOT/notebooks/feedback_callcenters_export.json" "$HDFS_NOTEBOOKS/"

echo "Раскомментируйте rsync/hdfs команды под вашу инфраструктуру."
echo "После деплоя: импортируйте notebooks/feedback_callcenters_export.json в Zeppelin (Import note)."
