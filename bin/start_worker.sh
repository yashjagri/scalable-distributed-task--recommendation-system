#!/usr/bin/env bash
# Minimal start script for running the Kafka consumer worker on EC2 / systemd.
# - Runs in foreground to allow systemd/journald to capture logs
# - Ensures PYTHONPATH points to the local src folder so imports of `app` work

set -euo pipefail

APP_HOME=${APP_HOME:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}
PYTHONPATH=${PYTHONPATH:-"$APP_HOME/src"}
export PYTHONPATH

if [ -z "${KAFKA_BOOTSTRAP_SERVERS:-}" ]; then
  >&2 echo "WARNING: KAFKA_BOOTSTRAP_SERVERS not set. Default localhost:9092 will be used."
fi

PYTHON=${PYTHON:-python}

# Run worker in foreground (it handles signals for graceful shutdown).
exec "$PYTHON" -m app.entrypoints worker
