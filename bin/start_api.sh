#!/usr/bin/env bash
# Minimal start script for the API suitable for EC2 / systemd.
# - Exports PYTHONPATH so the local `src` package is importable
# - Runs the entrypoint in the foreground so systemd captures stdout/stderr
# - Recommended usage: install this script under /opt/recommendation/bin and point systemd ExecStart to it

set -euo pipefail

# If the deploy layout sets APP_HOME, use that; otherwise assume repository root and src is relative
APP_HOME=${APP_HOME:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}
PYTHONPATH=${PYTHONPATH:-"$APP_HOME/src"}
export PYTHONPATH

# Optional environment validation: warn if some critical variables are missing
if [ -z "${DATABASE_URL:-}" ]; then
  >&2 echo "WARNING: DATABASE_URL not set. Default in app.db may be used; set DATABASE_URL for production."
fi

if [ -z "${KAFKA_BOOTSTRAP_SERVERS:-}" ]; then
  >&2 echo "WARNING: KAFKA_BOOTSTRAP_SERVERS not set. Default localhost:9092 will be used."
fi

# Allow overriding python executable via PYTHON env var
PYTHON=${PYTHON:-python}

# Run in foreground so systemd can supervise and collect logs
exec "$PYTHON" -m app.entrypoints api
