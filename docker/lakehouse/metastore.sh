#!/usr/bin/env bash
set -euo pipefail

# Compose waits for Postgres. Reuse its initialized schema on later starts.
if ! "$HIVE_HOME/bin/schematool" -dbType postgres -info; then
    "$HIVE_HOME/bin/schematool" -dbType postgres -initSchema
fi

exec "$HIVE_HOME/bin/hive" --service metastore
