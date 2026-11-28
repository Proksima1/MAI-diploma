#!/usr/bin/env bash
set -euo pipefail

POSTGRES_PASSWORD="$(od -An -N32 -tx1 /dev/urandom | tr -d '[:space:]')"
export POSTGRES_PASSWORD
exec /usr/local/bin/docker-entrypoint.sh "$@"
