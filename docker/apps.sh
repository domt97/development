#!/usr/bin/env bash
# Builds and runs the OMS services as containers (docker-compose.apps.yml, docs/local-apps.md).
#   ./apps.sh up      build the jars and images from what is checked out, start, wait until healthy
#   ./apps.sh down    stop and remove these containers only; the infrastructure keeps running
# OMS_REPOS: the folder that holds the service repos (default: next to this repo).
set -euo pipefail
self="$(basename "$0")"
cd "$(dirname "$0")"

# Services in docker-compose.apps.yml, with their API and actuator port.
SERVICES="stores-service:8048:9048"
NETWORK="${OMS_INFRA_NETWORK:-docker_default}"
export OMS_REPOS="${OMS_REPOS:-$(cd ../.. && pwd)}"

compose() { docker compose -f docker-compose.apps.yml "$@"; }

up() {
  if ! docker network inspect "$NETWORK" >/dev/null 2>&1; then
    echo "The infrastructure is not running (no network $NETWORK): docker compose up -d first." >&2
    exit 1
  fi
  if [ -z "$(docker ps -q --filter network="$NETWORK" --filter health=healthy --filter expose=5432)" ]; then
    echo "Postgres is not running or not healthy yet in the network $NETWORK: docker compose up -d first." >&2
    exit 1
  fi
  for entry in $SERVICES; do
    name="${entry%%:*}"; ports="${entry#*:}"
    if [ ! -f "$OMS_REPOS/$name/Dockerfile" ]; then
      echo "No $OMS_REPOS/$name/Dockerfile: set OMS_REPOS to the folder with the service repos." >&2
      exit 1
    fi
    # Docker can publish a port that a service started from the IDE also listens on; calls would then reach either one.
    if [ -z "$(docker ps -q --filter "name=^${name}$")" ]; then
      for port in ${ports/:/ }; do
        if lsof -nP -iTCP:"$port" -sTCP:LISTEN >/dev/null 2>&1; then
          echo "Port $port is in use: is $name running in the IDE? Stop it first." >&2
          exit 1
        fi
      done
    fi
  done
  for entry in $SERVICES; do
    name="${entry%%:*}"
    echo "== $name ($(git -C "$OMS_REPOS/$name" branch --show-current))"
    (cd "$OMS_REPOS/$name" && ./gradlew bootJar -q --console=plain)
  done
  compose up -d --build --wait
  compose ps
}

case "${1:-}" in
  up) up ;;
  down) compose down ;;
  *) sed -n '2,5p' "$self"; exit 2 ;;
esac
