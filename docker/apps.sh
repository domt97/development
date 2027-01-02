#!/usr/bin/env bash
# Builds and runs the OMS backend services as containers (docker-compose.apps.yml, docs/local-apps.md).
#   ./apps.sh up [service ...]   build the jars and images from what is checked out, start, wait until healthy; without
#                                names all of them, except those that already run outside Docker (in the IDE)
#   ./apps.sh down               stop and remove these containers only; the infrastructure keeps running
# OMS_REPOS: the folder that holds the service repos (default: next to this repo).
# OMS_SKIP_MEMORY_CHECK=1: start more than three services although Docker has little memory.
set -euo pipefail
self="$(basename "$0")"
cd "$(dirname "$0")"

# Services in docker-compose.apps.yml, with their API and actuator port.
SERVICES="stores-service:8048:9048 inventory-service:8058:9058 order-service:8068:9068 customer-service:8098:9098
  cart-service:8108:9108 auth-service:8088:9088 oms-gateway:8078:9078"
NETWORK="${OMS_INFRA_NETWORK:-docker_default}"
export OMS_REPOS="${OMS_REPOS:-$(cd ../.. && pwd)}"
MIN_MEMORY=9500000000   # what Docker reports when it is set to 10 GB is a little more

compose() { docker compose -f docker-compose.apps.yml "$@"; }
in_docker() { [ -n "$(docker ps -q --filter "name=^$1$")" ]; }
port_used() { lsof -nP -iTCP:"$1" -sTCP:LISTEN >/dev/null 2>&1; }
java_on() { lsof -nP -a -c java -iTCP:"$1" -sTCP:LISTEN >/dev/null 2>&1; }   # not Docker's own listener
fail() { echo "$*" >&2; exit 1; }

up() {
  docker network inspect "$NETWORK" >/dev/null 2>&1 \
    || fail "The infrastructure is not running (no network $NETWORK): docker compose up -d first."
  [ -n "$(docker ps -q --filter network="$NETWORK" --filter health=healthy --filter expose=5432)" ] \
    || fail "Postgres is not running or not healthy yet in the network $NETWORK: docker compose up -d first."
  for wanted in "$@"; do
    known=""
    for entry in $SERVICES; do [ "${entry%%:*}" != "$wanted" ] || known=yes; done
    [ -n "$known" ] || fail "No service $wanted in $self."
  done
  # A client secret changed for Keycloak (git-ignored file, local-data.md) goes to its service too; never the other values.
  if [ -f keycloak/secrets/keycloak.env ]; then
    for key in OMS_GATEWAY_CLIENT_SECRET OMS_AUTH_CLIENT_SECRET OMS_AUTH_ADMIN_CLIENT_SECRET ORDER_SERVICE_CLIENT_SECRET \
               CART_SERVICE_CLIENT_SECRET; do
      line="$(grep "^$key=" keycloak/secrets/keycloak.env | tail -1 || true)"
      [ -z "$line" ] || export "$key=${line#*=}"
    done
  fi

  start=""
  for entry in $SERVICES; do
    IFS=: read -r name api actuator <<< "$entry"
    # Docker can publish a port that a service started from the IDE also listens on; calls would then reach either one.
    if ! in_docker "$name" && port_used "$api"; then
      case " $* " in *" $name "*) fail "Port $api is in use: is $name running in the IDE? Stop it first." ;; esac
      echo "== $name runs outside Docker (port $api): left there, the containers call it on this Mac"
      host="$(echo "$name" | tr 'a-z-' 'A-Z_')_HOST"
      export "$host=host.docker.internal"
      continue
    fi
    if in_docker "$name" && java_on "$api"; then
      fail "$name runs twice, in Docker and in the IDE (port $api): stop one of them (docker stop $name)."
    fi
    if [ $# -gt 0 ]; then
      case " $* " in *" $name "*) ;; *) continue ;; esac
    fi
    in_docker "$name" || ! port_used "$actuator" || fail "Port $actuator is in use, $name needs it."
    [ -f "$OMS_REPOS/$name/Dockerfile" ] \
      || fail "No $OMS_REPOS/$name/Dockerfile: update that repo, or set OMS_REPOS to the folder with the service repos."
    start="$start $name"
  done
  [ -n "$start" ] || fail "Nothing to start: every service runs outside Docker."

  # Short of memory, Linux kills one of the largest processes: the infrastructure (Keycloak, Kafka Connect), not a service.
  count=0
  for entry in $SERVICES; do
    name="${entry%%:*}"
    case " $start " in *" $name "*) count=$((count + 1)) ;; *) if in_docker "$name"; then count=$((count + 1)); fi ;; esac
  done
  if [ "$count" -gt 3 ] && [ "$(docker info --format '{{.MemTotal}}')" -lt "$MIN_MEMORY" ] && [ -z "${OMS_SKIP_MEMORY_CHECK:-}" ]; then
    fail "$count services need Docker to have 10 GB of memory (Docker Desktop, Settings, Resources). Or name up to three: ./$self up stores-service"
  fi

  for name in $start; do
    echo "== $name ($(git -C "$OMS_REPOS/$name" branch --show-current))"
    (cd "$OMS_REPOS/$name" && ./gradlew bootJar -q --console=plain)
  done
  # shellcheck disable=SC2086  # one word per service
  compose build $start
  # Again: the builds take a while, and a service started in the IDE meanwhile would run twice.
  for entry in $SERVICES; do
    IFS=: read -r name api actuator <<< "$entry"
    case " $start " in *" $name "*) ;; *) continue ;; esac
    if java_on "$api" || { ! in_docker "$name" && port_used "$api"; }; then
      fail "$name was started outside Docker meanwhile (port $api): run $self again."
    fi
  done
  # shellcheck disable=SC2086  # one word per service
  compose up -d --wait $start
  compose ps
}

case "${1:-}" in
  up) shift; up "$@" ;;
  down) compose down ;;
  *) sed -n '2,7p' "$self"; exit 2 ;;
esac
