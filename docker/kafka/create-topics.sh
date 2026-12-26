#!/usr/bin/env bash
# Creates the Kafka message topics (topic = message type, ADR 0002 in oms-workspace) before any producer or connector
# needs them: a topic auto-created by the broker gets 1 partition, and adding partitions later moves keys (each
# message's aggregate id: orderId, cartId, productId) to other partitions and breaks their order.
# Not created here: the dead-letter topics <topic>.DLT (each consuming service creates its own) and the Debezium
# heartbeat topics (created by Connect).
#
# Usage (from docker/, the stack running): ./kafka/create-topics.sh
# Idempotent. For an existing topic: wrong partition count → error (never altered); other config → set.
#
# 6 partitions and 14 days are LOCAL values (room for a few consumer instances; two weeks to inspect or replay), and so
# are the compaction settings of MerchantMemberChanged. Production sizing and retention: open question 30 in
# oms-workspace.
set -euo pipefail

PARTITIONS=6
RETENTION_MS=1209600000   # 14 days
TOPICS=(
  # replies (inventory-service outbox, connector inventory-outbox-cdc)
  StockReserved StockReservationRejected StockReservationConfirmed StockReservationConfirmationFailed
  StockReservationReleased StockReservationExpired
  # commands (order-service outbox, connector order-outbox-cdc)
  ReserveStock ConfirmStockReservation ReleaseStockReservation
  # checkout (ADR 0007), key cartId: command from cart-service's outbox (connector cart-outbox-cdc), replies from
  # order-service's outbox (connector order-outbox-cdc)
  PlaceCheckout CheckoutPlaced CheckoutRejected
  # catalog, key productId (stores-service outbox, connector postgres-cdc). Older stacks have them auto-created with
  # 1 partition: recreate them once (docs/connectors.md, *Recreate ProductCreated / ProductUpdated*).
  ProductCreated ProductUpdated
)

# The env overrides stop the CLI from binding the broker's JMX port (JMX_PORT is set on the kafka container).
kt() { docker exec -e JMX_PORT= -e KAFKA_JMX_OPTS= kafka "$@"; }
BOOTSTRAP=kafka:29092

# ensure_topic <topic> <partitions> <key=value> [key=value ...]
# Creates the topic if missing, checks its partition count, and sets each config that differs. Returns 1 on a problem.
ensure_topic() {
  local topic=$1 partitions=$2
  shift 2
  if (( $# == 0 )); then echo "✗ ensure_topic $topic: give at least one config" >&2; return 1; fi
  local cfg create_args=()
  for cfg in "$@"; do
    if [[ "$cfg" == *,* ]]; then echo "✗ $topic: a value with a comma is not supported here: $cfg" >&2; return 1; fi
    create_args+=(--config "$cfg")
  done

  kt kafka-topics --bootstrap-server "$BOOTSTRAP" --create --if-not-exists --topic "$topic" \
    --partitions "$partitions" --replication-factor 1 "${create_args[@]}" >/dev/null \
    || { echo "✗ $topic: create failed" >&2; return 1; }

  local actual
  actual=$(kt kafka-topics --bootstrap-server "$BOOTSTRAP" --describe --topic "$topic" \
    | sed -n 's/.*PartitionCount: *\([0-9]*\).*/\1/p' | head -1)
  if [[ "$actual" != "$partitions" ]]; then
    echo "✗ $topic has $actual partitions, expected $partitions." >&2
    echo "  Never add partitions (keys would move). Locally: stop its producers (the service, and Kafka Connect for outbox" >&2
    echo "  topics) and consumers first, then" >&2
    echo "  docker exec -e JMX_PORT= -e KAFKA_JMX_OPTS= kafka kafka-topics --bootstrap-server $BOOTSTRAP --delete --topic $topic" >&2
    echo "  wait a few seconds (the deletion is asynchronous), and run this script again." >&2
    case "$topic" in
      ProductCreated|ProductUpdated)
        echo "  For $topic follow docs/connectors.md, *Recreate ProductCreated / ProductUpdated*." >&2 ;;
      MerchantMemberChanged)
        echo "  $topic stays empty until stores-service publishes members, so deleting it loses nothing then. Once members" >&2
        echo "  exist, recreate it and run the stores-service admin republish (ADR 0008) to refill it." >&2 ;;
    esac
    return 1
  fi

  local described key want have changes=""
  described=$(kt kafka-configs --bootstrap-server "$BOOTSTRAP" --describe --entity-type topics --entity-name "$topic") \
    || { echo "✗ $topic: describe configs failed" >&2; return 1; }
  for cfg in "$@"; do
    key=${cfg%%=*}
    want=${cfg#*=}
    # Exact key match on the first field ("key=value"), so retention.ms never matches delete.retention.ms.
    have=$(printf '%s\n' "$described" | awk -v k="$key" 'index($1, k "=") == 1 { print substr($1, length(k) + 2); exit }')
    if [[ "$have" != "$want" ]]; then
      kt kafka-configs --bootstrap-server "$BOOTSTRAP" --alter --entity-type topics --entity-name "$topic" \
        --add-config "$cfg" >/dev/null || { echo "✗ $topic: setting $cfg failed" >&2; return 1; }
      changes="$changes, $key set to $want (was ${have:-broker default})"
    else
      changes="$changes, $key $want"
    fi
  done
  echo "✓ $topic: $partitions partitions${changes}"
}

failed=0
for topic in "${TOPICS[@]}"; do
  ensure_topic "$topic" "$PARTITIONS" "retention.ms=$RETENTION_MS" || failed=1
done
# Store membership snapshots (ADR 0008), key memberId, stores-service outbox (connector postgres-cdc). Compacted, so
# the latest snapshot of every member can always be re-read; no retention.ms. Kafka never compacts the active segment:
# segment.ms (10 min) and the dirty ratio are LOCAL values that let compaction run within minutes. Its dead-letter
# topic MerchantMemberChanged.DLT is created by the consuming services, like every DLT.
ensure_topic MerchantMemberChanged "$PARTITIONS" cleanup.policy=compact segment.ms=600000 min.cleanable.dirty.ratio=0.1 \
  || failed=1
exit "$failed"
