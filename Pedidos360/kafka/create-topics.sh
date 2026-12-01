#!/usr/bin/env bash
set -euo pipefail
BROKERS="kafka-1:29092,kafka-2:29092,kafka-3:29092"
echo "Esperando cluster Kafka con los tres brokers..."
for attempt in {1..90}; do
  count=$(kafka-broker-api-versions --bootstrap-server "$BROKERS" 2>/dev/null | grep -c '^kafka-[123]:29092 ' || true)
  if [ "$count" -ge 3 ]; then break; fi
  if [ "$attempt" -eq 90 ]; then echo "No se detectaron los 3 brokers"; exit 1; fi
  sleep 3
done
create_topic() {
  local topic="$1" retention="$2" cleanup="$3"
  kafka-topics --bootstrap-server "$BROKERS" --create --if-not-exists --topic "$topic" --partitions 3 --replication-factor 3 \
    --config "retention.ms=$retention" --config "cleanup.policy=$cleanup" --config "min.insync.replicas=2"
  kafka-topics --bootstrap-server "$BROKERS" --describe --topic "$topic"
}
create_topic "pedidos360.orders.created" 86400000 delete
create_topic "pedidos360.orders.analytics" 3600000 delete
create_topic "pedidos360.orders.analytics.DLT" 604800000 delete
create_topic "pedidos360.orders.created.DLT" 604800000 delete
create_topic "pedidos360.orders.metrics" 86400000 delete
create_topic "pedidos360.load-test" 300000 delete
create_topic "pedidos360.load-test.DLT" 604800000 delete
kafka-configs --bootstrap-server "$BROKERS" --alter --entity-type topics --entity-name pedidos360.load-test \
  --add-config retention.bytes=52428800
echo "Topicos EP5 configurados."
