#!/usr/bin/env bash
# Milestone 1 check: is the local stack up the way SPEC.md says?
# Run from the repo root after `docker compose up -d`. Prints PASS/FAIL per
# check and exits 1 if any check failed.
set -euo pipefail

cd "$(dirname "$0")/.."

KAFKA_IMAGE="apache/kafka:4.4.0"
failures=0

pass() { echo "PASS $1"; }
fail() { echo "FAIL $1${2:+ ($2)}"; failures=$((failures + 1)); }

# 1. The broker's healthcheck passes.
health=$(docker compose ps kafka --format '{{.Health}}' 2>/dev/null || true)
if [[ "$health" == "healthy" ]]; then pass "kafka is healthy"; else fail "kafka is healthy" "got '${health:-not running}'"; fi

# 2. The topic init container ran and exited cleanly.
init_exit=$(docker compose ps -a kafka-init --format '{{.ExitCode}}' 2>/dev/null || true)
init_state=$(docker compose ps -a kafka-init --format '{{.State}}' 2>/dev/null || true)
if [[ "$init_state" == "exited" && "$init_exit" == "0" ]]; then pass "kafka-init exited 0"; else fail "kafka-init exited 0" "state '${init_state:-missing}', exit '${init_exit:-n/a}'"; fi

# 3. Each topic exists with the partition count from the spec.
check_partitions() {
  local topic=$1 want=$2 got
  got=$(docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
          --bootstrap-server kafka:29092 --describe --topic "$topic" 2>/dev/null \
        | grep -o 'PartitionCount: *[0-9]*' | grep -o '[0-9]*' || true)
  if [[ "$got" == "$want" ]]; then pass "$topic has $want partitions"; else fail "$topic has $want partitions" "got '${got:-none}'"; fi
}
check_partitions transactions 3
check_partitions alerts 3
check_partitions transactions-dlq 1

# 4. Programs on the Mac can reach Kafka on localhost:9092, and the broker
#    advertises an address they can use (localhost, not the container name).
host_list=$(docker run --rm --network host "$KAFKA_IMAGE" \
              /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list 2>/dev/null || true)
if grep -qx transactions <<<"$host_list"; then pass "host listener localhost:9092 works"; else fail "host listener localhost:9092 works"; fi

if [[ $failures -gt 0 ]]; then
  echo "$failures check(s) failed"
  exit 1
fi
echo "All checks passed"
