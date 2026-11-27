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

# 2. The topic init container ran and exited cleanly. It may still be running
#    right after `docker compose up -d`, so give it up to 60 seconds.
for _ in $(seq 1 30); do
  [[ "$(docker compose ps -a kafka-init --format '{{.State}}' 2>/dev/null)" == "running" ]] || break
  sleep 2
done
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
check_partitions alerts-dlq 1

# 4. Programs on the Mac can reach Kafka on 127.0.0.1:9092, and the broker
#    advertises an address they can use (localhost, not the container name).
host_list=$(docker run --rm --network host "$KAFKA_IMAGE" \
              /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --list 2>/dev/null || true)
if grep -qx transactions <<<"$host_list"; then pass "host listener 127.0.0.1:9092 works"; else fail "host listener 127.0.0.1:9092 works"; fi

# 4b. The check above runs inside the Docker VM; this one runs on the Mac
#     itself, the path `dotnet run` will take.
if nc -z 127.0.0.1 9092 >/dev/null 2>&1; then pass "Mac reaches 127.0.0.1:9092"; else fail "Mac reaches 127.0.0.1:9092"; fi

# 4c. Published ports listen on loopback only, so the unauthenticated broker,
#     Postgres (default password) and Kafka UI are not exposed to the network.
check_loopback() {
  local svc=$1 port=$2 bound
  bound=$(docker compose port "$svc" "$port" 2>/dev/null || true)
  if [[ "$bound" == 127.0.0.1:* ]]; then pass "$svc:$port bound to 127.0.0.1"; else fail "$svc:$port bound to 127.0.0.1" "got '${bound:-none}'"; fi
}
check_loopback kafka 9092
check_loopback postgres 5432
check_loopback kafka-ui 8080

# 5. Postgres accepts connections for the fraud database.
if docker compose exec -T postgres pg_isready -U fraud -d fraud >/dev/null 2>&1; then pass "postgres is ready"; else fail "postgres is ready"; fi

# 6. Postgres is reachable from the Mac on host port 5433 (5432 is often
#    taken by a local Postgres install).
if nc -z localhost 5433 >/dev/null 2>&1; then pass "postgres on localhost:5433"; else fail "postgres on localhost:5433"; fi

# 7. Kafka UI is up, connected to the cluster, and sees the three topics.
ui_topics=$(curl -fsS "http://localhost:8085/api/clusters/local/topics" 2>/dev/null \
              | grep -o '"name":"[^"]*"' | cut -d'"' -f4 || true)
missing=""
for t in transactions alerts transactions-dlq; do
  grep -qx "$t" <<<"$ui_topics" || missing="$missing $t"
done
if [[ -z "$missing" ]]; then pass "Kafka UI shows the three topics"; else fail "Kafka UI shows the three topics" "missing:$missing"; fi

if [[ $failures -gt 0 ]]; then
  echo "$failures check(s) failed"
  exit 1
fi
echo "All checks passed"
