#!/usr/bin/env bash
# Milestone 2 check: does the containerised API publish to the right partition?
# Run from the repo root after `docker compose up -d --build`. Prints PASS/FAIL
# per check and exits 1 if any check failed.
set -euo pipefail

cd "$(dirname "$0")/.."

API=http://localhost:5080
RUN_ID="m2-check-$(date +%s)"
ACCOUNT=acc-m2
failures=0

pass() { echo "PASS $1"; }
fail() { echo "FAIL $1${2:+ ($2)}"; failures=$((failures + 1)); }

body() { # id amount
  printf '{"id":"%s","accountId":"%s","amount":%s,"currency":"CAD","country":"CA","timestamp":"2026-11-27T12:00:00Z"}' "$1" "$ACCOUNT" "$2"
}
post() { # id amount -> prints "<status> <response body>"
  local out status
  out=$(curl -s -w $'\n%{http_code}' -X POST "$API/transactions" -H 'content-type: application/json' -d "$(body "$1" "$2")" 2>/dev/null || true)
  status=${out##*$'\n'}
  echo "${status:-000} ${out%$'\n'*}"
}
field() { grep -o "\"$1\":[0-9]*" <<<"$2" | cut -d: -f2 || true; }

# 1. The api container is running.
state=$(docker compose ps api --format '{{.State}}' 2>/dev/null || true)
if [[ "$state" == "running" ]]; then pass "api container is running"; else fail "api container is running" "got '${state:-missing}'"; fi

# 2. Its port listens on loopback only.
bound=$(docker compose port api 8080 2>/dev/null || true)
if [[ "$bound" == "127.0.0.1:5080" ]]; then pass "api bound to 127.0.0.1:5080"; else fail "api bound to 127.0.0.1:5080" "got '${bound:-none}'"; fi

# 3. A valid POST is accepted. The API may still be starting, so retry briefly.
for _ in $(seq 1 15); do
  read -r status resp <<<"$(post "$RUN_ID-a" 125.50)"
  [[ "$status" == "000" ]] || break
  sleep 2
done
partition=$(field partition "$resp"); offset=$(field offset "$resp")
if [[ "$status" == "202" && -n "$partition" && -n "$offset" ]]; then
  pass "valid POST returns 202 with partition $partition offset $offset"
else
  fail "valid POST returns 202 with partition and offset" "got $status $resp"
fi

# 4. The message is in Kafka at that partition/offset, keyed by account id.
if [[ -n "$partition" && -n "$offset" ]]; then
  line=$(docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
           --bootstrap-server kafka:29092 --topic transactions \
           --partition "$partition" --offset "$offset" --max-messages 1 \
           --formatter-property print.key=true --timeout-ms 10000 2>/dev/null || true)
  if [[ "$line" == "$ACCOUNT"* && "$line" == *"\"$RUN_ID-a\""* ]]; then
    pass "message is on partition $partition keyed by $ACCOUNT"
  else
    fail "message is on partition $partition keyed by $ACCOUNT" "got '${line:-nothing}'"
  fi
else
  fail "message is on the reported partition" "no partition/offset to check"
fi

# 5. A second transaction for the same account lands on the same partition.
read -r status2 resp2 <<<"$(post "$RUN_ID-b" 10)"
partition2=$(field partition "$resp2")
if [[ "$status2" == "202" && -n "$partition" && "$partition2" == "$partition" ]]; then
  pass "same account, same partition ($partition2)"
else
  fail "same account, same partition" "first '${partition:-none}', second $status2 '${partition2:-none}'"
fi

# 6. An invalid POST is rejected.
read -r status3 _ <<<"$(post "$RUN_ID-c" -1)"
if [[ "$status3" == "400" ]]; then pass "invalid POST returns 400"; else fail "invalid POST returns 400" "got $status3"; fi

if [[ $failures -gt 0 ]]; then
  echo "$failures check(s) failed"
  exit 1
fi
echo "All checks passed"
