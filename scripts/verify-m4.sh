#!/usr/bin/env bash
# Milestone 4 check: dedupe, dead-lettering, retries through a real Postgres outage,
# and two workers sharing (and handing over) the partitions.
# Run from the repo root after `docker compose up -d --build`. Prints PASS/FAIL per
# check and exits 1 if any check failed. Stops and restarts Postgres and one worker
# (the last step restarts the stopped worker, so a rebalance is still settling at exit).
set -euo pipefail

cd "$(dirname "$0")/.."

failures=0
pass() { echo "PASS $1"; }
fail() { echo "FAIL $1${2:+ ($2)}"; failures=$((failures + 1)); }

psql_q() { docker compose exec -T postgres psql -U fraud -d fraud -At -c "$1" 2>/dev/null || true; }
kafka() { docker compose exec -T kafka "$@"; }

alerts_for() { psql_q "select transaction_id || ':' || array_to_string(rules, ',') from alerts where transaction_id like '$1-%' order by 1"; }
expected_for() { printf '%s\n' "$1-big-1:HighAmount" "$1-burst-6:Velocity" "$1-travel-2:CountryChange" "$1-usd-1:HighAmount"; }

# Runs the simulator and waits up to 30 s for its four alerts; prints what was found.
simulate_and_wait() {
  dotnet run --project src/Fraud.Simulator -- --run "$1" >/dev/null 2>&1 || { echo "SIMULATOR_FAILED"; return; }
  local found=""
  for _ in $(seq 1 30); do
    found=$(alerts_for "$1")
    [[ "$found" == "$(expected_for "$1")" ]] && break
    sleep 1
  done
  echo "$found"
}

# Produces one "key|value" line to `transactions`, bypassing the API.
produce() { # key value
  printf '%s|%s\n' "$1" "$2" | kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 \
    --topic transactions --reader-property parse.key=true --reader-property 'key.separator=|' >/dev/null 2>&1
}

# Waits up to $2 seconds for a DLQ message containing $1 (in key, value or headers); prints the line.
dlq_line() { # needle seconds [topic]
  local topic=${3:-transactions-dlq} line=""
  for _ in $(seq 1 "$2"); do
    line=$(kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic "$topic" \
             --from-beginning --timeout-ms 3000 --formatter-property print.headers=true \
             --formatter-property print.key=true 2>/dev/null | grep -F -- "$1" | tail -1 || true)
    [[ -n "$line" ]] && break
    sleep 1
  done
  echo "$line"
}

dlq_size() { # topic — total messages on it (sum of partition end offsets)
  kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic "$1" 2>/dev/null \
    | awk -F: '{ s += $3 } END { print s + 0 }'
}

workers() { docker compose ps worker --format '{{.Name}}' 2>/dev/null | sort; }

# The partitions in a worker's most recent "fraud-detector assigned" log line, e.g. "0 1".
assigned() { # container
  docker logs "$1" 2>&1 | grep 'fraud-detector assigned' | tail -1 \
    | grep -oE 'transactions\[[0-9]+\]' | grep -oE '[0-9]+' | sort -n | tr '\n' ' ' | sed 's/ $//' || true
}

# Waits up to 30 s until every running worker holds at least one partition and together
# they hold 0 1 2 exactly once (right after startup one worker briefly holds all three).
wait_for_split() {
  local all="" empty
  for _ in $(seq 1 30); do
    all=""; empty=no
    for w in $(workers); do
      a=$(assigned "$w")
      [[ -z "$a" ]] && empty=yes
      all="$all $a"
    done
    if [[ "$empty" == "no" && "$(tr ' ' '\n' <<<"$all" | grep -v '^$' | sort -n | tr '\n' ' ')" == "0 1 2 " ]]; then
      echo ok; return
    fi
    sleep 1
  done
  echo "got:$all"
}

R="m4-$(date +%s)"

# 1. Two worker containers are running.
names=($(workers))  # bash 3.2 on macOS has no mapfile
running=$(docker compose ps worker --format '{{.State}}' 2>/dev/null | grep -c '^running$' || true)
if [[ ${#names[@]} -eq 2 && "$running" == "2" ]]; then pass "two worker containers are running"; else fail "two worker containers are running" "found ${#names[@]}, running $running"; fi

# 2. The fraud-detector group's three partitions are split between them.
split=$(wait_for_split)
a1=$(assigned "${names[0]:-none}"); a2=$(assigned "${names[1]:-none}")
if [[ "$split" == "ok" && -n "$a1" && -n "$a2" ]]; then
  pass "partitions split between workers ([$a1] and [$a2])"
else
  fail "partitions split between workers" "[$a1] and [$a2] ($split)"
fi

# 3. Replaying a processed transaction stores no second alert.
found=$(simulate_and_wait "$R")
if [[ "$found" == "$(expected_for "$R")" ]]; then
  since=$(date -u +%Y-%m-%dT%H:%M:%SZ); sleep 1
  ts=$(psql_q "select to_char(occurred_at at time zone 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') from alerts where transaction_id = '$R-big-1'")
  produce "$R-big" "{\"id\":\"$R-big-1\",\"accountId\":\"$R-big\",\"amount\":15000.00,\"currency\":\"CAD\",\"country\":\"CA\",\"timestamp\":\"$ts\"}"
  skipped=""
  for _ in $(seq 1 15); do
    skipped=$(docker compose logs --since "$since" worker 2>/dev/null | grep -c "Skipping duplicate $R-big-1" || true)
    [[ "${skipped:-0}" -gt 0 ]] && break
    sleep 1
  done
  rows=$(psql_q "select count(*) from alerts where transaction_id = '$R-big-1'")
  if [[ "${skipped:-0}" -gt 0 && "$rows" == "1" ]]; then pass "replayed transaction is skipped, still 1 alert"; else fail "replayed transaction is skipped, still 1 alert" "skip logs $skipped, rows $rows"; fi
else
  fail "replayed transaction is skipped, still 1 alert" "first run's alerts never arrived: $(tr '\n' ' ' <<<"$found")"
fi

# 4. Bad JSON goes straight to the DLQ as Unreadable.
produce "$R-poison" "{not json $R}"
line=$(dlq_line "{not json $R}" 20)
if [[ "$line" == *"dlq-reason:Unreadable"* && "$line" == *"dlq-attempts:0"* ]]; then pass "poison message dead-lettered as Unreadable"; else fail "poison message dead-lettered as Unreadable" "got '${line:-nothing}'"; fi

# 5. A readable but invalid transaction goes to the DLQ as Invalid.
produce "$R-invalid" "{\"id\":\"$R-invalid\",\"accountId\":\"$R-invalid\",\"amount\":10,\"currency\":\"CAD\",\"country\":\"ca\",\"timestamp\":\"2026-11-27T12:00:00Z\"}"
line=$(dlq_line "\"$R-invalid\"" 20)
if [[ "$line" == *"dlq-reason:Invalid"* ]]; then pass "invalid transaction dead-lettered as Invalid"; else fail "invalid transaction dead-lettered as Invalid" "got '${line:-nothing}'"; fi

# 6. Forced failure: with Postgres down, a transaction is tried 3 times then dead-lettered;
#    alerts are never dead-lettered for a transient outage; everything works again afterwards.
alerts_dlq_before=$(dlq_size alerts-dlq)
docker compose stop postgres >/dev/null 2>&1
status=$(curl -s -o /dev/null -w '%{http_code}' -X POST localhost:5080/transactions -H 'content-type: application/json' \
  -d "{\"id\":\"$R-outage\",\"accountId\":\"$R-outage\",\"amount\":15000,\"currency\":\"CAD\",\"country\":\"CA\",\"timestamp\":\"$(date -u +%Y-%m-%dT%H:%M:%SZ)\"}" || true)
line=$(dlq_line "\"$R-outage\"" 30)
# An alert arriving while Postgres is down must wait, not be dead-lettered.
printf '%s|%s\n' "$R-sinkwait" "{\"transactionId\":\"$R-sinkwait\",\"accountId\":\"$R-sinkwait\",\"amount\":20000.00,\"currency\":\"CAD\",\"country\":\"CA\",\"timestamp\":\"2026-11-27T12:00:00+00:00\",\"rules\":[\"HighAmount\"],\"detectedAt\":\"2026-11-27T12:00:01+00:00\"}" \
  | kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic alerts \
      --reader-property parse.key=true --reader-property 'key.separator=|' >/dev/null 2>&1 || true
sleep 5  # let the sink try (and fail) a few times while Postgres is still down
docker compose start postgres >/dev/null 2>&1
docker compose up -d --wait postgres >/dev/null 2>&1 || true
if [[ "$status" == "202" && "$line" == *"dlq-reason:ProcessingFailed"* && "$line" == *"dlq-attempts:3"* ]]; then
  pass "Postgres outage: transaction retried 3 times then dead-lettered"
else
  fail "Postgres outage: transaction retried 3 times then dead-lettered" "POST $status, DLQ '${line:-nothing}'"
fi
R2="$R-after"
found2=$(simulate_and_wait "$R2")
sinkwait=""
for _ in $(seq 1 30); do
  sinkwait=$(psql_q "select count(*) from alerts where transaction_id = '$R-sinkwait'")
  [[ "$sinkwait" == "1" ]] && break
  sleep 1
done
alerts_dlq_after=$(dlq_size alerts-dlq)
if [[ "$found2" == "$(expected_for "$R2")" && "$sinkwait" == "1" && "$alerts_dlq_after" == "$alerts_dlq_before" ]]; then
  pass "after the outage: waiting alert stored, new transactions flagged, nothing in alerts-dlq"
else
  fail "after the outage: waiting alert stored, new transactions flagged, nothing in alerts-dlq" \
    "waiting alert rows '$sinkwait', alerts: $(tr '\n' ' ' <<<"$found2")alerts-dlq $alerts_dlq_before → $alerts_dlq_after"
fi

# 8. Redrive: the outage transaction from check 6 has no alert yet; sending it back from the DLQ
#    gets it flagged, and a second redrive doesn't send it again.
before_redrive=$(psql_q "select count(*) from alerts where transaction_id = '$R-outage'")
out1=$(dotnet run --project src/Fraud.Redrive -- --topic transactions-dlq 2>&1 || true)
flagged=""
for _ in $(seq 1 30); do
  flagged=$(alerts_for "$R" | grep -F "$R-outage:" || true)
  [[ -n "$flagged" ]] && break
  sleep 1
done
out2=$(dotnet run --project src/Fraud.Redrive -- --topic transactions-dlq 2>&1 || true)
if [[ "$before_redrive" == "0" && "$out1" == *"redrive"*"$R-outage"* && "$flagged" == "$R-outage:HighAmount" && "$out2" != *"$R-outage"* ]]; then
  pass "redrive sends the outage transaction back and it gets flagged, once"
else
  fail "redrive sends the outage transaction back and it gets flagged, once" \
    "alert before $before_redrive, after '${flagged:-none}', second run mentions it: $([[ "$out2" == *"$R-outage"* ]] && echo yes || echo no)"
fi

# 7. Rebalance: stop one worker; the other takes all three partitions and keeps going.
if [[ ${#names[@]} -eq 2 ]]; then
  alerts_topic_before=$(dlq_size alerts)   # messages on the alerts topic (the table's primary key would hide re-flags)
  docker stop "${names[1]}" >/dev/null 2>&1
  took=""
  for _ in $(seq 1 30); do
    took=$(assigned "${names[0]}")
    [[ "$took" == "0 1 2" ]] && break
    sleep 1
  done
  R3="$R-solo"
  found3=$(simulate_and_wait "$R3")
  sleep 3  # let any (wrong) re-flagging of earlier transactions show up on the topic
  alerts_topic_after=$(dlq_size alerts)
  new_alerts=$((alerts_topic_after - alerts_topic_before))
  docker start "${names[1]}" >/dev/null 2>&1
  if [[ "$took" == "0 1 2" && "$found3" == "$(expected_for "$R3")" && "$new_alerts" == "4" ]]; then
    pass "one worker stopped: the other takes all partitions, nothing re-flagged"
  else
    fail "one worker stopped: the other takes all partitions, nothing re-flagged" "took [$took], alerts: $(tr '\n' ' ' <<<"$found3")new alert messages $new_alerts (expected 4)"
  fi
else
  fail "one worker stopped: the other takes all partitions, nothing re-flagged" "needs two workers"
fi

if [[ $failures -gt 0 ]]; then
  echo "$failures check(s) failed"
  exit 1
fi
echo "All checks passed"
