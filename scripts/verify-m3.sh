#!/usr/bin/env bash
# Milestone 3 check: do the simulator's suspicious transactions land in Postgres?
# Run from the repo root after `docker compose up -d --build`. Prints PASS/FAIL
# per check and exits 1 if any check failed.
set -euo pipefail

cd "$(dirname "$0")/.."

failures=0
pass() { echo "PASS $1"; }
fail() { echo "FAIL $1${2:+ ($2)}"; failures=$((failures + 1)); }

psql_q() { docker compose exec -T postgres psql -U fraud -d fraud -At -c "$1" 2>/dev/null || true; }

# Alerts for one simulator run, as "<id>:<rules>" lines, sorted.
alerts_for() { psql_q "select transaction_id || ':' || array_to_string(rules, ',') from alerts where transaction_id like '$1-%' order by 1"; }

expected_for() { # run id
  printf '%s\n' "$1-big-1:HighAmount" "$1-burst-6:Velocity" "$1-travel-2:CountryChange" "$1-usd-1:HighAmount"
}

# Runs the simulator, then waits up to 30s for its four alerts. Prints what was found.
simulate_and_wait() { # run id
  if ! dotnet run --project src/Fraud.Simulator -- --run "$1" >/dev/null 2>&1; then
    echo "SIMULATOR_FAILED"
    return
  fi
  local found=""
  for _ in $(seq 1 30); do
    found=$(alerts_for "$1")
    [[ "$found" == "$(expected_for "$1")" ]] && break
    sleep 1
  done
  echo "$found"
}

# 1. The worker container is running.
# (milestone 4 runs two replicas; every one of them must be running)
state=$(docker compose ps worker --format '{{.State}}' 2>/dev/null | sort -u | tr '\n' ' ' | sed 's/ $//' || true)
if [[ "$state" == "running" ]]; then pass "worker container is running"; else fail "worker container is running" "got '${state:-missing}'"; fi

# 2-3. The simulator's four suspicious transactions are flagged, by the right rules.
run1="m3-check-$(date +%s)"
found=$(simulate_and_wait "$run1")
if [[ "$found" == "SIMULATOR_FAILED" ]]; then
  fail "simulator sent every transaction"
else
  pass "simulator sent every transaction"
fi
if [[ "$found" == "$(expected_for "$run1")" ]]; then
  pass "exactly the 4 expected alerts are in Postgres"
else
  fail "exactly the 4 expected alerts are in Postgres" "got: $(tr '\n' ' ' <<<"$found")"
fi

# 5. The API rejects a currency it can't convert to CAD.
status=$(curl -s -o /dev/null -w '%{http_code}' -X POST localhost:5080/transactions -H 'content-type: application/json' \
  -d "{\"id\":\"$run1-aud\",\"accountId\":\"acc-aud\",\"amount\":5,\"currency\":\"AUD\",\"country\":\"CA\",\"timestamp\":\"2026-11-27T12:00:00Z\"}" || true)
if [[ "$status" == "400" ]]; then pass "unsupported currency returns 400"; else fail "unsupported currency returns 400" "got $status"; fi

# 6. A poison message doesn't stop the worker: produce bad JSON, then a second run must still be flagged.
#    Only warnings logged after this point count, so an old warning can't make it pass.
since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
sleep 1
if docker compose exec -T kafka sh -c \
     "echo '{not json' | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic transactions" >/dev/null 2>&1; then
  produced=yes
else
  produced=no
fi
run2="m3-poison-$(date +%s)"
found2=$(simulate_and_wait "$run2")
state2=$(docker compose ps worker --format '{{.State}}' 2>/dev/null | sort -u | tr '\n' ' ' | sed 's/ $//' || true)
# From milestone 4 the bad message is dead-lettered rather than skipped.
warned=$(docker compose logs --since "$since" worker 2>/dev/null | grep -cE "Dead-lettered message .*: Unreadable" || true)
[[ "$produced" == "yes" ]] || warned=0
if [[ "$found2" == "$(expected_for "$run2")" && "$state2" == "running" && "${warned:-0}" -gt 0 ]]; then
  pass "worker dead-letters a poison message and keeps flagging"
else
  fail "worker dead-letters a poison message and keeps flagging" "alerts: $(tr '\n' ' ' <<<"$found2")state '$state2', warnings $warned"
fi

# 4. Nothing ordinary was flagged in the first run (normal-*, and 15,000 JPY ≈ 143 CAD).
#    Checked last, after the second run, so a wrongly flagged transaction has had time to arrive.
extra=$(psql_q "select count(*) from alerts where transaction_id like '$run1-normal-%' or transaction_id = '$run1-yen-1'")
if [[ "$extra" == "0" ]]; then pass "no alert for normal or yen transactions"; else fail "no alert for normal or yen transactions" "got ${extra:-?}"; fi

# 7. The worker and API come back by themselves if they crash (e.g. Postgres briefly down at startup).
# (every container of the service: the worker has two replicas from milestone 4)
for svc in worker api; do
  ids=$(docker compose ps -q "$svc" 2>/dev/null || true)
  policy=$( [[ -n "$ids" ]] && docker inspect -f '{{.HostConfig.RestartPolicy.Name}}' $ids 2>/dev/null | sort -u | tr '\n' ' ' | sed 's/ $//' || true)
  if [[ "$policy" == "on-failure" ]]; then pass "$svc restarts on failure"; else fail "$svc restarts on failure" "policy '${policy:-none}'"; fi
done

if [[ $failures -gt 0 ]]; then
  echo "$failures check(s) failed"
  exit 1
fi
echo "All checks passed"
