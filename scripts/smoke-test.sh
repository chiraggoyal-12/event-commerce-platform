#!/usr/bin/env bash
# End-to-end checks against a running stack (`docker compose up -d --build --wait`). Every check is
# an assertion: any failure makes the script exit non-zero.
#   1) happy path               -> CONFIRMED, reservation COMMITTED, payment SUCCEEDED, one email
#   2) out of stock             -> CANCELLED, no reservation, one email
#   3) payment failure (saga)   -> CANCELLED, reservation RELEASED (compensation), one email
#   4) duplicate delivery       -> the exact same OrderConfirmed redelivered twice changes nothing;
#                                  Redis (fast path) catches both copies
#   5) DLQ                      -> payment TIMEOUT: retries, lands in the DLT, replay -> CONFIRMED
#   6) stock-lookup cache       -> re-read is a Redis hit with a TTL; a stock change evicts it
#   7) Redis outage             -> with Redis stopped, dedup, lookups and new orders still work
#   8) observability            -> Prometheus scrapes every target, the custom timers exist, Grafana
#                                  serves the provisioned dashboard and its datasource answers
# SKIP_DLQ=1 skips step 5 (~20s); SKIP_REDIS_OUTAGE=1 skips step 7. Steps 4, 6 and 7 use
# `docker compose` (Kafka CLI / redis-cli / stopping Redis).
set -uo pipefail
export MSYS_NO_PATHCONV=1   # Git Bash on Windows: don't rewrite /opt/... paths passed to docker

ORDER_URL=${ORDER_URL:-http://localhost:8081}
INVENTORY_URL=${INVENTORY_URL:-http://localhost:8082}
PAYMENT_URL=${PAYMENT_URL:-http://localhost:8083}
NOTIFY_URL=${NOTIFY_URL:-http://localhost:8084}
PROM_URL=${PROM_URL:-http://localhost:9090}
GRAFANA_URL=${GRAFANA_URL:-http://localhost:3000}
PAYMENT_DLT=payment.requested-payment-service-dlt
CACHE_TTL_MAX=${CACHE_TTL_MAX:-60}

# ---------------------------------------------------------------- helpers
# Pick a Python that actually runs: on Windows `python3` is often missing or a Store stub, while
# on many Linux/macOS hosts only `python3` exists.
PY=""
for candidate in python3 python py; do
  if command -v "$candidate" >/dev/null 2>&1 && "$candidate" -c 'import json' >/dev/null 2>&1; then
    PY=$candidate; break
  fi
done
[ -n "$PY" ] || { echo "Python 3 is required for JSON parsing"; exit 2; }

# jq-lite: `curl ... | jget 'd["status"]'` evaluates a Python expression on the parsed JSON `d`.
# Output is forced to UTF-8 so Windows consoles don't choke on non-ASCII payloads.
jget() {
  PYTHONIOENCODING=utf-8 "$PY" -c "import sys,json
try: d=json.load(sys.stdin)
except Exception: d=None
try: print($1)
except Exception: print('')"
}

# metric <serviceUrl> <prometheus_name> [label substrings...] -> integer sum of matching samples
metric() {
  local url=$1 name=$2; shift 2
  curl -sf "$url/actuator/prometheus" | PYTHONIOENCODING=utf-8 "$PY" -c "
import sys
name, labels = sys.argv[1], sys.argv[2:]
total = 0.0
for line in sys.stdin:
    if (line.startswith(name + '{') or line.startswith(name + ' ')) and all(l in line for l in labels):
        total += float(line.rsplit(' ', 1)[1])
print(int(total))" "$name" "$@"
}

failures=0
pass() { echo "  ✔ $*"; }
fail() { echo "  ✘ $*"; failures=$((failures + 1)); }
assert_eq() { # assert_eq <description> <expected> <actual>
  if [ "$2" = "$3" ]; then pass "$1: $3"; else fail "$1: expected '$2' but was '$3'"; fi
}
assert_gt() { # assert_gt <description> <threshold> <actual>
  if [ "${3:-0}" -gt "$2" ] 2>/dev/null; then pass "$1: $3 (> $2)"; else fail "$1: expected > $2 but was '$3'"; fi
}

place_order() { # place_order <sku> <qty>  -> prints order id
  curl -sf -X POST "$ORDER_URL/api/orders" -H 'Content-Type: application/json' \
    -d "{\"customerEmail\":\"demo@example.com\",\"items\":[{\"sku\":\"$1\",\"quantity\":$2}]}" | jget 'd["id"]'
}

order_status() { curl -sf "$ORDER_URL/api/orders/$1" | jget 'd["status"]'; }
# A 404 is a ProblemDetail whose numeric "status" must not be mistaken for a reservation status.
reservation_status() { curl -s "$INVENTORY_URL/api/reservations/$1" | jget '(d.get("orderId") and d["status"]) or "NONE"'; }
payment_status() { curl -s "$PAYMENT_URL/api/payments/$1" | jget 'd.get("status") if d else "NONE"'; }
notification_types() { curl -sf "$NOTIFY_URL/api/notifications?orderId=$1" | jget '",".join(n["eventType"] for n in d)'; }
dlt_count() { curl -sf "$PAYMENT_URL/admin/dlq" | jget "sum(t['messageCount'] for t in d if t['topic']=='$PAYMENT_DLT')"; }
redis_cli() { docker compose exec -T redis redis-cli "$@" 2>/dev/null | tr -d '\r'; }

wait_for() { # wait_for <description> <expected> <timeoutSec> <command...>
  local desc=$1 expected=$2 deadline=$(( $(date +%s) + $3 )) actual=""
  shift 3
  while [ "$(date +%s)" -lt "$deadline" ]; do
    actual=$("$@")
    [ "$actual" = "$expected" ] && break
    sleep 0.5
  done
  assert_eq "$desc" "$expected" "$actual"
}

set_payment_mode() {
  curl -sf -X PUT "$PAYMENT_URL/api/payments/simulation" -H 'Content-Type: application/json' -d "{\"mode\":\"$1\"}" >/dev/null
}

REDIS_STOPPED=0
cleanup() {
  set_payment_mode SUCCESS || true
  if [ "$REDIS_STOPPED" = 1 ]; then docker compose start redis >/dev/null 2>&1 || true; fi
}
trap cleanup EXIT

have_compose() { command -v docker >/dev/null 2>&1 && docker compose ps kafka >/dev/null 2>&1; }

# redeliver <console-consumer line> <times>: re-publish a captured record (headers, key, value) as-is
redeliver() {
  local line=$1 times=$2 payload="" i
  for i in $(seq 1 "$times"); do payload+="$line"$'\n'; done
  printf '%s' "$payload" | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
      --bootstrap-server localhost:9092 --topic order.confirmed \
      --property parse.headers=true --property parse.key=true >/dev/null 2>&1
}

# ---------------------------------------------------------------- 1) happy path
echo "1) Happy path: SKU-001 x2"
set_payment_mode SUCCESS
happy=$(place_order SKU-001 2)
wait_for "order $happy" CONFIRMED 20 order_status "$happy"
wait_for "reservation" COMMITTED 10 reservation_status "$happy"
assert_eq "payment" SUCCEEDED "$(payment_status "$happy")"
wait_for "notifications" OrderConfirmed 10 notification_types "$happy"

# ---------------------------------------------------------------- 2) out of stock
echo "2) Out of stock: SKU-LIMITED x999 (nothing reserved, so nothing to compensate)"
oos=$(place_order SKU-LIMITED 999)
wait_for "order $oos" CANCELLED 20 order_status "$oos"
assert_eq "reservation" NONE "$(reservation_status "$oos")"
wait_for "notifications" OrderCancelled 10 notification_types "$oos"

# ---------------------------------------------------------------- 3) payment failure -> compensation
echo "3) Payment failure: SKU-002 x1 with FAILURE mode -> stock must be released"
set_payment_mode FAILURE
pf=$(place_order SKU-002 1)
wait_for "order $pf" CANCELLED 20 order_status "$pf"
wait_for "reservation (compensated)" RELEASED 10 reservation_status "$pf"
assert_eq "payment" FAILED "$(payment_status "$pf")"
wait_for "notifications" OrderCancelled 10 notification_types "$pf"
set_payment_mode SUCCESS

# ---------------------------------------------------------------- 4) duplicate delivery
echo "4) Duplicate delivery: re-publish the exact OrderConfirmed of order $happy twice"
original=""
if have_compose; then
  original=$(docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
      --bootstrap-server localhost:9092 --topic order.confirmed --from-beginning --timeout-ms 8000 \
      --property print.headers=true --property print.key=true 2>/dev/null | grep -F "\"orderId\":\"$happy\"" | head -1)
  if [ -z "$original" ]; then
    fail "could not find the original OrderConfirmed for $happy on order.confirmed"
  else
    echo "  eventId: $(printf '%s' "$original" | grep -o '"eventId":"[^"]*"' | cut -d'"' -f4)"
    fast_n=$(metric "$NOTIFY_URL" commerce_idempotency_fastpath_total 'consumer="order.confirmed"' 'result="hit"')
    fast_i=$(metric "$INVENTORY_URL" commerce_idempotency_fastpath_total 'consumer="order.confirmed"' 'result="hit"')
    redeliver "$original" 2
    sleep 5
    assert_eq "notifications after 2 redeliveries" OrderConfirmed "$(notification_types "$happy")"
    assert_eq "reservation after 2 redeliveries" COMMITTED "$(reservation_status "$happy")"
    assert_eq "notification: duplicates caught by the Redis fast path" "$((fast_n + 2))" \
        "$(metric "$NOTIFY_URL" commerce_idempotency_fastpath_total 'consumer="order.confirmed"' 'result="hit"')"
    assert_eq "inventory: duplicates caught by the Redis fast path" "$((fast_i + 2))" \
        "$(metric "$INVENTORY_URL" commerce_idempotency_fastpath_total 'consumer="order.confirmed"' 'result="hit"')"
  fi
else
  fail "docker compose not available; cannot run the duplicate-delivery check"
fi

# ---------------------------------------------------------------- 5) DLQ
if [ "${SKIP_DLQ:-0}" != "1" ]; then
  echo "5) DLQ: payment gateway TIMEOUT -> retries with backoff -> $PAYMENT_DLT -> replay"
  before=$(dlt_count); before=${before:-0}
  set_payment_mode TIMEOUT
  stuck=$(place_order SKU-003 1)
  wait_for "order $stuck while gateway times out" PAYMENT_PENDING 20 order_status "$stuck"
  wait_for "DLT message count" "$((before + 1))" 60 dlt_count
  assert_eq "order still waiting (no payment recorded)" PAYMENT_PENDING "$(order_status "$stuck")"

  set_payment_mode SUCCESS
  position=$(curl -sf "$PAYMENT_URL/admin/dlq/$PAYMENT_DLT?limit=1000" \
      | jget "[f\"{m['partition']}/{m['offset']}\" for m in d if '$stuck' in (m['payload'] or '')][-1]")
  echo "  replaying $PAYMENT_DLT message at partition/offset $position"
  curl -sf -X POST "$PAYMENT_URL/admin/dlq/$PAYMENT_DLT/replay/$position" >/dev/null || fail "replay request failed"
  wait_for "order $stuck after replay" CONFIRMED 20 order_status "$stuck"
  wait_for "notifications" OrderConfirmed 10 notification_types "$stuck"
fi

# ---------------------------------------------------------------- 6) stock-lookup cache
CACHE_SKU=SKU-004
CACHE_KEY="cache:inventory-service:products::$CACHE_SKU"
available() { curl -sf "$INVENTORY_URL/api/products/$CACHE_SKU" | jget 'd["availableQuantity"]'; }
cache_gets() { metric "$INVENTORY_URL" cache_gets_total 'cache="products"' "result=\"$1\""; }

echo "6) Stock-lookup cache: re-read of $CACHE_SKU is a Redis hit; a stock change evicts the entry"
available >/dev/null                                   # warm-up (miss, or hit if cached recently)
h0=$(cache_gets hit); m0=$(cache_gets miss)
stock_before=$(available)
assert_eq "re-read served from cache (hits/misses)" "$((h0 + 1))/$m0" "$(cache_gets hit)/$(cache_gets miss)"
if have_compose; then
  ttl=$(redis_cli TTL "$CACHE_KEY")
  if [ "${ttl:-0}" -ge 1 ] 2>/dev/null && [ "$ttl" -le "$CACHE_TTL_MAX" ]; then
    pass "cache entry $CACHE_KEY has TTL ${ttl}s (<= ${CACHE_TTL_MAX}s)"
  else
    fail "cache entry TTL: expected 1..${CACHE_TTL_MAX}s, got '$ttl'"
  fi
fi
co=$(place_order "$CACHE_SKU" 3)
wait_for "order $co" CONFIRMED 20 order_status "$co"
m1=$(cache_gets miss)
wait_for "availableQuantity after reserving 3 (fresh, not stale)" "$((stock_before - 3))" 10 available
assert_gt "cache misses after the write (entry was evicted, re-read hit Postgres)" "$m1" "$(cache_gets miss)"

# ---------------------------------------------------------------- 7) Redis outage
if [ "${SKIP_REDIS_OUTAGE:-0}" != "1" ] && have_compose; then
  echo "7) Redis outage: stop Redis; dedup, stock lookups and new orders must keep working via Postgres"
  docker compose stop redis >/dev/null 2>&1 && REDIS_STOPPED=1
  err0=$(metric "$NOTIFY_URL" commerce_idempotency_fastpath_total 'result="error"')
  pg0=$(metric "$NOTIFY_URL" commerce_events_duplicates_total 'consumer="order.confirmed"' 'detected_by="postgres"')
  if [ -n "$original" ]; then
    redeliver "$original" 1
    sleep 5
    assert_eq "notifications after a redelivery with Redis down" OrderConfirmed "$(notification_types "$happy")"
    assert_gt "fast-path errors (failed open, no exception surfaced)" "$err0" \
        "$(metric "$NOTIFY_URL" commerce_idempotency_fastpath_total 'result="error"')"
    assert_eq "duplicate caught by Postgres instead" "$((pg0 + 1))" \
        "$(metric "$NOTIFY_URL" commerce_events_duplicates_total 'consumer="order.confirmed"' 'detected_by="postgres"')"
  fi
  lookup=$(available)
  if [ -n "$lookup" ] && [ "$lookup" -eq "$lookup" ] 2>/dev/null; then
    pass "stock lookup still served from Postgres: availableQuantity=$lookup"
  else
    fail "stock lookup failed with Redis down: '$lookup'"
  fi
  ro=$(place_order SKU-005 1)
  wait_for "new order $ro with Redis down" CONFIRMED 30 order_status "$ro"
  docker compose start redis >/dev/null 2>&1 && REDIS_STOPPED=0
  wait_for "Redis back up" PONG 30 redis_cli ping
fi

# ---------------------------------------------------------------- 8) observability
echo "8) Observability: Prometheus scrapes everything, Grafana serves the provisioned dashboard"
down=$(curl -sf "$PROM_URL/api/v1/targets"     | jget "','.join(t['labels']['instance'] for t in d['data']['activeTargets'] if t['health'] != 'up') or 'none'")
assert_eq "Prometheus targets not up" none "$down"
timers=$(curl -sf "$PROM_URL/api/v1/query" --data-urlencode     'query=count(count by (__name__) ({__name__=~"commerce_order_creation_seconds_count|commerce_order_e2e_seconds_count|commerce_kafka_consumer_processing_seconds_count"}))'     | jget "d['data']['result'][0]['value'][1]")
assert_eq "custom timers scraped (creation, e2e, consumer processing)" 3 "$timers"
assert_eq "Grafana dashboard provisioned" "Commerce Platform"     "$(curl -sf "$GRAFANA_URL/api/dashboards/uid/commerce-platform" | jget "d['dashboard']['title']")"
targets_up=$(curl -sf -X POST "$GRAFANA_URL/api/ds/query" -H 'Content-Type: application/json'     -d '{"from":"now-5m","to":"now","queries":[{"refId":"A","datasource":{"type":"prometheus","uid":"prometheus"},"expr":"sum(up)","instant":true}]}'     | jget "int(d['results']['A']['frames'][0]['data']['values'][1][0])")
assert_eq "Prometheus queried through Grafana's datasource (targets up)" 6 "$targets_up"

echo
if [ "$failures" -eq 0 ]; then
  echo "All checks passed."
else
  echo "$failures check(s) FAILED."
  exit 1
fi
