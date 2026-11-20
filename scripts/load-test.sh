#!/usr/bin/env bash
# Drive realistic order traffic through the running stack so Grafana (and the k6 summary) show real
# P95/P99 numbers.
#
#   scripts/load-test.sh                      # 40 orders/s for 3 minutes
#   RATE=60 DURATION=5m scripts/load-test.sh
#   PAYMENT_FAILURE_RATE=0.2 scripts/load-test.sh   # more declines -> more compensations
#
# k6 runs in a container on the compose network (nothing to install). Its client-side numbers
# therefore exclude the host's port-forwarding overhead, matching what the services measure.
# The summary is also saved under load-test/results/ (git-ignored).
set -euo pipefail
cd "$(dirname "$0")/.."

export RATE=${RATE:-40} DURATION=${DURATION:-3m} PAYMENT_FAILURE_RATE=${PAYMENT_FAILURE_RATE:-0.05}

if ! docker compose ps order-service --format '{{.Health}}' 2>/dev/null | grep -q healthy; then
  echo "The stack isn't running. Start it first: docker compose up -d --build --wait" >&2
  exit 1
fi

mkdir -p load-test/results
out="load-test/results/$(date +%Y%m%d-%H%M%S)-rate${RATE}-${DURATION}.txt"
start_ms=$(( ($(date +%s) - 10) * 1000 ))   # -10s: include a pre-run scrape so counts are exact
echo "Load test: ${RATE} orders/s for ${DURATION}, payment decline rate ${PAYMENT_FAILURE_RATE}"
echo "Watch it live: http://localhost:3000  (Commerce Platform dashboard)"

set +e
docker compose run --rm -T k6 2>&1 | tee "$out"
status=${PIPESTATUS[0]}
set -e

end_ms=$(( ($(date +%s) + 15) * 1000 ))   # +15s so the dashboard includes the last scrape and drain
echo
echo "Summary saved to $out"
echo "Dashboard for exactly this run (stat panels then show this run's P95/P99):"
echo "  http://localhost:3000/d/commerce-platform/commerce-platform?from=${start_ms}&to=${end_ms}&refresh="
if [ "$status" -ne 0 ]; then
  echo "k6 exited with status $status (99 = a threshold was crossed; see the summary above)." >&2
fi
exit "$status"
