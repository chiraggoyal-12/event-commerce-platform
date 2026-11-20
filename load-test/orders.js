// k6 load test: storefront traffic against the running stack.
//
// Each iteration is one shopper: place an order (POST, starts the saga), look up the SKU's stock
// (Redis-cached GET), and poll the order (GET). Orders arrive at a constant rate (open model), so
// slow responses can't throttle the load the way a closed loop of virtual users would.
//
// Realism knobs (all via environment variables, see scripts/load-test.sh):
//   RATE                  orders per second (default 40)
//   DURATION              e.g. 3m (default)
//   PAYMENT_FAILURE_RATE  share of payments the simulator declines (default 0.05). Each decline runs
//                         the compensation path (stock release + cancellation).
// About 1% of orders target SKU-LIMITED (2 units in stock), so the out-of-stock path runs too.
import http from 'k6/http';
import { check, sleep } from 'k6';

const ORDER_URL = __ENV.ORDER_URL || 'http://order-service:8081';
const INVENTORY_URL = __ENV.INVENTORY_URL || 'http://inventory-service:8082';
const PAYMENT_URL = __ENV.PAYMENT_URL || 'http://payment-service:8083';
const RATE = Number(__ENV.RATE || 40);
const DURATION = __ENV.DURATION || '3m';
const PAYMENT_FAILURE_RATE = Number(__ENV.PAYMENT_FAILURE_RATE || 0.05);

const JSON_HEADERS = { 'Content-Type': 'application/json' };
const SKUS = ['SKU-001', 'SKU-002', 'SKU-003', 'SKU-004', 'SKU-005',
              'SKU-006', 'SKU-007', 'SKU-008', 'SKU-009', 'SKU-010'];

export const options = {
  scenarios: {
    storefront: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Math.max(20, RATE),
      maxVUs: Math.max(100, RATE * 5),
    },
  },
  summaryTrendStats: ['avg', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
  // Thresholds make the run fail (exit code 99) if the system degrades. They also make k6 print
  // the per-endpoint latency breakdown in its summary.
  thresholds: {
    http_req_failed: ['rate<0.01'],
    checks: ['rate>0.99'],
    'http_req_duration{name:create_order}': ['p(95)<500'],
    'http_req_duration{name:stock_lookup}': ['p(95)<250'],
    'http_req_duration{name:get_order}': ['p(95)<250'],
  },
};

export function setup() {
  const res = http.put(`${PAYMENT_URL}/api/payments/simulation`,
    JSON.stringify({ mode: 'RANDOM', failureRate: PAYMENT_FAILURE_RATE }), { headers: JSON_HEADERS });
  check(res, { 'payment simulator set to RANDOM': (r) => r.status === 200 });
}

export default function () {
  const sku = Math.random() < 0.01 ? 'SKU-LIMITED' : SKUS[Math.floor(Math.random() * SKUS.length)];
  const order = http.post(`${ORDER_URL}/api/orders`, JSON.stringify({
    customerEmail: `shopper${__VU}@example.com`,
    items: [{ sku: sku, quantity: 1 + Math.floor(Math.random() * 3) }],
  }), { headers: JSON_HEADERS, tags: { name: 'create_order' } });
  check(order, { 'order accepted (202)': (r) => r.status === 202 });

  // A storefront also shows the stock level (served from the Redis cache) and polls the order.
  http.get(`${INVENTORY_URL}/api/products/${sku}`, { tags: { name: 'stock_lookup' } });
  if (order.status === 202) {
    sleep(0.5);
    const status = http.get(`${ORDER_URL}/api/orders/${order.json('id')}`, { tags: { name: 'get_order' } });
    check(status, { 'order readable (200)': (r) => r.status === 200 });
  }
}

export function teardown() {
  http.put(`${PAYMENT_URL}/api/payments/simulation`, JSON.stringify({ mode: 'SUCCESS' }), { headers: JSON_HEADERS });
}
