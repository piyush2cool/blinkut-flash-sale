import http from 'k6/http';
import { check } from 'k6';
import { Counter, Gauge } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const STORE_ID = __ENV.STORE_ID || 'festival-store';
const PRODUCT_ID = __ENV.PRODUCT_ID || 'flash-product';
const STOCK = Number(__ENV.STOCK || 50000);
const USERS = Number(__ENV.USERS || 5000);
const TARGET_RPS = Number(__ENV.TARGET_RPS || 3000);
const DURATION = __ENV.DURATION || '30s';

const oversellCount = new Gauge('oversell_count');
const successfulReservations = new Counter('successful_reservations');
const soldOutResponses = new Counter('sold_out_responses');
const throttledResponses = new Counter('throttled_responses');
const unexpectedResponses = new Counter('unexpected_responses');

http.setResponseCallback(http.expectedStatuses(200, 409, 429));

export const options = {
  scenarios: {
    flash_sale: {
      executor: 'constant-arrival-rate',
      rate: TARGET_RPS,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Number(__ENV.PREALLOCATED_VUS || 1000),
      maxVUs: Number(__ENV.MAX_VUS || 5000),
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.05'],
    http_req_duration: ['p(95)<500'],
    oversell_count: ['max==0'],
  },
};

export function setup() {
  const response = http.post(
    `${BASE_URL}/api/eval/setup`,
    JSON.stringify({
      store_id: STORE_ID,
      product_id: PRODUCT_ID,
      stock: STOCK,
      users: USERS,
    }),
    { headers: { 'Content-Type': 'application/json' } },
  );
  check(response, { 'evaluation seed succeeded': (res) => res.status === 200 });
  if (response.status !== 200) {
    throw new Error(`evaluation setup failed: HTTP ${response.status}: ${response.body}`);
  }
  return { users: response.json('users') };
}

export default function (data) {
  const user = data.users[(__VU - 1) % data.users.length];
  const response = http.post(
    `${BASE_URL}/api/cart/reserve`,
    JSON.stringify({ store_id: STORE_ID, product_id: PRODUCT_ID, qty: 1 }),
    {
      headers: {
        Authorization: `Bearer ${user.token}`,
        'Content-Type': 'application/json',
      },
      tags: { route: 'reserve' },
    },
  );
  if (response.status === 200) {
    successfulReservations.add(1);
    check(response, {
      'reservation ID returned': (res) => Boolean(res.json('reservation_id')),
    });
  } else if (response.status === 409) {
    soldOutResponses.add(1);
  } else if (response.status === 429) {
    throttledResponses.add(1);
    check(response, {
      '429 includes Retry-After': (res) => Boolean(res.headers['Retry-After']),
    });
  } else {
    unexpectedResponses.add(1);
    check(response, {
      'only sold-out or explicitly shed responses': () => false,
    });
  }
}

export function teardown(data) {
  const user = data.users[0];
  const response = http.get(
    `${BASE_URL}/api/eval/summary/${STORE_ID}/${PRODUCT_ID}`,
    { headers: { Authorization: `Bearer ${user.token}` } },
  );
  check(response, { 'inventory invariant endpoint succeeded': (res) => res.status === 200 });
  if (response.status !== 200) {
    throw new Error(`inventory summary failed: HTTP ${response.status}: ${response.body}`);
  }
  const stock = Number(response.json('stock'));
  const reserved = Number(response.json('reserved'));
  const sold = Number(response.json('sold'));
  const oversell = Math.max(0, reserved + sold - stock);
  oversellCount.add(oversell);
  if (oversell !== 0) {
    throw new Error(`oversell detected: ${oversell}`);
  }
}

export function handleSummary(data) {
  const summary = {
    requests_per_second: data.metrics.http_reqs?.values.rate ?? null,
    p95_ms: data.metrics.http_req_duration?.values['p(95)'] ?? null,
    error_rate: data.metrics.http_req_failed?.values.rate ?? null,
    successful_reservations: data.metrics.successful_reservations?.values.count ?? 0,
    sold_out_responses: data.metrics.sold_out_responses?.values.count ?? 0,
    throttled_responses: data.metrics.throttled_responses?.values.count ?? 0,
    unexpected_responses: data.metrics.unexpected_responses?.values.count ?? 0,
    oversell_count: data.metrics.oversell_count?.values.max ?? null,
  };
  return {
    stdout: `${JSON.stringify(summary, null, 2)}\n`,
    'load/summary.json': `${JSON.stringify(summary, null, 2)}\n`,
  };
}
