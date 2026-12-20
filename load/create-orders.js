// Load test for the order API and the asynchronous payment saga.
// Usage: k6 run load/create-orders.js   (see load/README.md for options)
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Trend, Rate } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const RATE = Number(__ENV.RATE || 50); // orders per second at steady state
const DURATION = __ENV.DURATION || '2m';
// Share of orders above the default approval limit (1000.00), i.e. expected to be cancelled.
const DECLINE_SHARE = Number(__ENV.DECLINE_SHARE || 0.1);

// Time from POST until the saga reached PAID or CANCELLED, as seen by a polling client.
const settleTime = new Trend('order_settle_time', true);
const settledInTime = new Rate('order_settled_in_time');

export const options = {
  scenarios: {
    place_orders: {
      executor: 'ramping-arrival-rate',
      startRate: 1,
      timeUnit: '1s',
      preAllocatedVUs: 50,
      maxVUs: 500,
      stages: [
        { target: RATE, duration: '30s' }, // ramp up
        { target: RATE, duration: DURATION }, // steady state
        { target: 0, duration: '15s' }, // ramp down
      ],
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    'http_req_duration{name:create_order}': ['p(95)<300', 'p(99)<800'],
    order_settle_time: ['p(95)<2000'],
    order_settled_in_time: ['rate>0.99'],
  },
};

export default function () {
  const declined = Math.random() < DECLINE_SHARE;
  const payload = JSON.stringify({
    customerId: `load-${__VU}`,
    amount: declined ? 5000 : Number((Math.random() * 200 + 1).toFixed(2)),
    currency: 'EUR',
  });

  const created = http.post(`${BASE_URL}/api/orders`, payload, {
    headers: { 'Content-Type': 'application/json' },
    tags: { name: 'create_order' },
  });
  if (!check(created, { 'order accepted': (r) => r.status === 202 })) {
    return;
  }

  const startedAt = Date.now();
  const orderUrl = `${BASE_URL}/api/orders/${created.json('id')}`;
  const deadline = startedAt + 10_000;
  while (Date.now() < deadline) {
    sleep(0.1);
    const order = http.get(orderUrl, { tags: { name: 'get_order' } });
    const status = order.json('status');
    if (status === 'PAID' || status === 'CANCELLED') {
      settleTime.add(Date.now() - startedAt);
      settledInTime.add(true);
      check(status, { 'saga outcome matches amount': (s) => s === (declined ? 'CANCELLED' : 'PAID') });
      return;
    }
  }
  settledInTime.add(false);
}
