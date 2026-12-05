import http from 'k6/http';
import { check } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8083';
const RATE = Number(__ENV.RATE || 20);
const DURATION = __ENV.DURATION || '60s';
const DELAY_MS = Number(__ENV.DELAY_MS || 2000);

// Fixtures profile: /api/fixture/events/slow sleeps in the listener. With
// limit=4 and 2000 ms per handler the dispatcher throughput is ~2/s, so a
// constant arrival rate of 20/s pushes the local queue into queue-full.
//
// The dispatcher-side oracles (completion waves, queue-full, REJECT markers)
// come from harness/run_dispatcher_backpressure.py; k6 only provides the
// sustained external load shape.
export const options = {
  scenarios: {
    backpressure: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Number(__ENV.PRE_VUS || 10),
      maxVUs: Number(__ENV.MAX_VUS || 100),
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
  },
};

export default function () {
  const response = http.post(
    `${BASE_URL}/api/fixture/events/slow?delayMs=${DELAY_MS}` +
      `&marker=k6-bp-${__VU}-${__ITER}`,
  );

  check(response, {
    'publish accepted': (r) => r.status === 200,
  });
}
