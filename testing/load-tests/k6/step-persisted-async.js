import http from 'k6/http';
import { check } from 'k6';

// Fire-and-forget PERSISTED publish over Kafka. Counterpart of
// step-persisted-kafka.js that does NOT block the HTTP thread on publish().join().
const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const RATE = Number(__ENV.RATE || 100);
const DURATION = __ENV.DURATION || '60s';
const PRE_VUS = Number(__ENV.PRE_VUS || 200);
const MAX_VUS = Number(__ENV.MAX_VUS || 4000);

export const options = {
  scenarios: {
    persistedAsync: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: PRE_VUS,
      maxVUs: MAX_VUS,
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
  },
};

export default function () {
  const orderId = __ITER + 1;
  const response = http.post(
    `${BASE_URL}/api/fixture/publish/external-async?orderId=${orderId}&marker=v${__VU}-${__ITER}`,
    null,
    { tags: { scenario: 'persisted-async' } },
  );
  check(response, {
    'status is 200': (r) => r.status === 200,
  });
}
