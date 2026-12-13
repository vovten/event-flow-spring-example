import http from 'k6/http';
import { check } from 'k6';

// PERSISTED external event over Kafka, published from FixtureController.
// POST /api/fixture/publish/external -> ExternalOrderCreatedEvent (lifecycle=PERSISTED,
// channels=[ExternalEventChannel]) through publisher.prepare(...).publish().join().
// The controller has NO @Transactional, so this is the clean counterpart to
// /events/slow-external (MANAGED): same controller shape, same channel, same
// transport -- only the lifecycle policy differs.
const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const RATE = Number(__ENV.RATE || 100);
const DURATION = __ENV.DURATION || '60s';
const PRE_VUS = Number(__ENV.PRE_VUS || 50);
const MAX_VUS = Number(__ENV.MAX_VUS || 500);

export const options = {
  scenarios: {
    persistedKafka: {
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
  const marker = `ab-${__VU}-${__ITER}`;
  const response = http.post(
    `${BASE_URL}/api/fixture/publish/external?orderId=${orderId}&marker=${marker}`,
  );

  check(response, {
    'publish accepted': (r) => r.status === 200,
  });
}
