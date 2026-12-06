import http from 'k6/http';
import { check } from 'k6';

// MANAGED external event over Kafka: ExternalSlowEvent is published through
// the external channel and generates AcceptedAck + SuccessAck back to Kafka.
// Unlike scenario=default (PERSISTED), this exercises the full lifecycle ack
// path, so it is the correct comparison for universal ack batching.
const BASE_URL = __ENV.BASE_URL || 'http://localhost:8081';
const RATE = Number(__ENV.RATE || 100);
const DURATION = __ENV.DURATION || '60s';
const PRE_VUS = Number(__ENV.PRE_VUS || 50);
const MAX_VUS = Number(__ENV.MAX_VUS || 500);
const DELAY_MS = Number(__ENV.DELAY_MS || 0);

export const options = {
  scenarios: {
    managedKafka: {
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
  const response = http.post(
    `${BASE_URL}/api/fixture/events/slow-external?delayMs=${DELAY_MS}`,
  );

  check(response, {
    'publish accepted': (r) => r.status === 200,
  });
}
