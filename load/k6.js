import http from 'k6/http';
import { check } from 'k6';
import { Rate, Trend } from 'k6/metrics';

const RATE = parseInt(__ENV.RATE || '10', 10);
const DURATION = __ENV.DURATION || '30s';
const ITEMS = parseInt(__ENV.ITEMS || '1000', 10);
const BASE_URL = __ENV.BASE_URL || 'http://host.docker.internal:8000';

const successfulRequestDuration = new Trend('successful_request_duration', true);
const successfulRequests = new Rate('successful_requests');

export const options = {
  scenarios: {
    simple_predict: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Math.max(20, RATE),
      maxVUs: Math.max(100, RATE * 10),
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.001'],
    'successful_request_duration': ['p(99)<1000'],
    successful_requests: ['rate>0.999'],
  },
};

export default function () {
  const itemId = Math.floor(Math.random() * ITEMS) + 1;
  const response = http.post(
    `${BASE_URL}/simple_predict`,
    JSON.stringify({ item_id: itemId }),
    { headers: { 'Content-Type': 'application/json' } },
  );
  check(response, { 'status is 200': (r) => r.status === 200 });
  const success = response.status >= 200 && response.status < 300;
  successfulRequests.add(success ? 1 : 0);
  if (success) {
    successfulRequestDuration.add(response.timings.duration);
  }
}
