import http from 'k6/http';
import exec from 'k6/execution';
import { Counter, Trend } from 'k6/metrics';

const base = __ENV.BASE_URL;
const successes = new Counter('sis4_succeeded');
const successDuration = new Trend('sis4_success_ms', true);
const rejected = new Counter('sis4_rejected');
const timedOut = new Counter('sis4_timed_out');
const otherErrors = new Counter('sis4_other_errors');
const getDuration = new Trend('sis4_get_ms', true);
const listDuration = new Trend('sis4_list_ms', true);
const createDuration = new Trend('sis4_create_ms', true);

export const options = {
  discardResponseBodies: true,
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
  scenarios: {
    fixed_arrivals: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE),
      timeUnit: '1s',
      duration: `${__ENV.SECONDS}s`,
      preAllocatedVUs: Number(__ENV.VUS),
      gracefulStop: '3s',
    },
  },
};

export default function () {
  const iteration = exec.scenario.iterationInTest;
  const operation = iteration % 20;
  const headers = {};
  // A NodePort selects a backend per TCP connection. Let some connections
  // rotate so newly added pods receive load while most requests reuse sockets.
  if (exec.vu.iterationInScenario % 32 === 31) headers.Connection = 'close';
  const params = { headers, tags: {}, timeout: '2s' };
  let response;
  if (operation === 19) {
    params.tags.name = 'CreateImage';
    headers['Content-Type'] = 'application/json';
    headers['Idempotency-Key'] = `${__ENV.TRIAL}-${iteration}`;
    response = http.post(`${base}/v1/images`, JSON.stringify({
      ownerId: 'sis4-bench-writer', caption: 'Create image metadata during the SIS4 load test',
    }), params);
    createDuration.add(response.timings.duration);
  } else if (operation === 18) {
    params.tags.name = 'ListUserImages';
    response = http.get(`${base}/v1/users/sis4-bench-owner/images?limit=20`, params);
    listDuration.add(response.timings.duration);
  } else {
    params.tags.name = 'GetImage';
    response = http.get(`${base}/v1/images/sis4-bench-${iteration % 128 + 1}`, params);
    getDuration.add(response.timings.duration);
  }
  if (response.status >= 200 && response.status < 300) {
    successes.add(1);
    successDuration.add(response.timings.duration);
  }
  else if (response.status === 429) rejected.add(1);
  else if (response.status === 504 || response.error_code === 1050) timedOut.add(1);
  else otherErrors.add(1);
}

export function handleSummary(data) {
  return { [`/out/${__ENV.TRIAL}.json`]: JSON.stringify(data, null, 2) + '\n' };
}
