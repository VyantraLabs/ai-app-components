// Scenario 3: fairness. Tenant t01 floods the bulk queue with FLOOD_JOBS translation jobs; after SMALL_START_S tenant t02 submits one job at a time
// (SMALL_JOBS in a row) and waits for each. bench_latency is the small tenant's submit-to-completed time. run.sh runs it twice, with
// fairness on and off (Temporal matching.enableFairness and the per-tenant job cap, see README), naming the variant with NAME.
import { sleep } from 'k6';
import { Trend } from 'k6/metrics';
import { RUN, env, errors, failedRate, latency, num, submit, summaryOf, summaryOptions, token, translationBody, waitJob } from './lib.js';

const floodTotal = new Trend('bench_flood_total_ms', true);
const FLOOD = num('FLOOD_JOBS', 60), SMALL = num('SMALL_JOBS', 5), START = num('SMALL_START_S', 15);

export const options = {
  ...summaryOptions,
  scenarios: {
    flood: { executor: 'shared-iterations', vus: 1, iterations: 1, maxDuration: '30m', exec: 'flood' },
    small: { executor: 'shared-iterations', vus: 1, iterations: 1, startTime: `${START}s`, maxDuration: '30m', exec: 'small' },
  },
};

export function flood() {
  const t0 = Date.now(), ids = [];
  for (let i = 0; i < FLOOD; i++) {
    const res = submit(translationBody(1, `flood-${RUN}-${env('NAME', 'main')}-${i}`), token(1, 1));
    if (res.status === 202) ids.push(res.json('job_id')); else errors.add(1);
  }
  ids.forEach((id) => waitJob(id, token(1, 1), 1500, 3, sleep));
  floodTotal.add(Date.now() - t0);
}

export function small() {
  for (let i = 0; i < SMALL; i++) {
    const t0 = Date.now();
    const res = submit(translationBody(2, `small-${RUN}-${env('NAME', 'main')}-${i}`), token(2, 1));
    const done = res.status === 202 ? waitJob(res.json('job_id'), token(2, 1), 1500, 1, sleep) : { state: 'refused' };
    latency.add(Date.now() - t0);
    failedRate.add(done.state !== 'completed');
    if (done.state !== 'completed') errors.add(1);
  }
}
export const handleSummary = summaryOf('fairness');
