// Scenario 7: scaling. TARGET picks what is measured while run.sh holds the replica count of that component at 1, 2, 4 (as far as the node fits):
//   retrieval  same load as scenario 1, VUS closed-loop users
//   chat       same load as scenario 5 mode turn
//   workers    JOBS translation jobs submitted at once as tenants t03..t20; bench_latency is each job's submit-to-completed time and the
//              throughput is JOBS divided by the time of the last completion (x_workers_total_ms)
import { sleep } from 'k6';
import { Trend } from 'k6/metrics';
import { RUN, chatTurn, env, errors, failedRate, latency, num, rampStages, jobState, search, submit, summaryOf, summaryOptions, token, translationBody } from './lib.js';

const target = env('TARGET', 'retrieval');
const total = new Trend('x_workers_total_ms', true);
const load = { executor: 'ramping-vus', startVUs: 1, stages: rampStages(num('VUS', 20)), gracefulRampDown: '30s' };
export const options = {
  ...summaryOptions,
  scenarios: { [target]: target === 'workers' ? { executor: 'shared-iterations', vus: 1, iterations: 1, maxDuration: '30m' } : { ...load, exec: target } },
};
export function retrieval() { search(); }
export function chat() { chatTurn(); }
export function workers() {
  const n = num('JOBS', 40), t0 = Date.now(), pending = [];
  for (let i = 0; i < n; i++) {
    const tenant = 3 + (i % 18), res = submit(translationBody(tenant, `scale-${RUN}-${i}`), token(tenant, 1));
    if (res.status === 202) pending.push({ id: res.json('job_id'), tok: token(tenant, 1), t0: Date.now() }); else { errors.add(1); failedRate.add(true); }
  }
  while (pending.length && Date.now() - t0 < 1500000) {
    for (let i = pending.length - 1; i >= 0; i--) {
      const done = jobState(pending[i].id, pending[i].tok);
      if (done) {
        latency.add(Date.now() - pending[i].t0);
        failedRate.add(done.state !== 'completed');
        if (done.state !== 'completed') errors.add(1);
        pending.splice(i, 1);
      }
    }
    sleep(1);
  }
  errors.add(pending.length);
  total.add(Date.now() - t0);
}
export const handleSummary = summaryOf('scaling');
