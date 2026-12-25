// Scenario 1: retrieval latency under concurrency. Ramp to VUS closed-loop virtual users, hold, ramp down. Target: p95 < 500 ms.
// run.sh runs it once per (corpus size, VUS) pair and names the variant with NAME.
import { search, rampStages, num, summaryOf, summaryOptions } from './lib.js';

export const options = {
  ...summaryOptions,
  scenarios: { search: { executor: 'ramping-vus', startVUs: 1, stages: rampStages(num('VUS', 20)), gracefulRampDown: '5s' } },
  thresholds: { bench_latency: ['p(95)<500'], bench_failed: ['rate<0.01'] },
};
export default search;
export const handleSummary = summaryOf('retrieval');
