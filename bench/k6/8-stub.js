// The stub host alone, with the load retrieval puts on it: per search one token verify, one principal lookup, one embedding.
// bench_latency is the sum of the three calls of one iteration (what the stub costs a search at best); compare with scenario 1.
import http from 'k6/http';
import { rampStages, num, summaryOf, summaryOptions, URLS, TENANTS, USERS, pick, pad, token, words, record } from './lib.js';

export const options = {
  ...summaryOptions,
  scenarios: { stub: { executor: 'ramping-vus', startVUs: 1, stages: rampStages(num('VUS', 20)), gracefulRampDown: '5s' } },
  thresholds: { bench_latency: ['p(95)<500'] },
};
const json = { headers: { 'Content-Type': 'application/json' } };
export default function () {
  const t = pick(TENANTS), u = pick(USERS);
  const a = http.post(`${URLS.gateway}/verify`, JSON.stringify({ token: token(t, u) }), json);
  const b = http.get(`${URLS.gateway}/principals/t${pad(t)}/u${u}`);
  const c = http.post(`${URLS.gateway}/v1/embeddings`, JSON.stringify({ model: 'm', input: [words(4)] }), json);
  const ok = a.status === 200 && b.status === 200 && c.status === 200;
  record({ timings: { duration: a.timings.duration + b.timings.duration + c.timings.duration } }, ok);
}
export const handleSummary = summaryOf('stub');
