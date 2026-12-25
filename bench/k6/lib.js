// Shared by every scenario: settings from the environment, the request helpers, and the result summary run.sh and report.py read.
// All numbers come from env (bench/run.sh sets them from BENCH_SCALE); the defaults are the laptop values.
import http from 'k6/http';
import { Counter, Rate, Trend } from 'k6/metrics';

export const env = (name, fallback) => (__ENV[name] === undefined || __ENV[name] === '' ? fallback : __ENV[name]);
export const num = (name, fallback) => Number(env(name, fallback));

export const URLS = {
  retrieval: env('RETRIEVAL_URL', 'http://aiplane-retrieval-api:8080'),
  jobs: env('JOB_URL', 'http://aiplane-job-api:8080'),
  chat: env('CHAT_URL', 'http://aiplane-chat-api:8080'),
  gateway: env('GATEWAY_URL', 'http://stubhost:8080'),
};
export const TENANTS = num('TENANTS', 20);
export const USERS = 20; // users per bench tenant: deploy/stubhost BENCH_USERS
export const RUN = env('RUN_ID', String(Date.now()));
const VOCAB = JSON.parse(open(env('VOCAB', '../vocab.json')));

// The one primary latency of a scenario (ms); other trends are named per scenario.
export const latency = new Trend('bench_latency', true);
export const errors = new Counter('bench_errors');
export const failedRate = new Rate('bench_failed');

export const pad = (n) => String(n).padStart(2, '0');
export const token = (tenant, user) => `bench-t${pad(tenant)}-u${user}`;
export const pick = (n) => 1 + Math.floor(Math.random() * n);
export const words = (n) => Array.from({ length: n }, () => VOCAB[Math.floor(Math.random() * VOCAB.length)]).join(' ');
export const headers = (tok) => ({ Authorization: `Bearer ${tok}`, 'Content-Type': 'application/json' });

export function record(res, ok, trend = latency) {
  trend.add(res.timings.duration);
  failedRate.add(!ok);
  if (!ok) errors.add(1);
}

export function rampStages(vus) {
  const ramp = num('RAMP_S', 20), soak = num('SOAK_S', 60);
  return [{ duration: `${ramp}s`, target: vus }, { duration: `${soak}s`, target: vus }, { duration: '5s', target: 0 }];
}

export function search() {
  const tenant = pick(TENANTS);
  const res = http.post(`${URLS.retrieval}/v1/search`, JSON.stringify({ query: words(4), k: 8 }), { headers: headers(token(tenant, pick(USERS))) });
  record(res, res.status === 200);
}

export function chatTurn(tenants = TENANTS) {
  const tenant = pick(tenants);
  const body = { conversation_id: `c-${RUN}-${__VU}-${__ITER}`, session_id: 's-bench', message: words(6) };
  const res = http.post(`${URLS.chat}/v1/chat/turns`, JSON.stringify(body), { headers: headers(token(tenant, pick(USERS))), timeout: '120s' });
  record(res, res.status === 200);
}

export function translationBody(tenant, key) {
  const artifact = { artifact_id: `a-${key}`, tenant_id: `t${pad(tenant)}`, type: 'note', language: 'en', content: { title: 'Hello', body: words(8) } };
  return JSON.stringify({ type: 'translation', idempotency_key: key, inputs: { artifacts: [artifact], language: 'fr' } });
}

export function submit(body, tok, trend) {
  const res = http.post(`${URLS.jobs}/v1/jobs`, body, { headers: headers(tok) });
  if (trend) trend.add(res.timings.duration);
  return res;
}

const FINAL = ['completed', 'completed_with_gaps', 'failed', 'cancelled'];
// The job's status when it is in a final state, else null.
export function jobState(jobId, tok) {
  const res = http.get(`${URLS.jobs}/v1/jobs/${jobId}`, { headers: headers(tok), tags: { name: 'job_status' } });
  return res.status === 200 && FINAL.includes(res.json('state')) ? res.json() : null;
}

// Poll until a final state; returns {status, state}. A job still running at the deadline is state 'timeout'. `sleep` is k6's, passed in by the caller.
export function waitJob(jobId, tok, timeoutS, pollS, sleep) {
  const deadline = Date.now() + timeoutS * 1000;
  while (Date.now() < deadline) {
    const status = jobState(jobId, tok);
    if (status) return { status, state: status.state };
    sleep(pollS);
  }
  return { status: null, state: 'timeout' };
}

const KEEP = ['count', 'rate', 'avg', 'min', 'med', 'max', 'p(50)', 'p(90)', 'p(95)', 'p(99)', 'value', 'passes', 'fails'];
export const summaryOptions = { summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(50)', 'p(90)', 'p(95)', 'p(99)'] };

// One line on stdout that run.sh cuts out of the pod log: BENCH_RESULT {json}. `NAME` is the variant.
export function summaryOf(scenario) {
  return (data) => {
    const metrics = {};
    for (const [name, m] of Object.entries(data.metrics)) {
      if (name.startsWith('bench_') || name.startsWith('x_') || ['http_reqs', 'http_req_failed', 'iterations', 'vus_max', 'ws_sessions'].includes(name)) {
        metrics[name] = { type: m.type, values: Object.fromEntries(Object.entries(m.values).filter(([k]) => KEEP.includes(k))),
          thresholds: Object.fromEntries(Object.entries(m.thresholds || {}).map(([t, r]) => [t, r.ok])) };
      }
    }
    const out = { scenario, variant: env('NAME', 'main'), duration_ms: data.state.testRunDurationMs, metrics };
    return { stdout: `BENCH_RESULT ${JSON.stringify(out)}\n` };
  };
}
