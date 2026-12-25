// Scenario 2: jobs. JOBS_PART picks one measurement per run: submit | doc200 | bulk20 | recovery.
//   submit    jobs submitted at RATE per second (ramp, then hold): submit latency, target p95 < 300 ms
//   doc200    one 200-page text PDF through pack_ingest (stub fetch, worker-parse, chunk, embed, index), submit to completed
//   bulk20    20 PDFs in one pack_ingest job (a bulk upload), submit to completed
//   recovery  one translation job while the stub delays the model call; run.sh kills the bulk worker and the job must still finish.
//             Emits the submit and finish times (epoch ms); report.py subtracts the kill time that run.sh records.
import { sleep } from 'k6';
import { Gauge, Trend } from 'k6/metrics';
import { RUN, env, errors, failedRate, latency, num, rampStages, summaryOf, summaryOptions, submit, token, translationBody, waitJob } from './lib.js';

const part = env('JOBS_PART', 'submit');
const submitMs = new Trend('bench_submit_ms', true);
const submittedAt = new Gauge('x_submitted_epoch_ms');
const finishedAt = new Gauge('x_finished_epoch_ms');
const tok = token(1, 1);

const scenarios = {
  submit: { executor: 'ramping-arrival-rate', startRate: 1, timeUnit: '1s', preAllocatedVUs: 20, maxVUs: 200,
    stages: rampStages(num('RATE', 10)) },
  doc200: { executor: 'shared-iterations', vus: 1, iterations: 1, maxDuration: '40m' },
  bulk20: { executor: 'shared-iterations', vus: 1, iterations: 1, maxDuration: '40m' },
  recovery: { executor: 'shared-iterations', vus: 1, iterations: 1, maxDuration: '10m' },
};
export const options = {
  ...summaryOptions,
  scenarios: { [part]: scenarios[part] },
  thresholds: part === 'submit' ? { bench_submit_ms: ['p(95)<300'], bench_failed: ['rate<0.01'] } : {},
};

function ingest(docIds, timeoutS) {
  const body = JSON.stringify({ type: 'pack_ingest', idempotency_key: `ingest-${RUN}-${part}`, inputs: { doc_ids: docIds } });
  const t0 = Date.now();
  const res = submit(body, tok, submitMs);
  const ok = res.status === 202;
  failedRate.add(!ok);
  if (!ok) { errors.add(1); return; }
  const done = waitJob(res.json('job_id'), tok, timeoutS, 2, sleep);
  const items = (done.status && done.status.items) || [];
  latency.add(Date.now() - t0);
  const good = done.state === 'completed' && items.every((i) => i.state === 'done');
  failedRate.add(!good);
  if (!good) errors.add(1);
}

export default function () {
  if (part === 'submit') {
    const key = `sub-${RUN}-${__VU}-${__ITER}`;
    const res = submit(translationBody(3 + (__ITER % 18), key), token(3 + (__ITER % 18), 1), submitMs);
    failedRate.add(res.status !== 202);
    if (res.status !== 202) errors.add(1);
    latency.add(res.timings.duration);
  } else if (part === 'doc200') {
    ingest(['pdf-200'], 2400);
  } else if (part === 'bulk20') {
    ingest(Array.from({ length: 20 }, (_, i) => `pdf-${10 + i}`), 2400);
  } else {
    const t0 = Date.now();
    submittedAt.add(t0);
    const res = submit(translationBody(1, `recovery-${RUN}`), tok);
    if (res.status !== 202) { errors.add(1); failedRate.add(true); return; }
    const done = waitJob(res.json('job_id'), tok, 540, 1, sleep);
    finishedAt.add(Date.now());
    latency.add(Date.now() - t0);
    failedRate.add(done.state !== 'completed');
    if (done.state !== 'completed') errors.add(1);
  }
}
export const handleSummary = summaryOf('jobs');
