// Scenario 6: parsing pool. PART picks the document kind, one pack_ingest job per run:
//   text     DOCS text PDFs of PAGES pages        (pdf-<pages>-<n>)
//   scanned  DOCS scanned PDFs of PAGES pages     (scan-<pages>-<n>, OCR in the parse sandbox)
//   memory   bigscan: an A4 page at 600 dpi, decodes past the parse memory limit; the item must fail, the pod must stay Ready
//   time     one scanned PDF of PAGES pages, meant to run past parseTimeoutS; the item must fail with a limit error
// bench_latency is the job's submit-to-final time; x_docs_done counts items that reached `done`. report.py turns that into docs/min/pod using
// the parse replica count run.sh records.
import { sleep } from 'k6';
import { Counter } from 'k6/metrics';
import { RUN, env, errors, failedRate, latency, num, submit, summaryOf, summaryOptions, token, waitJob } from './lib.js';

const part = env('PART', 'text'), docs = num('DOCS', 20), pages = num('PAGES', 10);
const docsDone = new Counter('x_docs_done'), docsFailed = new Counter('x_docs_failed');
export const options = { ...summaryOptions, scenarios: { parse: { executor: 'shared-iterations', vus: 1, iterations: 1, maxDuration: '60m' } } };

const ids = () => (part === 'memory' ? ['bigscan'] : part === 'time' ? [`scan-${pages}`]
  : Array.from({ length: docs }, (_, i) => `${part === 'text' ? 'pdf' : 'scan'}-${pages}-d${i}`));

export default function () {
  const tok = token(1, 1), t0 = Date.now();
  const body = JSON.stringify({ type: 'pack_ingest', idempotency_key: `parse-${RUN}-${part}`, inputs: { doc_ids: ids() } });
  const res = submit(body, tok);
  if (res.status !== 202) { errors.add(1); failedRate.add(true); return; }
  const done = waitJob(res.json('job_id'), tok, 3300, 3, sleep);
  latency.add(Date.now() - t0);
  const items = (done.status && done.status.items) || [];
  docsDone.add(items.filter((i) => i.state === 'done').length);
  docsFailed.add(items.filter((i) => i.state !== 'done').length);
  const expectFailure = part === 'memory' || part === 'time';
  const good = expectFailure ? items.length > 0 && items.every((i) => i.state === 'failed') : done.state === 'completed';
  failedRate.add(!good);
  if (!good) errors.add(1);
}
export const handleSummary = summaryOf('parsing');
