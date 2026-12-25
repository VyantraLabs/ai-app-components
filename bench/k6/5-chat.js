// Scenario 5: chat. MODE picks the path:
//   gateway  streaming straight to the fake gateway (x-stub-delay-s MODEL_DELAY_S, TOKENS tokens at the stub's rate): the time to first byte is
//            the first-token latency, because the stub sends headers with the first token. bench_latency is the whole stream.
//   turn     POST /v1/chat/turns through chat-api (retrieval, context building, guarded_chat, the fake gateway). aiplane's LLM client has no
//            streaming method, so the answer comes back whole: bench_latency is the time to the full answer.
// run.sh varies the model delay, aiplane's token budget (files.rateLimits) and the gateway's own limiter (STUBHOST_TPM) between runs.
import http from 'k6/http';
import { Counter, Trend } from 'k6/metrics';
import { URLS, chatTurn, env, errors, failedRate, headers, latency, num, rampStages, summaryOf, summaryOptions } from './lib.js';

const mode = env('MODE', 'turn');
const firstToken = new Trend('x_first_token_ms', true);
const limited = new Counter('x_gateway_429');

export const options = {
  ...summaryOptions,
  scenarios: { chat: { executor: 'ramping-vus', startVUs: 1, stages: rampStages(num('VUS', 10)), gracefulRampDown: '30s' } },
  thresholds: { bench_failed: ['rate<0.05'] },
};

export default function () {
  if (mode === 'turn') return chatTurn(num('CHAT_TENANTS', 20));
  const params = { headers: { ...headers('unused'), 'x-tenant-id': `t${1 + (__VU % num('CHAT_TENANTS', 20))}`, 'x-stub-delay-s': env('MODEL_DELAY_S', '1'), 'x-stub-answer-tokens': env('TOKENS', '100') } };
  const res = http.post(`${URLS.gateway}/v1/chat/completions`, JSON.stringify({ model: 'gpt-4o-mini', stream: true, messages: [{ role: 'user', content: 'hello' }] }), params);
  if (res.status === 429) limited.add(1);
  const ok = res.status === 200 && String(res.body).includes('[DONE]');
  failedRate.add(!ok);
  if (!ok) errors.add(1);
  else { firstToken.add(res.timings.waiting); latency.add(res.timings.duration); }
}
export const handleSummary = summaryOf('chat');
