// Scenario 5b: end-to-end first-token latency of a chat turn, next to the gateway's own.
//   t0      POST /v1/chat/turns sent
//   t_first first non-empty `chat.partial` delta arrives on the asker's ephemeral channel over the Centrifugo WebSocket
//   t_done  the HTTP response is complete (the whole answer)
// Each iteration also streams once straight from the fake gateway with the same delay and answer length: its time to first byte is the gateway's
// first token (the stub sends headers with the first token). x_first_token_overhead_ms = end to end minus gateway-only, i.e. what chat-api,
// ContextBuilder, retrieval, the publish and Centrifugo add. Set the model delay for chat-api with STUBHOST_GATEWAY_DELAY_S, the token rate with
// STUBHOST_STREAM_TOKENS_PER_S and the answer length with STUBHOST_ANSWER_TOKENS (run.sh chat-e2e does); MODEL_DELAY_S and TOKENS here must match them.
// Also checked per turn: the partials, put in seq order, spell the HTTP answer's text (x_reassembly_failed), and the first one came before the HTTP response.
import crypto from 'k6/crypto';
import encoding from 'k6/encoding';
import http from 'k6/http';
import { Counter, Trend } from 'k6/metrics';
import { WebSocket } from 'k6/websockets';
import { URLS, env, errors, failedRate, headers, latency, num, pad, summaryOf, summaryOptions, token, USERS, words } from './lib.js';

const WS_URL = env('CENTRIFUGO_WS', 'ws://centrifugo.aiplane-deps.svc:8000/connection/websocket');
const SECRET = env('CENTRIFUGO_TOKEN_SECRET', 'dev-token-secret-change-me-0123456789'); // the public dev value of deploy/local/deps/centrifugo.yaml
// Every virtual user is its own user, so its own partial channel (a channel is tenant + session + user): two VUs on one channel would interleave
// their partials and fail the reassembly check. Bench users by default: VU n is user u<n> of tenant t<n> (tenants t01.., session s-bench, every bench user
// a member, corpus seeded by bench/seed_corpus.py), unique up to 20 VUs. A smaller install names its users in E2E_CREDENTIALS, a JSON array of
// {"tenant","user","token","session"} with one entry per VU (shape E: dev-alice and dev-bob of acme/s-acme, dev-carol of globex/s-globex); E2E_TOKEN with
// E2E_TENANT, E2E_USER, E2E_SESSION is the one-entry form. A question its documents answer goes in E2E_MESSAGE. The subscription tokens are minted per user below.
const SESSION = env('E2E_SESSION', 's-bench');
const FIXED = env('E2E_CREDENTIALS', '') ? JSON.parse(env('E2E_CREDENTIALS', '')) : env('E2E_TOKEN', '') ? [{ tenant: env('E2E_TENANT', ''), user: env('E2E_USER', ''), token: env('E2E_TOKEN', ''), session: SESSION }] : null;
const TENANTS = num('CHAT_TENANTS', 20);

const e2e = new Trend('x_first_token_e2e_ms', true), gateway = new Trend('x_first_token_gateway_ms', true);
const overhead = new Trend('x_first_token_overhead_ms', true), streamEnd = new Trend('x_last_delta_e2e_ms', true);
const early = new Counter('x_first_delta_before_http'), reassembly = new Counter('x_reassembly_failed'), partials = new Counter('x_partials');

export const options = {
  ...summaryOptions,
  scenarios: { e2e: { executor: 'constant-vus', vus: num('VUS', 3), duration: env('DURATION', '2m'), gracefulStop: '90s' } },
  thresholds: { bench_failed: ['rate<0.05'] },
};

const B32 = 'abcdefghijklmnopqrstuvwxyz234567';
// docs/REALTIME.md: an id with `.` in it becomes `~` + the first 32 characters of the unpadded lowercase base32 of its SHA-256.
function hashed(id) {
  const bytes = new Uint8Array(crypto.sha256(id, 'binary'));
  let bits = 0, acc = 0, out = '';
  for (const b of bytes) {
    acc = (acc << 8) | b; bits += 8;
    while (bits >= 5) { out += B32[(acc >>> (bits - 5)) & 31]; bits -= 5; }
    acc &= (1 << bits) - 1;
  }
  return '~' + out.slice(0, 32);
}
export const partialChannel = (tenant, session, user) => `ephemeral:${tenant}.session.${session}.${hashed(`chat.${user}`)}`;

// The credentials of virtual user `vu` (1-based).
export function credentials(vu, fixed = FIXED, tenants = TENANTS) {
  if (fixed) {
    if (vu > fixed.length) throw new Error(`${vu} VUs need ${vu} users, E2E_CREDENTIALS has ${fixed.length}`);
    return { session: SESSION, ...fixed[vu - 1] };
  }
  const tenant = ((vu - 1) % tenants) + 1, user = ((vu - 1) % USERS) + 1;
  return { tenant: `t${pad(tenant)}`, user: `u${user}`, token: token(tenant, user), session: SESSION };
}

function jwt(claims) {
  const part = (o) => encoding.b64encode(JSON.stringify(o), 'rawurl');
  const body = `${part({ alg: 'HS256', typ: 'JWT' })}.${part({ ...claims, exp: Math.floor(Date.now() / 1000) + 3600 })}`;
  return `${body}.${encoding.b64encode(crypto.hmac('sha256', SECRET, body, 'binary'), 'rawurl')}`;
}

function gatewayFirstToken() {
  const params = { headers: { ...headers('unused'), 'x-tenant-id': 'bench', 'x-stub-delay-s': env('MODEL_DELAY_S', '1'), 'x-stub-answer-tokens': env('TOKENS', '40') } };
  const res = http.post(`${URLS.gateway}/v1/chat/completions`, JSON.stringify({ model: 'gpt-4o-mini', stream: true, messages: [{ role: 'user', content: 'hello' }] }), params);
  if (res.status !== 200 || !String(res.body).includes('[DONE]')) return null;
  return res.timings.waiting;
}

export default async function () {
  const gw = gatewayFirstToken();
  if (gw === null) { failedRate.add(true); errors.add(1); return; }
  const { tenant, user, token: tok, session } = credentials(__VU), channel = partialChannel(tenant, session, user);
  const message = FIXED ? `${env('E2E_MESSAGE', '')} ${words(1)}` : words(6);
  const body = { conversation_id: `c-${__VU}-${__ITER}-${Date.now()}`, session_id: session, message };
  const seen = new Map();
  let t0 = 0, tFirst = 0, tLast = 0, tHttp = 0, id = 0, finished = false, answer = null;

  await new Promise((resolve) => {
    const ws = new WebSocket(WS_URL);
    const finish = () => { if (!finished && answer !== null && seen.has('done')) { finished = true; ws.close(); resolve(); } };
    const timer = setTimeout(() => { if (!finished) { finished = true; ws.close(); resolve(); } }, num('TURN_TIMEOUT_S', 120) * 1000);
    ws.onopen = () => ws.send(JSON.stringify({ id: ++id, connect: { token: jwt({ sub: user }), name: 'k6' } }));
    ws.onmessage = (event) => {
      const arrived = Date.now();
      for (const line of String(event.data).split('\n')) {
        if (!line) continue;
        const msg = JSON.parse(line);
        if (msg.connect) {
          ws.send(JSON.stringify({ id: ++id, subscribe: { channel, token: jwt({ sub: user, channel }) } }));
        } else if (msg.subscribe) {
          t0 = Date.now();
          http.asyncRequest('POST', `${URLS.chat}/v1/chat/turns`, JSON.stringify(body), { headers: headers(tok), timeout: '120s' }).then((res) => {
            tHttp = Date.now();
            latency.add(tHttp - t0);
            if (res.status === 200) answer = res.json('text'); else { answer = ''; errors.add(1); }
            finish();
          });
        } else if (msg.push && msg.push.pub && msg.push.pub.data.type === 'chat.partial') {
          const p = msg.push.pub.data.payload;
          if (p.done) { seen.set('done', p); tLast = tLast || arrived; }
          else if (!seen.has(p.seq)) {
            seen.set(p.seq, p.text);
            partials.add(1);
            if (!tFirst && p.text) tFirst = arrived;
            tLast = arrived;
          }
          finish();
        } else if (Object.keys(msg).length === 0) {
          ws.send('{}'); // answer the server's ping
        }
      }
    };
    ws.onerror = () => {};
    ws.onclose = () => { clearTimeout(timer); if (!finished) { finished = true; resolve(); } };
  });

  const ok = answer !== null && tFirst > 0 && seen.has('done');
  failedRate.add(!ok);
  if (!ok) { errors.add(1); return; }
  const text = [...seen.keys()].filter((k) => k !== 'done').sort((a, b) => a - b).map((k) => seen.get(k)).join('');
  if (text !== answer) reassembly.add(1);
  if (tFirst < tHttp) early.add(1);
  e2e.add(tFirst - t0); gateway.add(gw); overhead.add(tFirst - t0 - gw); streamEnd.add(tLast - t0);
}
export const handleSummary = summaryOf('chat-e2e');
