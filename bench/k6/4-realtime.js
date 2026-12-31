// Scenario 4: real-time. CONNS WebSockets to Centrifugo (SOCKETS_PER_VU per virtual user), spread over CHANNELS durable channels with a
// subscription token each, then a publisher sends MESSAGES numbered messages per channel, one round every INTERVAL_S, through the Centrifugo
// HTTP API. run.sh deletes the Centrifugo pod part-way: clients reconnect after a random delay and subscribe with recovery (epoch, offset).
// Measured: fan-out latency of live pushes, reconnect time, and messages lost = expected - distinct sequence numbers received, per connection.
// The publisher does not go through the bridge and NATS (k6 cannot speak NATS): that leg is not measured here.
import crypto from 'k6/crypto';
import encoding from 'k6/encoding';
import http from 'k6/http';
import { sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';
import { WebSocket } from 'k6/websockets';
import { env, num, summaryOf, summaryOptions } from './lib.js';

const CONNS = num('CONNS', 300), PER_VU = num('SOCKETS_PER_VU', 50), CHANNELS = num('CHANNELS', 50);
const MESSAGES = num('MESSAGES', 60), INTERVAL_S = num('INTERVAL_S', 1), RAMP_S = num('RAMP_S', 20), GRACE_S = num('GRACE_S', 40);
const JITTER_MS = num('RECONNECT_JITTER_MS', 3000);
const WS_URL = env('CENTRIFUGO_WS', 'ws://centrifugo.aiplane-deps.svc:8000/connection/websocket');
const API_URL = env('CENTRIFUGO_API', 'http://centrifugo.aiplane-deps.svc:8000/api');
const SECRET = env('CENTRIFUGO_TOKEN_SECRET', 'dev-token-secret-change-me-0123456789'); // the public dev value of deploy/local/deps/centrifugo.yaml
const API_KEY = env('CENTRIFUGO_API_KEY', 'dev-api-key-change-me');
const PUBLISH_START_S = RAMP_S + 5;

const fanout = new Trend('x_fanout_ms', true), reconnect = new Trend('x_reconnect_ms', true), recoveredAge = new Trend('x_recovered_age_ms', true);
const expected = new Counter('x_messages_expected'), lost = new Counter('x_messages_lost'), duplicates = new Counter('x_duplicates');
const reconnects = new Counter('x_reconnects'), publishRetries = new Counter('x_publish_retries'), connectFailures = new Counter('bench_errors');

export const options = {
  ...summaryOptions,
  scenarios: {
    clients: { executor: 'per-vu-iterations', vus: Math.ceil(CONNS / PER_VU), iterations: 1, maxDuration: '30m', exec: 'clients' },
    publisher: { executor: 'shared-iterations', vus: 1, iterations: 1, startTime: `${PUBLISH_START_S}s`, maxDuration: '30m', exec: 'publisher' },
  },
  thresholds: { x_messages_lost: ['count==0'] },
};

const channelName = (c) => `durable:bench.c${c}`;

function jwt(claims) {
  const part = (o) => encoding.b64encode(JSON.stringify(o), 'rawurl');
  const body = `${part({ alg: 'HS256', typ: 'JWT' })}.${part({ ...claims, exp: Math.floor(Date.now() / 1000) + 3600 })}`;
  return `${body}.${encoding.b64encode(crypto.hmac('sha256', SECRET, body, 'binary'), 'rawurl')}`;
}

function connection(index) {
  const channel = channelName(index % CHANNELS), user = `u${index % 20 + 1}`;
  const seen = new Set();
  let ws, id = 0, offset = 0, epoch = '', closedAt = 0, closing = false;
  const take = (pub, recovered) => {
    const seq = pub.data.seq;
    if (seen.has(seq)) { duplicates.add(1); return; }
    seen.add(seq);
    (recovered ? recoveredAge : fanout).add(Date.now() - pub.data.ts);
    if (pub.offset > offset) offset = pub.offset;
  };
  const open = () => {
    ws = new WebSocket(WS_URL);
    ws.onopen = () => ws.send(JSON.stringify({ id: ++id, connect: { token: jwt({ sub: user }), name: 'k6' } }));
    ws.onmessage = (event) => {
      for (const line of String(event.data).split('\n')) {
        if (!line) continue;
        const msg = JSON.parse(line);
        if (msg.connect) {
          const sub = { channel, token: jwt({ sub: user, channel }) };
          ws.send(JSON.stringify({ id: ++id, subscribe: epoch ? { ...sub, recover: true, epoch, offset } : sub }));
        } else if (msg.subscribe) {
          epoch = msg.subscribe.epoch || epoch;
          if (closedAt) { reconnect.add(Date.now() - closedAt); closedAt = 0; }
          (msg.subscribe.publications || []).forEach((pub) => take(pub, true));
        } else if (msg.push && msg.push.pub) {
          take(msg.push.pub, false);
        } else if (msg.error) {
          connectFailures.add(1);
        } else if (Object.keys(msg).length === 0) {
          ws.send('{}'); // answer the server's ping
        }
      }
    };
    ws.onclose = () => {
      if (closing) return;
      closedAt = closedAt || Date.now();
      reconnects.add(1);
      setTimeout(open, Math.random() * JITTER_MS);
    };
    ws.onerror = () => {};
  };
  setTimeout(open, Math.random() * RAMP_S * 1000);
  const holdMs = (PUBLISH_START_S + MESSAGES * INTERVAL_S + GRACE_S) * 1000;
  setTimeout(() => {
    closing = true;
    expected.add(MESSAGES);
    lost.add(MESSAGES - Math.min(MESSAGES, seen.size));
    ws.close();
  }, holdMs);
}

export function clients() {
  const first = (__VU - 1) * PER_VU;
  for (let i = first; i < Math.min(first + PER_VU, CONNS); i++) connection(i);
}

// A round that fails (Centrifugo is down) is repeated until it is accepted; the same seq twice is harmless, clients keep the distinct ones.
export function publisher() {
  const params = { headers: { 'Content-Type': 'application/json', Authorization: `apikey ${API_KEY}` } };
  for (let seq = 1; seq <= MESSAGES; seq++) {
    const started = Date.now();
    const commands = Array.from({ length: CHANNELS }, (_, c) => ({ publish: { channel: channelName(c), data: { seq, ts: Date.now() } } }));
    for (let attempt = 0; attempt < 120; attempt++) {
      const res = http.post(`${API_URL}/batch`, JSON.stringify({ commands }), params);
      const replies = res.status === 200 ? res.json('replies') : null;
      if (replies && replies.every((r) => !r.error)) break;
      publishRetries.add(1);
      sleep(1);
    }
    sleep(Math.max(0, INTERVAL_S - (Date.now() - started) / 1000));
  }
}
export const handleSummary = summaryOf('realtime');
