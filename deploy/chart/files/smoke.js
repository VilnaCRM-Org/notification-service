// The verification Job of a deployed revision (docs/kubernetes.md, "Smoke Job"). It only reads.
import { check } from 'k6';
import http from 'k6/http';
import ws from 'k6/ws';

const target = __ENV.TARGET;
const streamMs = (Number(__ENV.KEEP_ALIVE_SECONDS) + 5) * 1000;

export const options = {
  scenarios: {
    routes: { executor: 'shared-iterations', vus: 1, iterations: 1, exec: 'routes' },
    // Two streams at the same time: a node whose limit is reached refuses the second one.
    streams: { executor: 'per-vu-iterations', vus: 2, iterations: 1, exec: 'streams' },
  },
  thresholds: { checks: ['rate==1'] },
};

export function routes() {
  check(http.get(`${target}/ping`), { 'GET /ping answers 200': r => r.status === 200 });
  check(http.get(`${target}/api/health`), { 'GET /api/health answers 204': r => r.status === 204 });
  check(http.get(`${target}/api/events/status`), {
    'the node reads the events': r => r.status === 200 && r.json('state') === 'ready',
    'the node reads the IAM events': r =>
      r.status === 200 && r.json('iamEvents.state') === 'running',
  });
  check(http.get(`${target}/api/notifications/status`), {
    'the history reaches its store': r => r.status === 200 && r.json('databaseReachable') === true,
  });
  check(http.get(`${target}/api/events/stream?types=not%20a%20type`), {
    'a wrong event type is refused': r => r.status === 400 || r.status === 422,
  });
}

// The Origin makes it the handshake of a browser, which the service checks.
export function streams() {
  let pings = 0;
  const url = `${target.replace(/^http/, 'ws')}/api/events/ws?types=crm.broadcast`;
  const response = ws.connect(url, { headers: { Origin: __ENV.ORIGIN } }, socket => {
    socket.on('ping', () => {
      pings += 1;
    });
    socket.setTimeout(() => socket.close(), streamMs);
  });
  check(response, {
    'the stream opens': r => r && r.status === 101,
    'the stream gets a keep-alive': () => pings > 0,
  });
}
