const http = require('node:http');
const crypto = require('node:crypto');

const PORT = Number(process.env.PORT || 9000);

let state = {
  secret: process.env.WEBHOOK_SECRET || '',
  mode: 'ok', // 'ok' | 'fail_twice_then_ok' | 'bad_request_400' | 'slow_10s'
  attemptCounterByEvent: {},
  received: []
};

function verifyHmac(secret, timestamp, rawBody, sigHeader) {
  if (!secret || !timestamp || !sigHeader) return false;
  const expected = 'sha256=' + crypto
    .createHmac('sha256', secret)
    .update(`${timestamp}.${rawBody}`)
    .digest('hex');
  const a = Buffer.from(expected);
  const b = Buffer.from(sigHeader);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

function sendJson(res, code, data) {
  const payload = JSON.stringify(data);
  res.writeHead(code, {
    'Content-Type': 'application/json',
    'Content-Length': Buffer.byteLength(payload)
  });
  res.end(payload);
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  let raw = '';
  req.on('data', (c) => { raw += c; });
  req.on('end', async () => {
    if (req.method === 'GET' && url.pathname === '/healthz') {
      return sendJson(res, 200, { status: 'ok' });
    }

    if (req.method === 'POST' && url.pathname === '/configure') {
      const cfg = raw ? JSON.parse(raw) : {};
      state = {
        secret: cfg.secret !== undefined ? cfg.secret : state.secret,
        mode: cfg.mode || 'ok',
        attemptCounterByEvent: {},
        received: cfg.reset ? [] : state.received
      };
      return sendJson(res, 200, { configured: true, mode: state.mode });
    }

    if (req.method === 'GET' && url.pathname === '/received') {
      return sendJson(res, 200, {
        count: state.received.length,
        attempts: state.attemptCounterByEvent,
        items: state.received
      });
    }

    if (req.method === 'POST' && url.pathname === '/webhook') {
      const eventId = req.headers['x-event-id'] || 'unknown';
      const timestamp = req.headers['x-timestamp'] || '';
      const signature = req.headers['x-signature'] || '';
      const routeMode = url.searchParams.get('mode') || state.mode;
      const routeSecret = url.searchParams.get('secret') || state.secret;

      state.attemptCounterByEvent[eventId] = (state.attemptCounterByEvent[eventId] || 0) + 1;
      const attemptNum = state.attemptCounterByEvent[eventId];
      const validSig = verifyHmac(routeSecret, timestamp, raw, signature);

      if (routeMode === 'slow_10s') {
        await new Promise((r) => setTimeout(r, 10000));
      }

      if (routeMode === 'bad_request_400') {
        state.received.push({ event_id: eventId, attempt: attemptNum, status: 400, valid_signature: validSig, received_at: new Date().toISOString() });
        return sendJson(res, 400, { error: 'Bad Request simulado' });
      }

      if (routeMode === 'fail_twice_then_ok' && attemptNum <= 2) {
        state.received.push({ event_id: eventId, attempt: attemptNum, status: 500, valid_signature: validSig, received_at: new Date().toISOString() });
        return sendJson(res, 500, { error: `Falla transitoria intento ${attemptNum}` });
      }

      state.received.push({
        event_id: eventId,
        attempt: attemptNum,
        status: 200,
        valid_signature: validSig,
        signature,
        timestamp,
        body: raw ? JSON.parse(raw) : null,
        received_at: new Date().toISOString()
      });

      return sendJson(res, 200, { ok: true, valid_signature: validSig, attempt: attemptNum });
    }

    return sendJson(res, 404, { error: 'Not found' });
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(JSON.stringify({ service: 'webhook-receiver', status: 'listening', port: PORT }));
});
