const test = require('node:test');
const assert = require('node:assert/strict');
const {
  signPayload,
  verifySignature,
  isRetryableStatus,
  nextBackoffMs,
  BACKOFF_SECONDS,
  MAX_ATTEMPTS
} = require('../src/webhook');

test('HMAC-SHA256 firma y verifica correctamente el payload', () => {
  const secret = 'whsec_test_12345';
  const ts = '1733000000';
  const body = JSON.stringify({ event_id: 'evt-1', type: 'contactos.updated' });

  const sig = signPayload(secret, ts, body);
  assert.ok(sig.startsWith('sha256='));
  assert.equal(verifySignature(secret, ts, body, sig), true);
});

test('HMAC-SHA256 detecta firma o cuerpo alterado', () => {
  const secret = 'whsec_test_12345';
  const ts = '1733000000';
  const body = JSON.stringify({ event_id: 'evt-1', type: 'contactos.updated' });
  const sig = signPayload(secret, ts, body);

  assert.equal(verifySignature(secret, ts, body + ' ', sig), false);
  assert.equal(verifySignature(secret, ts, body, sig.slice(0, -1) + (sig.endsWith('0') ? '1' : '0')), false);
});

test('Politica de reintentos y backoff exponencial 1, 2, 4, 8, 16s', () => {
  assert.equal(MAX_ATTEMPTS, 5);
  assert.deepEqual(BACKOFF_SECONDS, [1, 2, 4, 8, 16]);
  assert.equal(nextBackoffMs(1), 1000);
  assert.equal(nextBackoffMs(2), 2000);
  assert.equal(nextBackoffMs(3), 4000);
  assert.equal(nextBackoffMs(4), 8000);
  assert.equal(nextBackoffMs(5), 16000);

  assert.equal(isRetryableStatus(500), true);
  assert.equal(isRetryableStatus(503), true);
  assert.equal(isRetryableStatus(429), true);
  assert.equal(isRetryableStatus(null), true);
  assert.equal(isRetryableStatus(400), false);
  assert.equal(isRetryableStatus(401), false);
  assert.equal(isRetryableStatus(404), false);
});
