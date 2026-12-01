const crypto = require('node:crypto');

const BACKOFF_SECONDS = (process.env.BACKOFF_SECONDS || '1,2,4,8,16').split(',').map(Number);
const MAX_ATTEMPTS = Number(process.env.MAX_ATTEMPTS || 5);

function signPayload(secret, timestamp, rawBody) {
  const hmac = crypto
    .createHmac('sha256', secret)
    .update(`${timestamp}.${rawBody}`)
    .digest('hex');
  return `sha256=${hmac}`;
}

function verifySignature(secret, timestamp, rawBody, signatureHeader) {
  if (!signatureHeader || typeof signatureHeader !== 'string') return false;
  const expected = signPayload(secret, timestamp, rawBody);
  const a = Buffer.from(expected);
  const b = Buffer.from(signatureHeader);
  if (a.length !== b.length) return false;
  return crypto.timingSafeEqual(a, b);
}

function isRetryableStatus(statusCode) {
  if (statusCode === null || statusCode === undefined) return true; // network/timeout error
  if (statusCode === 429) return true;
  if (statusCode >= 500 && statusCode <= 599) return true;
  return false;
}

function nextBackoffMs(attemptNumber) {
  const idx = Math.min(Math.max(attemptNumber - 1, 0), BACKOFF_SECONDS.length - 1);
  return BACKOFF_SECONDS[idx] * 1000;
}

module.exports = {
  BACKOFF_SECONDS,
  MAX_ATTEMPTS,
  signPayload,
  verifySignature,
  isRetryableStatus,
  nextBackoffMs
};
