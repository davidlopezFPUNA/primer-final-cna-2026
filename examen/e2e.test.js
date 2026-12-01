const test = require('node:test');
const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const { connect, StringCodec } = require('nats');

const GATEWAY_URL = process.env.GATEWAY_URL || 'http://localhost:8080';
const RECEIVER_URL = process.env.RECEIVER_URL || 'http://localhost:9000';
const RECEIVER_INTERNAL = process.env.RECEIVER_INTERNAL || 'http://webhook-receiver:9000';
const NATS_URL = process.env.NATS_URL || 'nats://localhost:4222';
const sc = StringCodec();

async function publishEvent(nc, subject, eventObj) {
  const js = nc.jetstream();
  await js.publish(subject, sc.encode(JSON.stringify(eventObj)));
}

async function waitFor(fn, timeoutMs = 15000, intervalMs = 200) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    const res = await fn();
    if (res) return res;
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error('Timeout esperando condicion en prueba E2E');
}

test('T1: Suscripcion via gateway, publicacion en NATS y validacion de firma HMAC-SHA256', async () => {
  const nc = await connect({ servers: NATS_URL });
  try {
    const subRes = await fetch(`${GATEWAY_URL}/v2/subscriptions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ target_url: `${RECEIVER_INTERNAL}/webhook?mode=ok`, events: ['test.t1'] })
    });
    assert.equal(subRes.status, 201);
    const sub = await subRes.json();
    assert.ok(sub.id && sub.secret);

    await fetch(`${RECEIVER_URL}/configure`, {
      method: 'POST',
      body: JSON.stringify({ secret: sub.secret, mode: 'ok', reset: true })
    });

    const eventId = crypto.randomUUID();
    await publishEvent(nc, 'events.test.t1', { event_id: eventId, type: 'test.t1', payload: { nombre: 'Ana' } });

    const rec = await waitFor(async () => {
      const r = await (await fetch(`${RECEIVER_URL}/received`)).json();
      return r.items.find((i) => i.event_id === eventId && i.status === 200);
    });
    assert.equal(rec.valid_signature, true);
  } finally {
    await nc.close();
  }
});

test('T2: Receptor 500 x2 y 200 al 3er intento con backoff exponencial', async () => {
  const nc = await connect({ servers: NATS_URL });
  try {
    const sub = await (await fetch(`${GATEWAY_URL}/v2/subscriptions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ target_url: `${RECEIVER_INTERNAL}/webhook?mode=fail_twice_then_ok`, events: ['test.t2'] })
    })).json();

    const eventId = crypto.randomUUID();
    await publishEvent(nc, 'events.test.t2', { event_id: eventId, type: 'test.t2', payload: { ok: true } });

    const deliv = await waitFor(async () => {
      const d = await (await fetch(`${GATEWAY_URL}/v2/subscriptions/${sub.id}/deliveries`)).json();
      const item = d.deliveries.find((x) => x.event_id === eventId);
      return item && item.status === 'delivered' ? item : null;
    }, 15000);

    assert.equal(deliv.attempts, 3);
    assert.equal(deliv.last_status_code, 200);
  } finally {
    await nc.close();
  }
});

test('T3: Error 400 permanente no reintenta y marca failed', async () => {
  const nc = await connect({ servers: NATS_URL });
  try {
    const sub400 = await (await fetch(`${GATEWAY_URL}/v2/subscriptions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ target_url: `${RECEIVER_INTERNAL}/webhook?mode=bad_request_400`, events: ['test.t3'] })
    })).json();
    const ev3 = crypto.randomUUID();
    await publishEvent(nc, 'events.test.t3', { event_id: ev3, type: 'test.t3', payload: {} });
    const d3 = await waitFor(async () => {
      const d = await (await fetch(`${GATEWAY_URL}/v2/subscriptions/${sub400.id}/deliveries`)).json();
      const item = d.deliveries.find((x) => x.event_id === ev3);
      return item && item.status === 'failed' ? item : null;
    });
    assert.equal(d3.attempts, 1);
  } finally {
    await nc.close();
  }
});

test('T4: Suscriptor lento (10s) no bloquea al suscriptor rapido (<2s)', async () => {
  const nc = await connect({ servers: NATS_URL });
  try {
    await fetch(`${GATEWAY_URL}/v2/subscriptions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ target_url: `${RECEIVER_INTERNAL}/webhook?mode=slow_10s`, events: ['test.t4'] })
    });
    const subFast = await (await fetch(`${GATEWAY_URL}/v2/subscriptions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ target_url: `${RECEIVER_INTERNAL}/webhook?mode=ok`, events: ['test.t4'] })
    })).json();
    const t0 = Date.now();
    const ev4 = crypto.randomUUID();
    await publishEvent(nc, 'events.test.t4', { event_id: ev4, type: 'test.t4', payload: { race: true } });
    const dFast = await waitFor(async () => {
      const d = await (await fetch(`${GATEWAY_URL}/v2/subscriptions/${subFast.id}/deliveries`)).json();
      const item = d.deliveries.find((x) => x.event_id === ev4);
      return item && item.status === 'delivered' ? item : null;
    }, 3000);
    assert.ok(Date.now() - t0 < 2500);
    assert.equal(dFast.attempts, 1);
  } finally {
    await nc.close();
  }
});
