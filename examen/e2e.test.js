const test = require('node:test');
const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const { execSync } = require('node:child_process');
const { connect, StringCodec } = require('nats');

const GW = process.env.GATEWAY_URL || 'http://localhost:8080';
const RCV = process.env.RECEIVER_URL || 'http://localhost:9000';
const RCV_INT = process.env.RECEIVER_INTERNAL || 'http://webhook-receiver:9000';
const NATS = process.env.NATS_URL || 'nats://localhost:4222';
const sc = StringCodec();

const pub = (nc, subj, obj) => nc.jetstream().publish(subj, sc.encode(JSON.stringify(obj)));
const postJson = (url, body) => fetch(url, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) }).then((r) => r.json());
async function waitFor(fn, ms = 15000) {
  for (let t = Date.now(); Date.now() - t < ms; await new Promise((r) => setTimeout(r, 200))) {
	const v = await fn();
	if (v) return v;
  }
  throw new Error('Timeout en prueba E2E');
}

test('T1: Suscripcion via gateway, firma HMAC-SHA256 y rechazo de firma alterada', async () => {
  const nc = await connect({ servers: NATS });
  try {
	const sub = await postJson(`${GW}/v2/subscriptions`, { target_url: `${RCV_INT}/webhook?mode=ok`, events: ['test.t1'] });
	await postJson(`${RCV}/configure`, { secret: sub.secret, mode: 'ok', reset: true });
	const ev = crypto.randomUUID();
	await pub(nc, 'events.test.t1', { event_id: ev, type: 'test.t1', payload: { ok: 1 } });
	const rec = await waitFor(async () => (await (await fetch(`${RCV}/received`)).json()).items.find((i) => i.event_id === ev && i.status === 200));
	assert.equal(rec.valid_signature, true);
	const badId = crypto.randomUUID();
        await fetch(`${RCV}/webhook?mode=ok`, { method: 'POST', headers: { 'Content-Type': 'application/json', 'X-Event-Id': badId, 'X-Timestamp': '1700000000', 'X-Signature': 'sha256=bad' }, body: '{}' });
        const badRec = await waitFor(async () => (await (await fetch(`${RCV}/received`)).json()).items.find((i) => i.event_id === badId));
        assert.equal(badRec.valid_signature, false);
  } finally { await nc.close(); }
});

test('T2: Receptor 500, 500 y 200 entrega en exactamente 3 intentos (delivered)', async () => {
  const nc = await connect({ servers: NATS });
  try {
	const sub = await postJson(`${GW}/v2/subscriptions`, { target_url: `${RCV_INT}/webhook?mode=fail_twice_then_ok`, events: ['test.t2'] });
	const ev = crypto.randomUUID();
	await pub(nc, 'events.test.t2', { event_id: ev, type: 'test.t2', payload: {} });
	const d = await waitFor(async () => ((await (await fetch(`${GW}/v2/subscriptions/${sub.id}/deliveries`)).json()).deliveries || []).find((x) => x.event_id === ev && x.status === 'delivered'));
	assert.equal(d.attempts, 3);
  } finally { await nc.close(); }
});

test('T3: Error 400 hace 1 intento (failed) y suscriptor 10s no retrasa >1s al rapido', async () => {
  const nc = await connect({ servers: NATS });
  try {
	const s400 = await postJson(`${GW}/v2/subscriptions`, { target_url: `${RCV_INT}/webhook?mode=bad_request_400`, events: ['test.t3'] });
	const ev3 = crypto.randomUUID();
	await pub(nc, 'events.test.t3', { event_id: ev3, type: 'test.t3', payload: {} });
	const d3 = await waitFor(async () => ((await (await fetch(`${GW}/v2/subscriptions/${s400.id}/deliveries`)).json()).deliveries || []).find((x) => x.event_id === ev3 && x.status === 'failed'));
	assert.equal(d3.attempts, 1);
	await postJson(`${GW}/v2/subscriptions`, { target_url: `${RCV_INT}/webhook?mode=slow_10s`, events: ['test.t3.race'] });
	const sFast = await postJson(`${GW}/v2/subscriptions`, { target_url: `${RCV_INT}/webhook?mode=ok`, events: ['test.t3.race'] });
	const t0 = Date.now(), evR = crypto.randomUUID();
	await pub(nc, 'events.test.t3.race', { event_id: evR, type: 'test.t3.race', payload: {} });
	await waitFor(async () => ((await (await fetch(`${GW}/v2/subscriptions/${sFast.id}/deliveries`)).json()).deliveries || []).find((x) => x.event_id === evR && x.status === 'delivered'), 3000);
	assert.ok(Date.now() - t0 < 1000);
  } finally { await nc.close(); }
});

test('T4: Reiniciar notify-svc con entrega pendiente completa sin duplicar', async () => {
  const nc = await connect({ servers: NATS });
  try {
	const sub = await postJson(`${GW}/v2/subscriptions`, { target_url: `${RCV_INT}/webhook?mode=fail_twice_then_ok`, events: ['test.t4'] });
	await postJson(`${RCV}/configure`, { secret: sub.secret, mode: 'fail_twice_then_ok', reset: true });
	const ev4 = crypto.randomUUID();
	await pub(nc, 'events.test.t4', { event_id: ev4, type: 'test.t4', payload: {} });
	await waitFor(async () => ((await (await fetch(`${GW}/v2/subscriptions/${sub.id}/deliveries`)).json()).deliveries || []).find((x) => x.event_id === ev4 && x.attempts >= 1));
	execSync('docker compose -f docker-compose.examen.yml restart notify-svc', { stdio: 'ignore' });
	const done = await waitFor(async () => { try { return ((await (await fetch(`${GW}/v2/subscriptions/${sub.id}/deliveries`)).json()).deliveries || []).find((x) => x.event_id === ev4 && x.status === 'delivered'); } catch { return null; } }, 20000);
	assert.equal(done.attempts, 3);
	const hits = (await (await fetch(`${RCV}/received`)).json()).items.filter((i) => i.event_id === ev4 && i.status === 200);
	assert.equal(hits.length, 1);
  } finally { await nc.close(); }
});
