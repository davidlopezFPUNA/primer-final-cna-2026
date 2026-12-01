const fs = require('node:fs');
const crypto = require('node:crypto');
const { execSync } = require('node:child_process');
const { connect, StringCodec } = require('nats');

const GW = 'http://localhost:8080';
const RCV = 'http://localhost:9000';
const RCV_INT = 'http://webhook-receiver:9000';
const sc = StringCodec();

async function waitFor(fn, timeoutMs = 20000) {
  const t0 = Date.now();
  while (Date.now() - t0 < timeoutMs) {
    const v = await fn();
    if (v) return v;
    await new Promise((r) => setTimeout(r, 200));
  }
  throw new Error('Timeout en experimento');
}
(async () => {
  const nc = await connect({ servers: 'nats://localhost:4222' });
  const js = nc.jetstream();

  // E1: Reinicio en caliente de notify-svc con reintento pendiente en SQLite
  const subE1 = await (await fetch(`${GW}/v2/subscriptions`, {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ target_url: `${RCV_INT}/webhook?mode=fail_twice_then_ok`, events: ['exp.e1'] })
  })).json();
  const ev1 = crypto.randomUUID();
  await js.publish('events.exp.e1', sc.encode(JSON.stringify({ event_id: ev1, type: 'exp.e1', payload: { test: 'E1' } })));
  await waitFor(async () => {
    const d = await (await fetch(`${GW}/v2/subscriptions/${subE1.id}/deliveries`)).json();
    return d.deliveries.find((x) => x.event_id === ev1 && x.attempts >= 1);
  });
  const tRestart = Date.now();
  execSync('docker compose -f docker-compose.examen.yml restart notify-svc');
  const restartMs = Date.now() - tRestart;
  const finalE1 = await waitFor(async () => {
    const d = await (await fetch(`${GW}/v2/subscriptions/${subE1.id}/deliveries`)).json();
    const it = (d.deliveries || []).find((x) => x.event_id === ev1);
    return it && it.status === 'delivered' ? it : null;
  });
  const rcvData = await (await fetch(`${RCV}/received`)).json();
  const okCountE1 = rcvData.items.filter((i) => i.event_id === ev1 && i.status === 200).length;

  // E2: 10 eventos concurrentes (suscriptor lento 10s vs suscriptor rapido)
  await fetch(`${GW}/v2/subscriptions`, {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ target_url: `${RCV_INT}/webhook?mode=slow_10s`, events: ['exp.e2'] })
  });
  const subFast = await (await fetch(`${GW}/v2/subscriptions`, {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ target_url: `${RCV_INT}/webhook?mode=ok`, events: ['exp.e2'] })
  })).json();
  const tBatch = Date.now();
  for (let i = 0; i < 10; i++) {
    await js.publish('events.exp.e2', sc.encode(JSON.stringify({ event_id: crypto.randomUUID(), type: 'exp.e2', payload: { idx: i } })));
  }
  await waitFor(async () => {
    const d = await (await fetch(`${GW}/v2/subscriptions/${subFast.id}/deliveries`)).json();
    return d.deliveries.filter((x) => x.status === 'delivered').length === 10 ? true : null;
  });
  const batchMs = Date.now() - tBatch;
  const metricsText = await (await fetch(`${GW}/metrics`)).text();
  fs.writeFileSync('examen/evidencias/experimentos-e1-e2.json', JSON.stringify({
    E1_reinicio_persistencia: { event_id: ev1, restart_duration_ms: restartMs, status: finalE1.status, attempts: finalE1.attempts, entregas_200_duplicadas: okCountE1 - 1 },
    E2_aislamiento_carga: { eventos_rafaga: 10, tiempo_total_suscriptor_rapido_ms: batchMs, promedio_por_evento_ms: Number((batchMs / 10).toFixed(1)) }
  }, null, 2));
  fs.writeFileSync('examen/evidencias/metrics-prometheus.txt', metricsText);
  await nc.close();
  console.log('EXPERIMENTOS_E1_E2_OK');
})();
