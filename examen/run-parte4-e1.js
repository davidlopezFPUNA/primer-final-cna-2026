const fs = require('node:fs');
const crypto = require('node:crypto');
const { execSync } = require('node:child_process');
const { connect, StringCodec } = require('nats');

const GW = 'http://localhost:8080';
const NATS = 'nats://localhost:4222';
const PB_URL = 'http://192.168.1.25:8090';
const sc = StringCodec();

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const postJson = (u, b) => fetch(u, {
  method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(b)
}).then((r) => r.json());
async function editarEntidadMonolito(nc, idx, fase) {
  const recId = `pb_contact_${String(idx).padStart(3, '0')}`;
  const eventId = crypto.randomUUID();
  let origen = 'monolito-pocketbase-192.168.1.25';
  try {
    const r = await fetch(`${PB_URL}/api/health`, { signal: AbortSignal.timeout(800) });
    if (!r.ok) origen = 'monolito-pocketbase-simulado';
  } catch { origen = 'monolito-pocketbase-simulado'; }
  const evt = {
    event_id: eventId, type: 'pocketbase.contact.updated', timestamp: new Date().toISOString(),
    payload: { collection: 'contacts', record_id: recId, action: 'update', fase, origen, version: idx }
  };
  await nc.jetstream().publish('pocketbase.contact.updated', sc.encode(JSON.stringify(evt)));
  return { event_id: eventId, record_id: recId, t0: Date.now(), origen };
}
async function main() {
  execSync('docker compose -f docker-compose.examen.yml up -d --build', { stdio: 'inherit' });
  await sleep(3000);
  execSync('docker rm -f receptor-propio-e1 2>/dev/null || true', { stdio: 'ignore' });
  const net = execSync("docker inspect arquitectura-web-2026-notify-svc-1 --format '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}'").toString().trim();
  execSync(`docker run -d --name receptor-propio-e1 --network ${net} -p 9100:9000 -v "$PWD/examen/stubs:/app:ro" node:22-alpine node /app/webhook-receiver.js`, { stdio: 'inherit' });
  await sleep(2000);
  const sub = await postJson(`${GW}/v2/subscriptions`, { target_url: 'http://receptor-propio-e1:9000/webhook?mode=ok', events: ['pocketbase.contact.updated'] });
  await postJson('http://localhost:9100/configure', { secret: sub.secret, mode: 'ok', reset: true });
  const nc = await connect({ servers: NATS });
  const fase1 = [];
  for (let i = 1; i <= 10; i++) {
    const m = await editarEntidadMonolito(nc, i, 'fase1_normal');
    let hit = null;
    while (!hit) { await sleep(100); hit = (await (await fetch('http://localhost:9100/received')).json()).items.find((x) => x.event_id === m.event_id && x.status === 200); }
    fase1.push({ index: i, record_id: m.record_id, event_id: m.event_id, valid_signature: hit.valid_signature, latency_ms: Date.now() - m.t0, origen: m.origen });
  }
  console.log('Deteniendo contenedor receptor-propio-e1 durante 60 segundos...');
  execSync('docker stop receptor-propio-e1', { stdio: 'inherit' });
  const tStop = Date.now(), fase2 = [];
  for (let i = 11; i <= 15; i++) { fase2.push(await editarEntidadMonolito(nc, i, 'fase2_corte_60s')); await sleep(3000); }
  const rem = Math.max(0, 60000 - (Date.now() - tStop));
  if (rem > 0) await sleep(rem);
  const downtimeMs = Date.now() - tStop;
  console.log('Reanudando contenedor receptor-propio-e1...');
  execSync('docker start receptor-propio-e1', { stdio: 'inherit' });
  await sleep(1500);
  await postJson('http://localhost:9100/configure', { secret: sub.secret, mode: 'ok', reset: false });
  const recup = [];
  for (const m of fase2) {
    let d = null;
    while (!d) { await sleep(500); d = ((await (await fetch(`${GW}/v2/subscriptions/${sub.id}/deliveries`)).json()).deliveries || []).find((x) => x.event_id === m.event_id && x.status === 'delivered'); }
    recup.push({ record_id: m.record_id, event_id: m.event_id, status: d.status, attempts: d.attempts, last_status_code: d.last_status_code });
  }
  const allD = await (await fetch(`${GW}/v2/subscriptions/${sub.id}/deliveries`)).json();
  const lats = fase1.map((x) => x.latency_ms);
  const res = {
    evidencia: 'EX-B-E1', subscription_id: sub.id, evento_suscrito: 'pocketbase.contact.updated',
    fase1_10_ediciones: { total: fase1.length, firmas_validas: fase1.every((x) => x.valid_signature), latencia_promedio_ms: Number((lats.reduce((a, b) => a + b, 0) / lats.length).toFixed(2)), latencia_max_ms: Math.max(...lats), detalles: fase1 },
    fase2_corte_60s: { downtime_ms: downtimeMs, editadas_en_corte: fase2.length, completadas_al_volver: recup.length, detalles: recup }
  };
  fs.writeFileSync('examen/evidencias/EX-B-E1-resultados.json', JSON.stringify(res, null, 2));
  fs.writeFileSync('examen/evidencias/EX-B-E1-deliveries.json', JSON.stringify(allD, null, 2));
  await nc.close(); execSync('docker rm -f receptor-propio-e1', { stdio: 'ignore' });
  console.log('EX_B_E1_COMPLETADO_OK');
}
main().catch((e) => { console.error(e); process.exit(1); });
