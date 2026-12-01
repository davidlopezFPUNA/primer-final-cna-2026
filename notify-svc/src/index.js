const http = require('node:http');
const crypto = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');
const { DatabaseSync } = require('node:sqlite');
const { connect, StringCodec, AckPolicy, DeliverPolicy } = require('nats');
const { MAX_ATTEMPTS, signPayload, isRetryableStatus, nextBackoffMs } = require('./webhook');

const PORT = Number(process.env.PORT || 8085);
const NATS_URL = process.env.NATS_URL || 'nats://localhost:4222';
const DB_PATH = process.env.DB_PATH || '/data/notify.db';
const REQUEST_TIMEOUT_MS = Number(process.env.REQUEST_TIMEOUT_MS || 3000);
const POLL_INTERVAL_MS = Number(process.env.POLL_INTERVAL_MS || 200);

fs.mkdirSync(path.dirname(DB_PATH), { recursive: true });
const db = new DatabaseSync(DB_PATH);

db.exec(`
  PRAGMA journal_mode = WAL;
  PRAGMA synchronous = NORMAL;

  CREATE TABLE IF NOT EXISTS subscriptions (
    id TEXT PRIMARY KEY,
    target_url TEXT NOT NULL,
    events_json TEXT NOT NULL,
    secret TEXT NOT NULL,
    active INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL
  );

  CREATE TABLE IF NOT EXISTS deliveries (
    id TEXT PRIMARY KEY,
    subscription_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('pending', 'delivered', 'failed')),
    attempts INTEGER NOT NULL DEFAULT 0,
    last_status_code INTEGER,
    next_retry_at INTEGER NOT NULL,
    in_flight INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL,
    UNIQUE(subscription_id, event_id)
  );
`);

// Al arrancar tras un reinicio, liberar cualquier entrega que hubiera quedado in_flight=1
db.exec(`UPDATE deliveries SET in_flight = 0 WHERE status = 'pending';`);

const metrics = {
  deliveriesTotal: {
    delivered: 0,
    failed: 0,
    retry: 0
  },
  latencyCount: 0,
  latencySumSeconds: 0
};

function logJson(level, message, fields = {}) {
  console.log(JSON.stringify({
    timestamp: new Date().toISOString(),
    level,
    service: 'notify-svc',
    message,
    ...fields
  }));
}

let jsClient = null;
const sc = StringCodec();

async function publishToDlq(delivery, reason) {
  if (!jsClient) return;
  try {
    const dlqEnvelope = {
      failed_at: new Date().toISOString(),
      service: 'notify-svc',
      delivery_id: delivery.id,
      subscription_id: delivery.subscription_id,
      event_id: delivery.event_id,
      event_type: delivery.event_type,
      attempts: delivery.attempts,
      reason,
      payload: JSON.parse(delivery.payload_json)
    };
    await jsClient.publish('dlq.notify.failed', sc.encode(JSON.stringify(dlqEnvelope)));
  } catch (err) {
    logJson('error', 'Error publicando en DLQ_EVENTS', {
      event_id: delivery.event_id,
      subscription_id: delivery.subscription_id,
      error: err.message
    });
  }
}

function enqueueEventForSubscribers(eventObj) {
  const eventId = eventObj.event_id || eventObj.id || crypto.randomUUID();
  const eventType = eventObj.type || eventObj.event || 'unknown';
  const rawEnvelope = JSON.stringify({
    event_id: eventId,
    type: eventType,
    version: eventObj.version || '1.0',
    occurred_at: eventObj.occurred_at || eventObj.timestamp || new Date().toISOString(),
    request_id: eventObj.request_id || null,
    payload: eventObj.payload || eventObj.data || eventObj
  });

  const subs = db.prepare(`SELECT id, events_json FROM subscriptions WHERE active = 1`).all();
  const insertStmt = db.prepare(`
    INSERT OR IGNORE INTO deliveries (
      id, subscription_id, event_id, event_type, payload_json,
      status, attempts, last_status_code, next_retry_at, in_flight, updated_at
    ) VALUES (?, ?, ?, ?, ?, 'pending', 0, NULL, ?, 0, ?)
  `);

  const nowMs = Date.now();
  const nowIso = new Date(nowMs).toISOString();

  for (const sub of subs) {
    const subscribedEvents = JSON.parse(sub.events_json);
    if (subscribedEvents.includes('*') || subscribedEvents.includes(eventType)) {
      const deliveryId = crypto.randomUUID();
      insertStmt.run(deliveryId, sub.id, eventId, eventType, rawEnvelope, nowMs, nowIso);
    }
  }
}

async function processSingleDelivery(row) {
  const sub = db.prepare(`SELECT id, target_url, secret, active FROM subscriptions WHERE id = ?`).get(row.subscription_id);
  if (!sub || !sub.active) {
    db.prepare(`UPDATE deliveries SET status = 'failed', in_flight = 0, updated_at = ? WHERE id = ?`)
      .run(new Date().toISOString(), row.id);
    return;
  }

  // Doble guardia de idempotencia: jamás reenviar una entrega ya marcada como delivered
  const fresh = db.prepare(`SELECT status, attempts FROM deliveries WHERE id = ?`).get(row.id);
  if (!fresh || fresh.status === 'delivered') {
    db.prepare(`UPDATE deliveries SET in_flight = 0 WHERE id = ?`).run(row.id);
    return;
  }

  const attemptNum = fresh.attempts + 1;
  const timestamp = Math.floor(Date.now() / 1000).toString();
  const rawBody = row.payload_json;
  const signature = signPayload(sub.secret, timestamp, rawBody);

  const startHr = process.hrtime.bigint();
  let statusCode = null;
  let errorDetail = null;

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);

  try {
    const res = await fetch(sub.target_url, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Event-Id': row.event_id,
        'X-Timestamp': timestamp,
        'X-Signature': signature
      },
      body: rawBody,
      signal: controller.signal
    });
    statusCode = res.status;
    await res.arrayBuffer().catch(() => {});
  } catch (err) {
    errorDetail = err.name === 'AbortError' ? 'timeout_3s' : err.message;
  } finally {
    clearTimeout(timer);
  }

  const elapsedSec = Number(process.hrtime.bigint() - startHr) / 1e9;
  metrics.latencyCount += 1;
  metrics.latencySumSeconds += elapsedSec;

  const nowMs = Date.now();
  const nowIso = new Date(nowMs).toISOString();

  if (statusCode !== null && statusCode >= 200 && statusCode < 300) {
    db.prepare(`
      UPDATE deliveries
      SET status = 'delivered', attempts = ?, last_status_code = ?, in_flight = 0, updated_at = ?
      WHERE id = ?
    `).run(attemptNum, statusCode, nowIso, row.id);

    metrics.deliveriesTotal.delivered += 1;
    logJson('info', 'Webhook entregado correctamente', {
      event_id: row.event_id,
      subscription_id: row.subscription_id,
      delivery_id: row.id,
      attempt: attemptNum,
      status_code: statusCode,
      latency_ms: Math.round(elapsedSec * 1000)
    });
    return;
  }

  const retryable = isRetryableStatus(statusCode);
  if (retryable && attemptNum < MAX_ATTEMPTS) {
    const delayMs = nextBackoffMs(attemptNum);
    const nextRetryAt = nowMs + delayMs;
    db.prepare(`
      UPDATE deliveries
      SET status = 'pending', attempts = ?, last_status_code = ?, next_retry_at = ?, in_flight = 0, updated_at = ?
      WHERE id = ?
    `).run(attemptNum, statusCode, nextRetryAt, nowIso, row.id);

    metrics.deliveriesTotal.retry += 1;
    logJson('warn', 'Falla transitoria en entrega de webhook; reintento programado', {
      event_id: row.event_id,
      subscription_id: row.subscription_id,
      delivery_id: row.id,
      attempt: attemptNum,
      status_code: statusCode,
      backoff_ms: delayMs,
      error: errorDetail
    });
  } else {
    db.prepare(`
      UPDATE deliveries
      SET status = 'failed', attempts = ?, last_status_code = ?, in_flight = 0, updated_at = ?
      WHERE id = ?
    `).run(attemptNum, statusCode, nowIso, row.id);

    metrics.deliveriesTotal.failed += 1;
    const reason = !retryable
      ? `HTTP ${statusCode} permanente`
      : `Agotados ${attemptNum} intentos (ultimo: ${statusCode || errorDetail})`;

    logJson('error', 'Entrega de webhook fallida definitivamente', {
      event_id: row.event_id,
      subscription_id: row.subscription_id,
      delivery_id: row.id,
      attempt: attemptNum,
      status_code: statusCode,
      reason
    });

    await publishToDlq({ ...row, attempts: attemptNum }, reason);
  }
}

// Bucle despachador no bloqueante: lanza entregas concurrentes sin esperar a suscriptores lentos
setInterval(() => {
  const nowMs = Date.now();
  const dueRows = db.prepare(`
    SELECT * FROM deliveries
    WHERE status = 'pending' AND in_flight = 0 AND next_retry_at <= ?
    ORDER BY next_retry_at ASC
    LIMIT 50
  `).all(nowMs);

  const claimStmt = db.prepare(`UPDATE deliveries SET in_flight = 1 WHERE id = ? AND in_flight = 0 AND status = 'pending'`);

  for (const row of dueRows) {
    const claimed = claimStmt.run(row.id);
    if (claimed.changes === 1) {
      processSingleDelivery(row).catch((err) => {
        db.prepare(`UPDATE deliveries SET in_flight = 0 WHERE id = ?`).run(row.id);
        logJson('error', 'Error inesperado en worker de entrega', {
          event_id: row.event_id,
          subscription_id: row.subscription_id,
          error: err.message
        });
      });
    }
  }
}, POLL_INTERVAL_MS);

async function startNatsConsumer() {
  while (true) {
    try {
      const nc = await connect({ servers: NATS_URL });
      const jsm = await nc.jetstreamManager();
      jsClient = nc.jetstream();

      try {
        await jsm.streams.info('EVENTS');
      } catch {
    await jsm.streams.add({ name: 'EVENTS', subjects: ['events.>', 'pocketbase.>'] });
      }
  await jsm.streams.update('EVENTS', { subjects: ['events.>', 'pocketbase.>'] });
      try {
        await jsm.streams.info('DLQ_EVENTS');
      } catch {
        await jsm.streams.add({ name: 'DLQ_EVENTS', subjects: ['dlq.>'] });
      }

      try {
        await jsm.consumers.info('EVENTS', 'notify-svc-worker');
      } catch {
        await jsm.consumers.add('EVENTS', {
          durable_name: 'notify-svc-worker',
          ack_policy: AckPolicy.Explicit,
          deliver_policy: DeliverPolicy.All
        });
      }

      const consumer = await jsClient.consumers.get('EVENTS', 'notify-svc-worker');
      logJson('info', 'Conectado a NATS JetStream y consumiendo events.>', { nats_url: NATS_URL });

      const messages = await consumer.consume();
      for await (const msg of messages) {
        try {
          const parsed = JSON.parse(sc.decode(msg.data));
          enqueueEventForSubscribers(parsed);
          msg.ack();
        } catch (err) {
          logJson('error', 'Payload inválido recibido desde NATS', { error: err.message });
          msg.term();
        }
      }
    } catch (err) {
      logJson('warn', 'Esperando disponibilidad de NATS JetStream...', { error: err.message });
      await new Promise((r) => setTimeout(r, 2000));
    }
  }
}

function sendJson(res, statusCode, data, extraHeaders = {}) {
  const body = JSON.stringify(data);
  res.writeHead(statusCode, {
    'Content-Type': 'application/json',
    'Content-Length': Buffer.byteLength(body),
    ...extraHeaders
  });
  res.end(body);
}

function readJsonBody(req) {
  return new Promise((resolve, reject) => {
    let raw = '';
    req.on('data', (chunk) => {
      raw += chunk;
      if (raw.length > 1024 * 1024) reject(new Error('Payload demasiado grande'));
    });
    req.on('end', () => {
      try {
        resolve(raw ? JSON.parse(raw) : {});
      } catch {
        reject(new Error('JSON inválido'));
      }
    });
    req.on('error', reject);
  });
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  const pathname = url.pathname;
  const reqId = req.headers['x-request-id'] || crypto.randomUUID();
  res.setHeader('X-Request-ID', reqId);

  if (req.method === 'GET' && pathname === '/healthz') {
    return sendJson(res, 200, { status: 'ok', service: 'notify-svc' });
  }

  if (req.method === 'GET' && pathname === '/metrics') {
    const lines = [
      '# HELP notify_deliveries_total Total de intentos y resultados de entrega de webhooks',
      '# TYPE notify_deliveries_total counter',
      `notify_deliveries_total{result="delivered"} ${metrics.deliveriesTotal.delivered}`,
      `notify_deliveries_total{result="failed"} ${metrics.deliveriesTotal.failed}`,
      `notify_deliveries_total{result="retry"} ${metrics.deliveriesTotal.retry}`,
      '# HELP notify_delivery_latency_seconds Latencia acumulada de entregas HTTP salientes',
      '# TYPE notify_delivery_latency_seconds summary',
      `notify_delivery_latency_seconds_sum ${metrics.latencySumSeconds.toFixed(6)}`,
      `notify_delivery_latency_seconds_count ${metrics.latencyCount}`
    ];
    const body = lines.join('\n') + '\n';
    res.writeHead(200, { 'Content-Type': 'text/plain; version=0.0.4' });
    return res.end(body);
  }

  // POST /v2/subscriptions (R1)
  if (req.method === 'POST' && pathname === '/v2/subscriptions') {
    try {
      const body = await readJsonBody(req);
      if (!body.target_url || !Array.isArray(body.events) || body.events.length === 0) {
        return sendJson(res, 400, { error: 'target_url y events[] son obligatorios', request_id: reqId });
      }
      new URL(body.target_url); // valida formato URI

      const id = `sub_${crypto.randomBytes(6).toString('hex')}`;
      const secret = `whsec_${crypto.randomBytes(24).toString('hex')}`;
      const createdAt = new Date().toISOString();

      db.prepare(`
        INSERT INTO subscriptions (id, target_url, events_json, secret, active, created_at)
        VALUES (?, ?, ?, ?, 1, ?)
      `).run(id, body.target_url, JSON.stringify(body.events), secret, createdAt);

      logJson('info', 'Suscripción creada', { subscription_id: id, target_url: body.target_url, events: body.events });

      return sendJson(res, 201, {
        id,
        target_url: body.target_url,
        events: body.events,
        secret,
        created_at: createdAt
      });
    } catch (err) {
      return sendJson(res, 400, { error: err.message, request_id: reqId });
    }
  }

  // GET /v2/subscriptions (R1 - sin exponer secret)
  if (req.method === 'GET' && pathname === '/v2/subscriptions') {
    const rows = db.prepare(`SELECT id, target_url, events_json, created_at FROM subscriptions WHERE active = 1 ORDER BY created_at DESC`).all();
    const items = rows.map((r) => ({
      id: r.id,
      target_url: r.target_url,
      events: JSON.parse(r.events_json),
      created_at: r.created_at
    }));
    return sendJson(res, 200, { items });
  }

  // DELETE /v2/subscriptions/{id} (R1)
  const deleteMatch = pathname.match(/^\/v2\/subscriptions\/([^/]+)$/);
  if (req.method === 'DELETE' && deleteMatch) {
    const subId = deleteMatch[1];
    const info = db.prepare(`UPDATE subscriptions SET active = 0 WHERE id = ? AND active = 1`).run(subId);
    if (info.changes === 0) {
      return sendJson(res, 404, { error: 'Suscripción no encontrada', request_id: reqId });
    }
    logJson('info', 'Suscripción eliminada', { subscription_id: subId });
    return sendJson(res, 200, { deleted: true, id: subId });
  }

  // GET /v2/subscriptions/{id}/deliveries (R4)
  const deliveriesMatch = pathname.match(/^\/v2\/subscriptions\/([^/]+)\/deliveries$/);
  if (req.method === 'GET' && deliveriesMatch) {
    const subId = deliveriesMatch[1];
    const sub = db.prepare(`SELECT id FROM subscriptions WHERE id = ?`).get(subId);
    if (!sub) {
      return sendJson(res, 404, { error: 'Suscripción no encontrada', request_id: reqId });
    }
    const rows = db.prepare(`
      SELECT id, event_id, event_type, status, attempts, last_status_code, updated_at
      FROM deliveries
      WHERE subscription_id = ?
      ORDER BY updated_at ASC
    `).all(subId);
    return sendJson(res, 200, {
      subscription_id: subId,
      deliveries: rows
    });
  }

  return sendJson(res, 404, { error: 'Ruta no encontrada', request_id: reqId });
});

server.listen(PORT, '0.0.0.0', () => {
  logJson('info', `notify-svc escuchando en puerto ${PORT}`, { port: PORT, db_path: DB_PATH });
  startNatsConsumer();
});
