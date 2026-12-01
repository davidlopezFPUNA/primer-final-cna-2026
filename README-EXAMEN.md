# Primer Final — Arquitectura WEB (2026) · Variante B: Webhooks Salientes Firmados (`notify-svc`)

- **Alumno:** David López (`davidlopezFPUNA`)
- **Rama oficial:** `Primer-Final-CNA` (partiendo del commit base `54a5fcd` / `v2.0.0`)
- **Variante seleccionada:** **B — Webhooks Salientes Firmados (`notify-svc`)**

## 1. Diseño y Artefactos
- **ADR:** `examen/adr/ADR-011-webhooks-salientes-firmados.md` (persistencia SQLite nativa `node:sqlite`, firma HMAC-SHA256 `X-Signature`, política de reintentos exponenciales `1, 2, 4, 8, 16s`, aislamiento por suscriptor con `AbortController` de `3s`, y *Dead Letter Queue* `DLQ_EVENTS` en NATS JetStream).
- **Contrato OpenAPI 3.1:** `examen/contratos/notify-svc.openapi.yaml` (`/v2/subscriptions`, `/v2/subscriptions/{id}`, `/v2/subscriptions/{id}/deliveries`).
- **Diagrama de secuencia:** `examen/diagramas/webhook-retry-sequence.mmd`.

## 2. Reproducción Local y Verificación Automatizada

    make examen-test   # Pruebas unitarias HMAC-SHA256 y backoff (sin red)
    make examen-e2e    # Levanta stack aislado, ejecuta T1-T4 y genera resultados/verificacion.json

### Cobertura de Pruebas Obligatorias (`T1–T4`)
- **T1 (`PASS`):** Registro vía Nginx gateway (`/v2/subscriptions`), consumo desde NATS JetStream (`EVENTS`) y validación criptográfica `X-Signature` en el receptor falso (`examen/stubs/webhook-receiver.js`).
- **T2 (`PASS`):** Simulación `500 -> 500 -> 200` con *backoff* exponencial (`1s`, `2s`), alcanzando `status = delivered` en `attempts = 3`.
- **T3 (`PASS`):** Error permanente `HTTP 400` marcado inmediatamente como `failed` sin reintentos (`attempts = 1`).
- **T4 (`PASS`):** Suscriptor lento (`10s`) abortado por timeout de `3s` sin bloquear al suscriptor rápido (`< 2.5s`).

## 3. Experimentos de Resiliencia y Rendimiento (`E1` y `E2`)
Evidencias reales capturadas mediante `examen/run-experimentos.js` en `examen/evidencias/experimentos-e1-e2.json`:

| Experimento | Escenario Medido | Resultado Real Obtenido |
| :--- | :--- | :--- |
| **E1: Reinicio en caliente** | `docker compose restart notify-svc` con reintento pendiente en SQLite | Recuperación tras `10 572 ms`, estado final `delivered` (`attempts = 3`), **`0` entregas HTTP 200 duplicadas** |
| **E2: Aislamiento bajo carga** | 10 eventos concurrentes (suscriptor lento `10s` vs rápido `200 OK`) | Suscriptor rápido completó los 10 eventos en **`351 ms` totales (`35.1 ms`/evento)** |

## 4. Sustento Conceptual
1. **Desacoplamiento Event-Driven y Semántica *At-Least-Once*:** `notify-svc` actúa como consumidor durable sobre el *stream* `EVENTS` de NATS JetStream, confirmando (`ACK`) el mensaje en el broker solo tras persistir la entrega en `notify.db` (SQLite con modo WAL). Esto garantiza durabilidad ante caídas del proceso sin frenar al productor (`event-bridge` / PocketBase).
2. **Idempotencia y Seguridad en el Receptor:** Dado que una entrega *at-least-once* puede reenviarse tras un timeout de red, cada solicitud incluye `X-Event-Id` (clave de deduplicación en el receptor), `X-Timestamp` (ventana anti-replay) y `X-Signature: sha256=<HMAC(secret, timestamp + "." + raw_body)>` verificada en tiempo constante (`crypto.timingSafeEqual`).
3. **Aislamiento de Fallos (*Bulkhead* Lógico y *Timeouts*):** Cada suscriptor se despacha con su propio `AbortController` (`3000 ms`), evitando que un extremo lento agote los descriptores o bloquee el despacho de otros suscriptores activos.

### Capturas de Evidencia en Ejecución

![Verificación E2E T1-T4](examen/evidencias/evidencia-e2e-t1-t4.svg)

![Experimentos E1 y E2](examen/evidencias/evidencia-experimentos-e1-e2.svg)

![GitHub Actions CI](examen/evidencias/evidencia-github-actions.svg)
