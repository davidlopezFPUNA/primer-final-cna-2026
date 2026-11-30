# ADR-011: Entrega de Webhooks Salientes Firmados, Garantías y Política de Reintentos

- **Estatus:** Aprobado
- **Fecha:** 2026-11-30
- **Contexto:** La plataforma basada en PocketBase (SQLite), `event-bridge` y NATS JetStream (`EVENTS`) requiere notificar en tiempo real a sistemas externos suscritos mediante HTTP POST (`notify-svc`). Los receptores externos pueden presentar fallos transitorios (HTTP `5xx`), limitación de tasa (`429`), latencia elevada (`timeout` > 3s) o rechazar peticiones (`4xx`), y el contenedor `notify-svc` puede reiniciarse mientras existen entregas pendientes.

## Decisión
1. **Garantía de entrega *At-Least-Once* con Idempotencia y Firma HMAC-SHA256:**
   - `notify-svc` garantiza entrega **al menos una vez** (*at-least-once*) mediante persistencia transaccional en SQLite (`notify.db`) antes de confirmar (`ACK`) el mensaje en NATS JetStream.
   - Cada petición saliente incluye `X-Event-Id` (UUID único del evento), `X-Timestamp` (epoch en segundos) y `X-Signature: sha256=<HMAC-SHA256(secret, timestamp + "." + rawBody)>` para autenticar el origen y permitir deduplicación en el receptor.
   - Internamente, `notify-svc` aplica una restricción única `(subscription_id, event_id)` para garantizar que un mismo `event_id` nunca se entregue con éxito dos veces al mismo suscriptor, incluso tras un reinicio del servicio.
2. **Política de Reintentos y Clasificación de Errores:**
   - **Errores transitorios (`5xx`, `429 Too Many Requests`, errores de red o `timeout` estricto de 3s):** Se reintenta con *backoff* exponencial de **1s, 2s, 4s, 8s y 16s** (máximo **5 intentos**). Agotados los 5 intentos, la entrega pasa a estado `failed` y se publica en el stream `DLQ_EVENTS` (`dlq.notify.failed`).
   - **Errores permanentes (`4xx` distinto de `429`, ej. `400`, `401`, `404`):** No se reintenta; la entrega queda inmediatamente en estado `failed` tras el primer intento.
3. **Aislamiento entre Suscriptores:**
   - El despachador ejecuta cada intento HTTP de forma asíncrona e independiente con `AbortController` (timeout de 3s) y planificación persistida en SQLite (`next_retry_at`), evitando que un suscriptor lento (10s) bloquee o retrase las entregas hacia otros suscriptores activos.

## Alternativas Descartadas
- **Entrega *At-Most-Once* (Fire-and-Forget sin persistencia):** Descartada porque cualquier caída momentánea del receptor o reinicio de `notify-svc` causaría pérdida definitiva de eventos sin trazabilidad.
- **Entrega *Exactly-Once* distribuida (2PC sobre HTTP):** Descartada porque HTTP hacia terceros no soporta transacciones distribuidas; *at-least-once* + `X-Event-Id` + firma HMAC-SHA256 es el patrón estándar y verificable.
- **Reintentos solo en memoria (`setTimeout`):** Descartada porque un reinicio del contenedor destruiría la cola de reintentos pendientes.

## Consecuencias
- **Positivas:** Cero pérdida de notificaciones ante reinicios de `notify-svc`, aislamiento completo frente a suscriptores lentos, autenticidad verificable con HMAC-SHA256 y auditoría por suscripción mediante `GET /v2/subscriptions/{id}/deliveries`.
- **Negativas:** Requiere almacenar estado de entregas en volumen local SQLite (`notify.db`) y exige que los receptores externos implementen deduplicación por `X-Event-Id` en caso de reintento por pérdida de respuesta HTTP `200`.
