# Formato de Petición HTTP Saliente (Webhook) — `notify-svc`

- **Método:** `POST` hacia `target_url` del suscriptor activo
- **Content-Type:** `application/json; charset=utf-8`
- **Timeout por intento:** `3000 ms` (`AbortController`)

## Cabeceras Obligatorias (`R2`)
| Cabecera | Formato / Ejemplo | Descripción |
| :--- | :--- | :--- |
| `X-Event-Id` | UUID v4 (`b77e801b-208c-...`) | Identificador único del evento para deduplicación idempotente en el receptor. |
| `X-Timestamp` | Epoch en segundos (`1796084279`) | Marca temporal de emisión para prevenir ataques de repetición (*replay*). |
| `X-Signature` | `sha256=<hex_64>` | Firma `HMAC-SHA256(secret, timestamp + "." + raw_body)` verificable en tiempo constante. |

## Cuerpo JSON (`raw_body`)
```json
{
  "event_id": "b77e801b-208c-4ed1-8980-2a34a2449db6",
  "type": "entity.updated",
  "timestamp": "2026-12-01T00:17:59Z",
  "payload": {
    "collection": "items",
    "record_id": "rec_001",
    "action": "update"
  }
}
