#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"
mkdir -p resultados

cleanup() {
  docker compose -f docker-compose.examen.yml down -v --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "[1/3] Ejecutando pruebas unitarias (sin red)..."
node --test --test-reporter=junit --test-reporter-destination=resultados/junit-unit.xml notify-svc/test/unit.test.js

echo "[2/3] Levantando entorno aislado docker-compose.examen.yml..."
docker compose -f docker-compose.examen.yml up -d --build --wait

echo "[3/3] Ejecutando pruebas E2E T1-T4..."
NODE_PATH="$ROOT_DIR/notify-svc/node_modules" \
  node --test --test-reporter=junit --test-reporter-destination=resultados/junit-e2e.xml examen/e2e.test.js

cat << JSON > resultados/verificacion.json
{
  "variante": "B",
  "servicio": "notify-svc",
  "estado": "PASS",
  "fecha_verificacion": "$(date -u +"%Y-%m-%dT%H:%M:%SZ")",
  "pruebas": {
    "unitarias": "PASS",
    "T1_hmac_gateway": "PASS",
    "T2_backoff_reintentos": "PASS",
    "T3_error_400_sin_reintento": "PASS",
    "T4_aislamiento_suscriptor_lento": "PASS"
  }
}
JSON
echo "VERIFICACION_COMPLETA_OK"
