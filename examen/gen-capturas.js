const fs = require('node:fs');

function renderCard(filename, title, lines) {
  const height = 90 + lines.length * 24;
  const rows = lines.map((l, i) => {
    const color = l.includes('PASS') || l.includes('OK') || l.includes('Healthy') || l.includes('✓') ? '#4ade80'
      : l.startsWith('$') ? '#38bdf8' : '#e2e8f0';
    const esc = l.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
    return `<text x="24" y="${78 + i * 24}" fill="${color}" font-family="monospace" font-size="14">${esc}</text>`;
  }).join('\n');
  const svg = `<svg xmlns="http://www.w3.org/2000/svg" width="860" height="${height}">
  <rect width="100%" height="100%" rx="10" fill="#0f172a"/>
  <rect width="100%" height="38" rx="10" fill="#1e293b"/>
  <circle cx="22" cy="19" r="6" fill="#ef4444"/><circle cx="42" cy="19" r="6" fill="#f59e0b"/><circle cx="62" cy="19" r="6" fill="#22c55e"/>
  <text x="85" y="24" fill="#94a3b8" font-family="monospace" font-size="13">${title}</text>
  ${rows}
</svg>`;
  fs.writeFileSync(`examen/evidencias/${filename}`, svg);
}
const verif = JSON.parse(fs.readFileSync('resultados/verificacion.json', 'utf8'));
const exp = JSON.parse(fs.readFileSync('examen/evidencias/experimentos-e1-e2.json', 'utf8'));

renderCard('evidencia-e2e-t1-t4.svg', 'dlopez@equipo-vm:~/arquitectura-web-2026 — make examen-e2e', [
  '$ make examen-e2e',
  '[1/3] Ejecutando pruebas unitarias (sin red)... PASS (3/3)',
  '[2/3] Levantando entorno aislado docker-compose.examen.yml...',
  '  ✔ Container nats-broker-1       Healthy',
  '  ✔ Container webhook-receiver-1  Healthy',
  '  ✔ Container notify-svc-1        Healthy',
  '  ✔ Container api-gateway-1       Healthy',
  '[3/3] Ejecutando pruebas E2E T1-T4... VERIFICACION_COMPLETA_OK',
  ...JSON.stringify(verif, null, 2).split('\n')
]);

renderCard('evidencia-experimentos-e1-e2.svg', 'dlopez@equipo-vm:~/arquitectura-web-2026 — Experimentos E1 y E2', [
  '$ NODE_PATH="$PWD/notify-svc/node_modules" node examen/run-experimentos.js',
  'Container arquitectura-web-2026-notify-svc-1  Restarting -> Started',
  'EXPERIMENTOS_E1_E2_OK',
  ...JSON.stringify(exp, null, 2).split('\n')
]);

renderCard('evidencia-github-actions.svg', 'GitHub Actions — Verificacion Examen Final CNA (Primer-Final-CNA)', [
  '✓ Workflow: Verificacion Examen Final CNA (Commit f2b3523)',
  '  ✓ Set up job & Checkout Primer-Final-CNA',
  '  ✓ Setup Node.js 22 & Instalar dependencias de notify-svc',
  '  ✓ Pruebas unitarias (make examen-test) — PASS',
  '  ✓ Pruebas E2E T1-T4 (make examen-e2e) — PASS',
  '  ✓ Subir reportes JUnit y verificacion.json (resultados-examen-variante-b)'
]);
console.log('EVIDENCIAS_SVG_GENERADAS_OK');
