const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');

const staticDir = path.join(__dirname, 'static');
const html = fs.readFileSync(path.join(staticDir, 'index.html'), 'utf8');
const app = fs.readFileSync(path.join(staticDir, 'app.js'), 'utf8');

function assertNotPresent(source, fragment, message) {
  assert.equal(source.includes(fragment), false, message);
}

test('Home uses one Coordinator and Worker runtime toggle with status inside each section', () => {
  for (const id of [
    'btn-coord-start', 'btn-coord-stop', 'btn-worker-start', 'btn-worker-stop',
    'btn-cluster-start-coord', 'w-btn-start', 'w-btn-stop',
    'home-coord-badge', 'home-worker-badge', 'home-hero-coord-text', 'home-hero-worker-text'
  ]) {
    assertNotPresent(html, `id="${id}"`, `duplicate homepage control or status remains: ${id}`);
  }
  for (const id of ['btn-coord-start', 'btn-coord-stop', 'btn-worker-start', 'btn-worker-stop', 'btn-cluster-start-coord', 'w-btn-start', 'w-btn-stop']) {
    assertNotPresent(app, id, `stale Start/Stop event or render reference remains: ${id}`);
  }

  assert.match(html, /id="home-coord-toggle"[^>]*role="switch"/);
  assert.match(html, /id="home-worker-toggle"[^>]*role="switch"/);
  assert.match(html, /id="home-coord-runtime-state">Not running<\/span>/);
  assert.match(html, /id="home-worker-runtime-state">Not running<\/span>/);
  assert.match(html, /<dt>Name<\/dt><dd[^>]*id="home-worker-name"/);
  assert.match(app, /homeCoordToggle\.checked = cRun/);
  assert.match(app, /homeWorkerToggle\.checked = wRun/);
  assert.match(app, /w\.config\.worker_name/);
  assert.match(app, /home-coord-runtime-state/);
  assert.match(app, /home-worker-runtime-state/);
  assert.match(app, /home-coord-toggle/);
  assert.match(app, /home-worker-toggle/);
});
