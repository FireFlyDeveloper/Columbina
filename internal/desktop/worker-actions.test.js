const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');

const helperPath = path.join(__dirname, 'static', 'worker-actions.js');

test('coordinator-local workers have no revoke action while remote workers remain revocable', () => {
  assert.ok(fs.existsSync(helperPath), 'desktop worker action policy is missing');
  const context = { window: {} };
  vm.runInNewContext(fs.readFileSync(helperPath, 'utf8'), context, { filename: 'worker-actions.js' });
  const renderAction = context.window.ColumbinaWorkerActions.renderAction;
  const escape = (value) => String(value ?? '').replace(/[&<>"']/g, (char) => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'
  })[char]);

  const localAction = renderAction({ id: 'local-1', name: 'Coordinator worker', status: 'idle', capabilities: { is_local: true } }, escape);
  assert.match(localAction, /Coordinator-managed/);
  assert.doesNotMatch(localAction, /data-revoke=/);

  const remoteAction = renderAction({ id: 'remote-1', name: 'Remote worker', status: 'idle', capabilities: { is_local: false } }, escape);
  assert.match(remoteAction, /data-revoke="remote-1"/);
  assert.match(remoteAction, />Revoke<\/button>/);

  const revokedAction = renderAction({ id: 'old-1', name: 'Old worker', status: 'revoked', capabilities: { is_local: false } }, escape);
  assert.match(revokedAction, /revoked/);
  assert.doesNotMatch(revokedAction, /data-revoke=/);
});

test('paired worker list hides revoked records and shows local readiness without an idle counter', () => {
  assert.ok(fs.existsSync(helperPath), 'desktop worker action policy is missing');
  const context = { window: {} };
  vm.runInNewContext(fs.readFileSync(helperPath, 'utf8'), context, { filename: 'worker-actions.js' });
  const policy = context.window.ColumbinaWorkerActions;
  assert.equal(typeof policy.filterPairedWorkers, 'function', 'paired worker list must exclude revoked records');
  assert.equal(typeof policy.renderAvailability, 'function', 'local availability needs a dedicated display');

  const visible = policy.filterPairedWorkers([
    { id: 'local-1', status: 'idle', capabilities: { is_local: true } },
    { id: 'remote-1', status: 'paired', capabilities: { is_local: false } },
    { id: 'old-1', status: 'revoked', capabilities: { is_local: false } }
  ]);
  assert.deepEqual(Array.from(visible, (worker) => worker.id), ['local-1', 'remote-1']);

  const localAvailability = policy.renderAvailability({
    status: 'idle', capabilities: { is_local: true }, idle: { is_idle: true, idle_seconds: 4450 }
  });
  assert.match(localAvailability, /Always available/);
  assert.doesNotMatch(localAvailability, /4450|idle \(/);

  const remoteAvailability = policy.renderAvailability({
    status: 'idle', capabilities: { is_local: false }, idle: { is_idle: true, idle_seconds: 120 }
  });
  assert.match(remoteAvailability, /idle \(120s\)/);
});
