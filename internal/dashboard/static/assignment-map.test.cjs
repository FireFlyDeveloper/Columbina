const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');

const root = path.resolve(__dirname, '..', '..');
function loadAPI(surface) {
  const filename = path.join(root, surface, 'static', 'assignment-map.js');
  const context = { window: {} };
  vm.runInNewContext(fs.readFileSync(filename, 'utf8'), context, { filename });
  return context.window.ColumbinaAssignmentMap;
}

const workers = [
  { id: 'worker-a', name: 'Studio PC', status: 'busy', os: 'linux', arch: 'amd64' },
  { id: 'worker-b', name: 'Render PC', status: 'idle', os: 'windows', arch: 'amd64' }
];
const jobs = [
  { id: 'job-run', name: 'Render scene', family: 'media', status: 'running', active_lease_id: 22 },
  { id: 'job-publish', name: 'Package frames', family: 'ci_dev', status: 'promoting', active_lease_id: 33 },
  { id: 'job-queued', name: 'Next render', family: 'media', status: 'queued' },
  { id: 'job-unknown', name: 'Lease pending detail', family: 'ai', status: 'running', active_lease_id: 44 },
  { id: 'job-stale', name: 'Lease settled during refresh', family: 'ai', status: 'running', active_lease_id: 55 }
];
const details = {
  'job-run': { leases: [
    { id: 21, worker_id: 'worker-a', state: 'completed' },
    { id: 22, worker_id: 'worker-b', state: 'active' }
  ] },
  'job-publish': { leases: [{ id: 33, worker_id: 'worker-a', state: 'promoting' }] },
  'job-unknown': null,
  'job-stale': { leases: [{ id: 55, worker_id: 'worker-a', state: 'completed' }] }
};

test('connects only jobs to the worker holding their current active lease', () => {
  for (const surface of ['dashboard', 'desktop']) {
    const model = loadAPI(surface).build(jobs, workers, details, 10);
    const connections = model.active.filter((item) => item.confirmed).map((item) => [item.job.id, item.worker.id]);
    assert.deepEqual(JSON.parse(JSON.stringify(connections)), [['job-run', 'worker-b'], ['job-publish', 'worker-a']]);
    assert.equal(model.confirmedCount, 2);
    assert.equal(model.unconfirmedCount, 2);
    assert.equal(model.queuedShown, 1);
    assert.equal(model.queuedTotal, 10);
    assert.equal(model.workers.find((item) => item.worker.id === 'worker-a').assignments.length, 1);
    assert.equal(model.workers.find((item) => item.worker.id === 'worker-b').assignments.length, 1);
  }
});

test('does not invent a device assignment when lease detail is missing or no longer active', () => {
  for (const surface of ['dashboard', 'desktop']) {
    const model = loadAPI(surface).build(jobs, workers, details, 10);
    assert.equal(model.active.find((item) => item.job.id === 'job-unknown').confirmed, false);
    assert.equal(model.active.find((item) => item.job.id === 'job-stale').confirmed, false);
    assert.equal(model.queued[0].confirmed, false);
  }
});

test('bounds visible queued nodes while retaining the live server queue count', () => {
  const many = Array.from({ length: 12 }, (_, index) => ({ id: `q${index}`, status: 'queued', family: 'ai' }));
  const model = loadAPI('dashboard').build(many, workers, {}, 19);
  assert.equal(model.queuedShown, 8);
  assert.equal(model.queuedTotal, 19);
});

test('fetches lease details only for jobs that are currently active', () => {
  for (const surface of ['dashboard', 'desktop']) {
    const api = loadAPI(surface);
    assert.equal(api.needsLeaseDetail(jobs[0]), true);
    assert.equal(api.needsLeaseDetail(jobs[1]), true);
    assert.equal(api.needsLeaseDetail(jobs[2]), false);
    assert.equal(api.needsLeaseDetail({ id: 'done', status: 'completed', active_lease_id: 22 }), false);
  }
});
