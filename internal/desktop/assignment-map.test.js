const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');

const source = fs.readFileSync(path.join(__dirname, 'static', 'assignment-map.js'), 'utf8');
const context = { window: {} };
vm.runInNewContext(source, context, { filename: 'assignment-map.js' });
const assignmentMap = context.window.ColumbinaAssignmentMap;

const plain = (value) => JSON.parse(JSON.stringify(value));

test('groups live and waiting jobs by workload family with only confirmed worker assignments', () => {
  const jobs = [
    { id: 'j-run', name: 'build-linux', family: 'ci_dev', status: 'running', active_lease_id: 1 },
    { id: 'j-publish', name: 'publish-build', family: 'ci_dev', status: 'promoting', active_lease_id: 2 },
    { id: 'j-wait', name: 'lint-next', family: 'ci_dev', status: 'queued' },
    { id: 'j-batch', name: 'index-docs', family: 'data_batch', status: 'queued' },
    { id: 'j-stale', name: 'old-render', family: 'media', status: 'running', active_lease_id: 99 }
  ];
  const workers = [
    { id: 'w-linux', name: 'Linux node', status: 'busy', active_slots: 1, max_concurrent_jobs: 3 },
    { id: 'w-local', name: 'Local node', status: 'busy', active_slots: 1, max_concurrent_jobs: 2 }
  ];
  const details = {
    'j-run': { leases: [{ id: 1, state: 'active', worker_id: 'w-linux' }] },
    'j-publish': { leases: [{ id: 2, state: 'promoting', worker_id: 'w-local' }] },
    'j-stale': { leases: [{ id: 99, state: 'active', worker_id: 'missing-worker' }] }
  };
  const rollups = {
    ci_dev: { running: 1, waiting: 1, publishing: 1 },
    data_batch: { running: 0, waiting: 1, publishing: 0 },
    media: { running: 1, waiting: 0, publishing: 0 }
  };

  const model = plain(assignmentMap.build(jobs, workers, details, 2, rollups));
  const ciQueue = model.queues.find((queue) => queue.family === 'ci_dev');
  assert.deepEqual(
    { running: ciQueue.running, waiting: ciQueue.waiting, publishing: ciQueue.publishing },
    { running: 1, waiting: 1, publishing: 1 }
  );
  assert.deepEqual(ciQueue.assignments.map((item) => [item.worker.id, item.state]), [
    ['w-linux', 'active'],
    ['w-local', 'promoting']
  ]);
  assert.equal(model.queues.find((queue) => queue.family === 'data_batch').assignments.length, 0);
  assert.equal(model.queues.find((queue) => queue.family === 'media').assignments.length, 0);
  assert.equal(model.unconfirmedCount, 1);
  assert.equal(model.workers.length, 2, 'a stale worker join must not create a synthetic target node');
});
