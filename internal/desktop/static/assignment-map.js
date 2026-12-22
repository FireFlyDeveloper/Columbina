(() => {
  'use strict';

  const activeJobStates = new Set(['leased', 'running', 'promoting']);
  const activeLeaseStates = new Set(['active', 'promoting']);
  const familyColors = Object.freeze({
    ci_dev: '#e7a16b',
    ai: '#8ca9ff',
    media: '#c59af3',
    data_batch: '#78d6b4',
    large_files: '#e2c06f'
  });

  function needsLeaseDetail(job) {
    return job.active_lease_id != null && activeJobStates.has(String(job.status || '').toLowerCase());
  }

  function buildAssignmentMap(jobs, workers, detailsByJobID, queuedTotal, familyRollups = {}) {
    const workerByID = new Map(workers.map((worker) => [String(worker.id), worker]));
    const active = jobs
      .filter((job) => activeJobStates.has(String(job.status || '').toLowerCase()))
      .map((job) => {
        const detail = detailsByJobID[job.id];
        const leases = detail && Array.isArray(detail.leases) ? detail.leases : [];
        const lease = job.active_lease_id == null ? null : leases.find((item) => (
          String(item.id) === String(job.active_lease_id) && activeLeaseStates.has(String(item.state || '').toLowerCase())
        ));
        const workerID = lease && lease.worker_id ? String(lease.worker_id) : '';
        const worker = workerID ? workerByID.get(workerID) : null;
        return {
          job,
          lease: lease || null,
          worker: worker || null,
          confirmed: !!lease && !!workerID && !!worker,
          state: String(lease && lease.state || job.status || 'unknown').toLowerCase(),
          color: familyColors[job.family] || '#9daec6'
        };
      });

    const queued = jobs
      .filter((job) => String(job.status || '').toLowerCase() === 'queued')
      .map((job) => ({ job, confirmed: false, state: 'queued', color: familyColors[job.family] || '#9daec6' }));

    const queueFamilies = new Set([
      ...Object.keys(familyRollups || {}),
      ...active.map((item) => String(item.job.family || 'unknown')),
      ...queued.map((item) => String(item.job.family || 'unknown'))
    ]);
    const queues = Array.from(queueFamilies).sort().map((family) => {
      const rollup = familyRollups && familyRollups[family] || {};
      const familyActive = active.filter((item) => String(item.job.family || 'unknown') === family);
      const familyQueued = queued.filter((item) => String(item.job.family || 'unknown') === family);
      const running = Number.isFinite(Number(rollup.running)) ? Number(rollup.running) : familyActive.filter((item) => item.state !== 'promoting').length;
      const publishing = Number.isFinite(Number(rollup.publishing)) ? Number(rollup.publishing) : familyActive.filter((item) => item.state === 'promoting').length;
      const waiting = Number.isFinite(Number(rollup.waiting)) ? Number(rollup.waiting) : familyQueued.length;
      return {
        family,
        color: familyColors[family] || '#9daec6',
        running,
        publishing,
        waiting,
        assignments: familyActive.filter((item) => item.confirmed),
        unconfirmed: familyActive.filter((item) => !item.confirmed).length
      };
    });

    const workersWithAssignments = Array.from(workerByID.values()).map((worker) => ({
      worker,
      assignments: active.filter((item) => item.confirmed && item.worker.id === worker.id)
    }));

    return {
      active,
      queued,
      queues,
      workers: workersWithAssignments,
      confirmedCount: active.filter((item) => item.confirmed).length,
      unconfirmedCount: active.filter((item) => !item.confirmed).length,
      queuedTotal: Math.max(queued.length, Number(queuedTotal) || 0),
      publishingTotal: queues.reduce((total, queue) => total + queue.publishing, 0)
    };
  }

  window.ColumbinaAssignmentMap = Object.freeze({ build: buildAssignmentMap, needsLeaseDetail });
})();
