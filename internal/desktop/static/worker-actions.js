(() => {
  'use strict';

  function renderAction(worker, escapeHTML) {
    const status = String(worker && worker.status || '').toLowerCase();
    if (status === 'revoked') return '<span class="hint">revoked</span>';

    const capabilities = worker && worker.capabilities || {};
    if (capabilities.is_local) return '<span class="hint">Coordinator-managed</span>';

    return `<button type="button" class="btn btn-danger btn-sm" data-revoke="${escapeHTML(worker.id)}" data-name="${escapeHTML(worker.name)}">Revoke</button>`;
  }

  function filterPairedWorkers(workers) {
    return (Array.isArray(workers) ? workers : []).filter((worker) => (
      String(worker && worker.status || '').toLowerCase() !== 'revoked'
    ));
  }

  function renderAvailability(worker) {
    const status = String(worker && worker.status || '').toLowerCase();
    if (status === 'revoked') return 'revoked';
    if (worker && worker.capabilities && worker.capabilities.is_local) {
      if (['busy', 'paused', 'offline', 'draining'].includes(status)) return status;
      return 'Always available';
    }
    const idle = worker && worker.idle || {};
    return `${idle.is_idle ? 'idle' : 'active'} (${Number(idle.idle_seconds) || 0}s)`;
  }

  window.ColumbinaWorkerActions = Object.freeze({ filterPairedWorkers, renderAction, renderAvailability });
})();
