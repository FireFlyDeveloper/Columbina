(() => {
  'use strict';

  function render(model, esc) {
    const summary = document.getElementById('assignment-summary');
    const jobHost = document.getElementById('assignment-jobs');
    const workerHost = document.getElementById('assignment-machines');
    const stage = document.getElementById('assignment-stage');
    const edgeLayer = document.getElementById('assignment-edges');
    if (!summary || !jobHost || !workerHost || !stage || !edgeLayer) return;

    const parts = [`${model.confirmedCount} confirmed assignment${model.confirmedCount === 1 ? '' : 's'}`, `${model.queuedTotal} queued`];
    if (model.unconfirmedCount) parts.push(`${model.unconfirmedCount} lease${model.unconfirmedCount === 1 ? '' : 's'} awaiting detail`);
    summary.textContent = parts.join(' · ');

    const activeNodes = model.active.map((link) => {
      const label = link.confirmed ? (link.state === 'promoting' ? 'Publishing' : 'Running') : 'Lease unconfirmed';
      const routeState = link.confirmed ? link.state : 'unconfirmed';
      const machine = link.confirmed ? link.worker.name : 'Assignment not confirmed';
      const family = esc(link.job.family || 'job');
      return `<article class="assignment-node assignment-job" data-route-state="${esc(routeState)}" data-route-color="${esc(link.color)}" data-worker-id="${link.confirmed ? esc(link.worker.id) : ''}" style="--route-accent:${esc(link.color)}">
        <span class="assignment-node-mark" aria-hidden="true">${family.slice(0, 1).toUpperCase()}</span>
        <span class="assignment-node-copy"><strong class="assignment-node-title">${esc(link.job.name || link.job.id)}</strong><span class="assignment-node-meta">${family} · ${esc(machine)}</span></span>
        <span class="assignment-node-status">${label}</span>
      </article>`;
    });
    const queuedNodes = model.queued.map(({ job, color }) => `<article class="assignment-node assignment-job" data-route-state="queued" style="--route-accent:${esc(color)}">
      <span class="assignment-node-mark" aria-hidden="true">${esc((job.family || 'j').slice(0, 1).toUpperCase())}</span>
      <span class="assignment-node-copy"><strong class="assignment-node-title">${esc(job.name || job.id)}</strong><span class="assignment-node-meta">${esc(job.family || 'job')} · no device assigned</span></span>
      <span class="assignment-node-status">Queued</span>
    </article>`);
    const omittedQueued = Math.max(0, model.queuedTotal - model.queuedShown);
    if (omittedQueued) queuedNodes.push(`<p class="assignment-empty">${omittedQueued} more queued job${omittedQueued === 1 ? '' : 's'} not shown here.</p>`);
    jobHost.innerHTML = activeNodes.concat(queuedNodes).join('') || '<p class="assignment-empty">No queued or active jobs.</p>';

    workerHost.innerHTML = model.workers.map(({ worker, assignments }) => {
      const state = String(worker.status || 'unknown');
      const detail = [worker.os, worker.arch].filter(Boolean).join(' / ') || (worker.capabilities && worker.capabilities.hostname) || worker.id;
      const assignmentLabel = assignments.length ? `${assignments.length} active job${assignments.length === 1 ? '' : 's'}` : 'No active job';
      return `<article class="assignment-node assignment-worker" data-worker-id="${esc(worker.id)}" data-route-state="${assignments.length ? 'busy' : esc(state)}" style="--route-accent:${assignments.length ? '#8ca9ff' : '#8893a8'}">
        <span class="assignment-node-mark" aria-hidden="true">${esc((worker.name || 'w').slice(0, 1).toUpperCase())}</span>
        <span class="assignment-node-copy"><strong class="assignment-node-title">${esc(worker.name || worker.id)}</strong><span class="assignment-node-meta">${esc(detail)} · ${esc(assignmentLabel)}</span></span>
        <span class="assignment-node-status">${esc(state)}</span>
      </article>`;
    }).join('') || '<p class="assignment-empty">No paired machines.</p>';

    const drawEdges = () => {
      const rect = stage.getBoundingClientRect();
      const width = stage.scrollWidth;
      const height = stage.scrollHeight;
      if (!rect.width || !rect.height) return;
      edgeLayer.setAttribute('viewBox', `0 0 ${width} ${height}`);
      edgeLayer.setAttribute('width', String(width));
      edgeLayer.setAttribute('height', String(height));
      edgeLayer.replaceChildren();
      const ns = 'http://www.w3.org/2000/svg';
      const workerNodes = Array.from(stage.querySelectorAll('.assignment-worker[data-worker-id]'));
      stage.querySelectorAll('.assignment-job[data-worker-id]:not([data-worker-id=""])').forEach((jobNode) => {
        const workerNode = workerNodes.find((node) => node.dataset.workerId === jobNode.dataset.workerId);
        if (!workerNode) return;
        const jobRect = jobNode.getBoundingClientRect();
        const workerRect = workerNode.getBoundingClientRect();
        const x1 = jobRect.right - rect.left + stage.scrollLeft;
        const y1 = jobRect.top + jobRect.height / 2 - rect.top + stage.scrollTop;
        const x2 = workerRect.left - rect.left + stage.scrollLeft;
        const y2 = workerRect.top + workerRect.height / 2 - rect.top + stage.scrollTop;
        const bend = Math.max(32, (x2 - x1) * 0.48);
        const color = jobNode.dataset.routeColor || '#8ca9ff';
        [-24, -12, 0, 12, 24].forEach((offset) => {
          const path = document.createElementNS(ns, 'path');
          path.setAttribute('d', `M ${x1} ${y1} C ${x1 + bend} ${y1 + offset}, ${x2 - bend} ${y2 + offset}, ${x2} ${y2}`);
          path.setAttribute('class', 'assignment-edge');
          path.setAttribute('data-route-state', jobNode.dataset.routeState || 'running');
          path.style.setProperty('--route-accent', color);
          path.style.opacity = offset === 0 ? '0.92' : '0.38';
          path.style.strokeWidth = offset === 0 ? '1.7' : '1.15';
          edgeLayer.append(path);
        });
      });
    };
    requestAnimationFrame(drawEdges);
    if (typeof ResizeObserver !== 'undefined') {
      if (!window.assignmentMapResizeObserver) window.assignmentMapResizeObserver = new ResizeObserver(drawEdges);
      window.assignmentMapResizeObserver.disconnect();
      window.assignmentMapResizeObserver.observe(stage);
    }
  }

  window.ColumbinaAssignmentView = Object.freeze({ render });
})();
