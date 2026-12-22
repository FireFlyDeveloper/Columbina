(() => {
  'use strict';

  const familyNames = Object.freeze({
    ci_dev: 'CI / Dev',
    ai: 'AI',
    data_batch: 'Data / Batch',
    large_files: 'Large Files',
    media: 'Media'
  });

  function workerMatches(worker, filter) {
    if (filter === 'all') return true;
    const status = String(worker.status || '').toLowerCase();
    const slots = Number(worker.active_slots || 0);
    if (filter === 'busy') return slots > 0 || status === 'busy';
    if (filter === 'ready') return slots === 0 && ['idle', 'ready', 'paired'].includes(status);
    if (filter === 'paused') return status === 'paused';
    return !['busy', 'idle', 'ready', 'paired', 'paused'].includes(status);
  }

  function render(model, esc, options = {}) {
    const summary = document.getElementById('assignment-summary');
    const queueHost = document.getElementById('assignment-jobs');
    const workerHost = document.getElementById('assignment-machines');
    const stage = document.getElementById('assignment-stage');
    const edgeLayer = document.getElementById('assignment-edges');
    if (!summary || !queueHost || !workerHost || !stage || !edgeLayer) return;

    const filter = options.filter || 'all';
    const sort = options.sort || 'cluster';
    const queues = model.queues || [];
    const visibleWorkers = (model.workers || []).filter(({ worker }) => workerMatches(worker, filter));
    if (sort === 'name') visibleWorkers.sort((a, b) => String(a.worker.name).localeCompare(String(b.worker.name)));
    if (sort === 'busy') visibleWorkers.sort((a, b) => Number(b.worker.active_slots || 0) - Number(a.worker.active_slots || 0));

    const parts = [`${model.confirmedCount} confirmed assignment${model.confirmedCount === 1 ? '' : 's'}`, `${model.queuedTotal} waiting`, `${model.publishingTotal || 0} publishing`];
    if (model.unconfirmedCount) parts.push(`${model.unconfirmedCount} unconfirmed`);
    if (visibleWorkers.length !== model.workers.length) parts.push(`${model.workers.length - visibleWorkers.length} machines filtered`);
    summary.textContent = parts.join(' · ');

    const queueCount = document.getElementById('assignment-queues-count');
    const machineCount = document.getElementById('assignment-machines-count');
    if (queueCount) queueCount.textContent = String(queues.length);
    if (machineCount) machineCount.textContent = String(visibleWorkers.length);

    queueHost.innerHTML = queues.map((queue) => {
      const label = familyNames[queue.family] || queue.family.replaceAll('_', ' ');
      const total = queue.running + queue.publishing + queue.waiting;
      const progress = total ? Math.round(((queue.running + queue.publishing) * 100) / total) : 0;
      const counts = `${queue.running} running · ${queue.waiting} waiting · ${queue.publishing} publishing`;
      return `<article class="assignment-node assignment-queue" data-queue-family="${esc(queue.family)}" data-route-color="${esc(queue.color)}" style="--route-accent:${esc(queue.color)}">
        <span class="queue-ring" aria-hidden="true"></span>
        <span class="assignment-node-copy"><strong class="assignment-node-title">${esc(label)}</strong><span class="assignment-node-meta">${counts}</span><span class="queue-progress" aria-hidden="true"><i style="width:${progress}%"></i></span></span>
        <span class="queue-port" aria-hidden="true"></span>
      </article>`;
    }).join('') || '<p class="assignment-empty">No workload queues.</p>';

    workerHost.innerHTML = visibleWorkers.map(({ worker, assignments }) => {
      const caps = worker.capabilities || {};
      const maxSlots = Number(worker.max_concurrent_jobs || (worker.consent && worker.consent.max_concurrent_jobs) || 1);
      const activeSlots = Number(worker.active_slots || 0);
      const gpuList = Array.isArray(caps.gpus) ? caps.gpus : [];
      const backend = gpuList.length ? `GPU · ${gpuList.map((gpu) => gpu.name).join(', ')}` : 'CPU';
      const utilization = caps.live_resources_sampled
        ? `CPU ${caps.cpu_usage_percent ?? 0}% · RAM ${caps.available_ram_mb ?? 0}/${caps.ram_mb ?? 0} MB free`
        : `${esc(worker.os || caps.os || '')} / ${esc(worker.arch || caps.arch || '')}`;
      const queueNames = Array.from(new Set(assignments.map((item) => familyNames[item.job.family] || item.job.family || 'Job')));
      const jobMeta = queueNames.length ? queueNames.join(', ') : 'No active queue';
      const busyLabel = activeSlots ? `${activeSlots} / ${maxSlots} busy` : `Ready · ${maxSlots} slots`;
      const state = String(worker.status || 'unknown').toLowerCase();
      const accent = assignments.length ? assignments[0].color : '#71717a';
      return `<article class="assignment-node assignment-worker" data-worker-id="${esc(worker.id)}" data-worker-state="${esc(state)}" style="--route-accent:${esc(accent)}">
        <span class="worker-emblem" aria-hidden="true"><svg viewBox="0 0 24 24"><path d="M12 2 21 7v10l-9 5-9-5V7l9-5Zm0 3.1L6 8.4v7.2l6 3.3 6-3.3V8.4l-6-3.3Zm0 3.2 3.2 1.8v3.8L12 15.7l-3.2-1.8v-3.8L12 8.3Z"/></svg></span>
        <span class="assignment-node-copy"><strong class="assignment-node-title">${esc(worker.name || worker.id)}</strong><span class="assignment-node-meta">${esc(jobMeta)} · ${esc(backend)}</span></span>
        <span class="assignment-node-status"><span class="assignment-worker-load"><i class="status-dot" aria-hidden="true"></i>${esc(busyLabel)}</span><span class="assignment-worker-util mono">${utilization}</span></span>
      </article>`;
    }).join('') || '<p class="assignment-empty">No machines match this filter.</p>';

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
      queues.forEach((queue) => {
        const queueNode = Array.from(stage.querySelectorAll('.assignment-queue')).find((node) => node.dataset.queueFamily === queue.family);
        if (!queueNode) return;
        const queueRect = queueNode.getBoundingClientRect();
        const x1 = queueRect.right - rect.left + stage.scrollLeft;
        const y1 = queueRect.top + queueRect.height / 2 - rect.top + stage.scrollTop;
        const color = queue.color || '#71717a';
        const assignments = queue.assignments || [];
        const grouped = new Map();
        assignments.forEach((assignment) => {
          const workerID = String(assignment.worker && assignment.worker.id || '');
          const node = workerNodes.find((item) => item.dataset.workerId === workerID);
          if (!node) return;
          if (!grouped.has(node)) grouped.set(node, []);
          grouped.get(node).push(assignment);
        });
        grouped.forEach((items, node) => {
          const workerRect = node.getBoundingClientRect();
          const vertical = workerRect.top > queueRect.bottom + 4;
          const x2 = vertical
            ? workerRect.left + workerRect.width / 2 - rect.left + stage.scrollLeft
            : workerRect.left - rect.left + stage.scrollLeft;
          const y2 = vertical
            ? workerRect.top - rect.top + stage.scrollTop
            : workerRect.top + workerRect.height / 2 - rect.top + stage.scrollTop;
          const bend = Math.max(20, (vertical ? y2 - y1 : x2 - x1) * 0.48);
          items.forEach((item, index) => {
            const spread = (index - (items.length - 1) / 2) * 7;
            const path = document.createElementNS(ns, 'path');
            const d = vertical
              ? `M ${x1 + spread} ${queueRect.bottom - rect.top + stage.scrollTop} C ${x1 + spread} ${queueRect.bottom - rect.top + stage.scrollTop + bend}, ${x2 + spread} ${y2 - bend}, ${x2 + spread} ${y2}`
              : `M ${x1} ${y1 + spread} C ${x1 + bend} ${y1 + spread}, ${x2 - bend} ${y2 + spread}, ${x2} ${y2 + spread}`;
            path.setAttribute('d', d);
            path.setAttribute('class', 'assignment-edge');
            path.setAttribute('data-route-state', item.state === 'promoting' ? 'publishing' : 'running');
            path.style.setProperty('--route-accent', color);
            edgeLayer.append(path);
          });
        });

        if (queue.waiting > 0) {
          const targetX = Math.min(width - 10, x1 + Math.max(38, (width - x1) * 0.48));
          const waitPath = document.createElementNS(ns, 'path');
          waitPath.setAttribute('d', `M ${x1} ${y1 + 7} C ${x1 + 24} ${y1 + 7}, ${targetX - 24} ${y1 + 7}, ${targetX} ${y1 + 7}`);
          waitPath.setAttribute('class', 'assignment-edge');
          waitPath.setAttribute('data-route-state', 'waiting');
          waitPath.style.setProperty('--route-accent', color);
          edgeLayer.append(waitPath);
          const endpoint = document.createElementNS(ns, 'circle');
          endpoint.setAttribute('cx', String(targetX));
          endpoint.setAttribute('cy', String(y1 + 7));
          endpoint.setAttribute('r', '2.5');
          endpoint.setAttribute('class', 'assignment-wait-endpoint');
          endpoint.style.setProperty('--route-accent', color);
          edgeLayer.append(endpoint);
        }
      });
    };
    requestAnimationFrame(drawEdges);
    if (typeof ResizeObserver !== 'undefined') {
      if (!window.assignmentMapResizeObserver) window.assignmentMapResizeObserver = new ResizeObserver(drawEdges);
      window.assignmentMapResizeObserver.disconnect();
      window.assignmentMapResizeObserver.observe(stage);
    }
  }

  window.ColumbinaAssignmentView = Object.freeze({ render, workerMatches });
})();
