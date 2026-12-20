(() => {
  'use strict';

  const defaultSpecs = {
    ci_dev: JSON.stringify({
      repo_path: './examples/sample-ci-repo',
      command: ['go', 'test', '-v', './...']
    }, null, 2),
    ai: JSON.stringify({
      model_id: 'embed-v1',
      model_share_path: 'share://models/embed-v1.bin',
      batch_items: ['item-1', 'item-2', 'item-3'],
      chunk_size: 1
    }, null, 2),
    media: JSON.stringify({
      input_share_path: 'share://media/input.bin',
      output_share_path: 'share://media/out',
      mode: 'chunked_copy_verify'
    }, null, 2),
    data_batch: JSON.stringify({
      input_share_path: 'share://data/docs',
      output_share_path: 'share://data/out',
      operation: 'word_index'
    }, null, 2),
    large_files: JSON.stringify({
      source_share_path: 'share://files/raw',
      output_share_path: 'share://files/out',
      operation: 'checksum_tree',
      bandwidth_limit_mbps: 50
    }, null, 2)
  };

  let pendingRevokeWorkerId = '';

  const esc = (v) => String(v ?? '').replace(/[&<>"']/g, (c) => (
    { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]
  ));

  const statusBadge = (st) => {
    const s = String(st || '').toLowerCase();
    let cls = 'badge';
    if (s === 'idle' || s === 'completed' || s === 'healthy') cls += ' badge-ok';
    else if (s === 'paused' || s === 'draining' || s === 'yielded' || s === 'queued') cls += ' badge-warn';
    else if (s === 'revoked' || s === 'failed' || s === 'unhealthy' || s === 'canceled') cls += ' badge-danger';
    else if (s === 'busy' || s === 'leased' || s === 'running') cls += ' badge-info';
    return `<span class="${cls}">${esc(st)}</span>`;
  };

  async function fetchJSON(url, opts) {
    const resp = await fetch(url, opts);
    const text = await resp.text();
    let data = {};
    try { data = text ? JSON.parse(text) : {}; } catch { data = { raw: text }; }
    if (!resp.ok) throw new Error(data.error || data.message || text || resp.statusText);
    return data;
  }

  async function refresh() {
    try {
      const [status, workers, jobs, services, audit] = await Promise.all([
        fetchJSON('/api/v1/status'),
        fetchJSON('/api/v1/workers'),
        fetchJSON('/api/v1/jobs'),
        fetchJSON('/api/v1/services'),
        fetchJSON('/api/v1/audit?limit=40')
      ]);

      document.getElementById('ca-fp').textContent = 'CA: ' + (status.ca_fingerprint || '').slice(0, 23) + '…';
      document.getElementById('ca-fp').title = 'Local CA SHA-256: ' + (status.ca_fingerprint || '');
      document.getElementById('m-workers-total').textContent = status.workers_total ?? 0;
      document.getElementById('m-workers-sub').textContent =
        `${status.workers_idle ?? 0} idle · ${status.workers_busy ?? 0} busy · ${status.workers_paused ?? 0} paused`;
      document.getElementById('m-jobs-queued').textContent = status.jobs_queued ?? 0;
      document.getElementById('m-jobs-running').textContent = `${status.jobs_running ?? 0} leased / running`;
      document.getElementById('m-jobs-completed').textContent = status.jobs_completed ?? 0;
      document.getElementById('m-jobs-failed').textContent = `${status.jobs_failed ?? 0} failed`;
      document.getElementById('m-retention').textContent = `${status.retention_days ?? 14}d`;

      const banner = document.getElementById('outage-banner');
      const warnings = status.single_replica_warnings || [];
      if (warnings.length > 0) {
        banner.hidden = false;
        banner.textContent = warnings.map((w) => w.warning_message).join(' | ');
      } else {
        banner.hidden = true;
        banner.textContent = '';
      }

      renderWorkers(workers.workers || []);
      renderJobs(jobs.jobs || []);
      renderServices(services.services || []);
      renderAudit(audit.events || []);
    } catch (err) {
      document.getElementById('maint-status').textContent = 'Refresh error: ' + err.message;
    }
  }

  function renderWorkers(list) {
    const tb = document.getElementById('workers-tbody');
    if (!list.length) {
      tb.innerHTML = '<tr><td colspan="8" class="empty">No paired workers yet.</td></tr>';
      return;
    }
    tb.innerHTML = list.map((w) => {
      const cap = w.capabilities || {};
      const con = w.consent || {};
      const idle = w.idle || {};
      const mounts = (cap.storage_mounts || []).join(', ') || 'none';
      const sb = (cap.sandbox_backends || []).join(', ') || 'none';
      const action = w.status === 'revoked'
        ? '<span class="hint">revoked</span>'
        : `<button type="button" class="btn btn-danger btn-sm" data-revoke="${esc(w.id)}" data-name="${esc(w.name)}">Revoke</button>`;
      return `<tr>
        <td><strong>${esc(w.name)}</strong><div class="hint mono">${esc(w.id)}</div></td>
        <td>${esc(w.os)}/${esc(w.arch)}<div class="hint">${cap.cpu_cores || 0}c · ${cap.ram_mb || 0} MB</div></td>
        <td>${statusBadge(w.status)}</td>
        <td>opt-in: <strong>${con.opted_in ? 'yes' : 'no'}</strong><div class="hint">CPU ${con.cpu_percent_cap || 0}% · RAM ${con.memory_mb_cap || 0} MB</div></td>
        <td><span class="badge">${esc(con.gpu_policy || 'idle_only')}</span></td>
        <td>${idle.is_idle ? 'idle' : 'active'} (${idle.idle_seconds || 0}s)<div class="hint">${esc(idle.source || '')}${idle.in_quiet_hours ? ' · quiet hours' : ''}</div></td>
        <td class="hint">mounts: ${esc(mounts)}<br>sandbox: ${esc(sb)}</td>
        <td>${action}</td>
      </tr>`;
    }).join('');
    tb.querySelectorAll('[data-revoke]').forEach((btn) => {
      btn.addEventListener('click', () => {
        pendingRevokeWorkerId = btn.dataset.revoke;
        document.getElementById('revoke-desc').textContent =
          `Revoking ${btn.dataset.name} (${pendingRevokeWorkerId}) immediately invalidates its mTLS certificate, cancels active leases, and rejects future heartbeats.`;
        document.getElementById('dlg-revoke').showModal();
      });
    });
  }

  function renderJobs(list) {
    const tb = document.getElementById('jobs-tbody');
    if (!list.length) {
      tb.innerHTML = '<tr><td colspan="7" class="empty">No jobs submitted yet.</td></tr>';
      return;
    }
    tb.innerHTML = list.map((j) => `<tr>
      <td><strong>${esc(j.name)}</strong><div class="hint mono">${esc(j.id)}</div></td>
      <td><span class="badge">${esc(j.family)}</span></td>
      <td>${statusBadge(j.status)}</td>
      <td class="mono">${j.active_lease_id ? '#' + esc(j.active_lease_id) : '—'}</td>
      <td>${esc(j.attempt_count)} / ${esc(j.max_retries + 1)}</td>
      <td class="hint">${esc(new Date(j.updated_at).toLocaleString())}</td>
      <td><button type="button" class="btn btn-secondary btn-sm" data-inspect="${esc(j.id)}">Inspect</button></td>
    </tr>`).join('');
    tb.querySelectorAll('[data-inspect]').forEach((btn) => {
      btn.addEventListener('click', async () => {
        const detail = await fetchJSON('/api/v1/jobs/' + encodeURIComponent(btn.dataset.inspect));
        document.getElementById('inspect-content').textContent = JSON.stringify(detail, null, 2);
        document.getElementById('dlg-inspect').showModal();
      });
    });
  }

  function renderServices(list) {
    const tb = document.getElementById('services-tbody');
    if (!list.length) {
      tb.innerHTML = '<tr><td colspan="5" class="empty">No live services enabled.</td></tr>';
      return;
    }
    tb.innerHTML = list.map((s) => `<tr>
      <td><strong>${esc(s.name)}</strong></td>
      <td>${esc(s.enabled_replicas)}</td>
      <td>${esc(s.healthy_replicas)}</td>
      <td>${esc(s.draining_replicas)}</td>
      <td>${s.single_replica_warning ? `<span class="badge badge-warn">Outage Risk</span> <span class="hint">${esc(s.warning_message)}</span>` : '<span class="badge badge-ok">Redundant</span>'}</td>
    </tr>`).join('');
  }

  function renderAudit(list) {
    const tb = document.getElementById('audit-tbody');
    if (!list.length) {
      tb.innerHTML = '<tr><td colspan="5" class="empty">No audit events recorded yet.</td></tr>';
      return;
    }
    tb.innerHTML = list.map((ev) => `<tr>
      <td class="hint mono">${esc(new Date(ev.timestamp).toLocaleTimeString())}</td>
      <td class="mono">${esc(ev.actor)}</td>
      <td>${esc(ev.action)}</td>
      <td class="mono">${esc(ev.target_type)}:${esc(ev.target_id)}</td>
      <td class="hint mono">${esc(ev.details ? JSON.stringify(ev.details) : '')}</td>
    </tr>`).join('');
  }

  // Pair Worker dialog
  const dlgPair = document.getElementById('dlg-pair');
  document.getElementById('btn-open-pair').addEventListener('click', () => {
    document.getElementById('pair-result').hidden = true;
    dlgPair.showModal();
  });
  document.getElementById('btn-pair-close').addEventListener('click', () => dlgPair.close());
  dlgPair.addEventListener('close', () => { dlgPair.returnValue = ''; });
  document.getElementById('form-pair').addEventListener('submit', async (e) => {
    e.preventDefault();
    const fd = new FormData(e.target);
    try {
      const res = await fetchJSON('/api/v1/pairing/tokens', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          label: fd.get('label'),
          ttl_minutes: Number(fd.get('ttl_minutes'))
        })
      });
      const box = document.getElementById('pair-result');
      box.hidden = false;
      box.textContent = `Token: ${res.token}\nExpires: ${res.expires_at}\nRun on worker: columbina worker pair --coordinator https://<lan-ip>:8443 --token ${res.token}`;
      refresh();
    } catch (err) {
      const box = document.getElementById('pair-result');
      box.hidden = false;
      box.textContent = 'Error: ' + err.message;
    }
  });

  // Submit Job dialog
  const dlgJob = document.getElementById('dlg-job');
  const jobFamily = document.getElementById('job-family');
  const jobSpec = document.getElementById('job-spec');
  jobSpec.value = defaultSpecs.ci_dev;
  jobFamily.addEventListener('change', () => {
    jobSpec.value = defaultSpecs[jobFamily.value] || '{}';
  });
  document.getElementById('btn-open-job').addEventListener('click', () => {
    document.getElementById('job-error').hidden = true;
    dlgJob.showModal();
  });
  document.getElementById('btn-job-cancel').addEventListener('click', () => dlgJob.close());
  dlgJob.addEventListener('close', () => { dlgJob.returnValue = ''; });
  document.getElementById('form-job').addEventListener('submit', async (e) => {
    e.preventDefault();
    const errEl = document.getElementById('job-error');
    errEl.hidden = true;
    const fd = new FormData(e.target);
    let specObj;
    try {
      specObj = JSON.parse(String(fd.get('spec') || '{}'));
    } catch (parseErr) {
      errEl.hidden = false;
      errEl.textContent = 'Invalid JSON spec: ' + parseErr.message;
      return;
    }
    try {
      await fetchJSON('/api/v1/jobs', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          name: fd.get('name'),
          family: fd.get('family'),
          spec: specObj
        })
      });
      dlgJob.close();
      refresh();
    } catch (err) {
      errEl.hidden = false;
      errEl.textContent = err.message;
    }
  });

  // Revoke confirmation dialog (reads and resets returnValue cleanly)
  const dlgRevoke = document.getElementById('dlg-revoke');
  dlgRevoke.addEventListener('close', async () => {
    const choice = dlgRevoke.returnValue;
    dlgRevoke.returnValue = '';
    if (choice === 'confirm' && pendingRevokeWorkerId) {
      try {
        await fetchJSON('/api/v1/workers/' + encodeURIComponent(pendingRevokeWorkerId) + '/revoke', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ reason: 'dashboard_operator_revoke' })
        });
      } catch (err) {
        document.getElementById('maint-status').textContent = 'Revoke failed: ' + err.message;
      }
      pendingRevokeWorkerId = '';
      refresh();
    }
  });

  // Maintenance actions
  document.getElementById('btn-backup').addEventListener('click', async () => {
    try {
      const res = await fetchJSON('/api/v1/admin/backup', { method: 'POST' });
      document.getElementById('maint-status').textContent = 'Backup verified: ' + res.path;
      refresh();
    } catch (err) {
      document.getElementById('maint-status').textContent = 'Backup error: ' + err.message;
    }
  });
  document.getElementById('btn-prune').addEventListener('click', async () => {
    try {
      const res = await fetchJSON('/api/v1/admin/prune', { method: 'POST' });
      document.getElementById('maint-status').textContent = `Pruned ${res.deleted} expired log row(s). Job metadata preserved.`;
      refresh();
    } catch (err) {
      document.getElementById('maint-status').textContent = 'Prune error: ' + err.message;
    }
  });

  refresh();
  setInterval(refresh, 3000);
})();
