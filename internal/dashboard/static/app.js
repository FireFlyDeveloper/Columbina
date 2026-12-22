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

  const THEME_KEY = 'columbina-theme';
  const themeOrder = ['system', 'light', 'dark'];
  const themeNames = { system: 'System', light: 'Light', dark: 'Dark' };

  function applyTheme(mode) {
    const valid = themeOrder.includes(mode) ? mode : 'system';
    if (valid === 'system') document.documentElement.removeAttribute('data-theme');
    else document.documentElement.setAttribute('data-theme', valid);
    const label = document.getElementById('theme-label');
    const btn = document.getElementById('btn-theme');
    if (label) label.textContent = themeNames[valid];
    if (btn) btn.setAttribute('aria-label', `Color theme: ${themeNames[valid]}. Click to change.`);
    const icons = {
      system: document.getElementById('theme-icon-system'),
      light: document.getElementById('theme-icon-light'),
      dark: document.getElementById('theme-icon-dark')
    };
    Object.entries(icons).forEach(([k, el]) => {
      if (el) el.hidden = k !== valid;
    });
  }

  let currentTheme = 'dark';
  try { currentTheme = localStorage.getItem(THEME_KEY) || 'dark'; } catch {}
  applyTheme(currentTheme);

  const btnTheme = document.getElementById('btn-theme');
  if (btnTheme) {
    btnTheme.addEventListener('click', () => {
      currentTheme = themeOrder[(themeOrder.indexOf(currentTheme) + 1) % themeOrder.length];
      try { localStorage.setItem(THEME_KEY, currentTheme); } catch {}
      applyTheme(currentTheme);
    });
  }

  // Mobile sidebar drawer
  const sidebar = document.getElementById('dash-sidebar');
  const backdrop = document.getElementById('sidebar-backdrop');
  const workspace = document.getElementById('workspace');
  const btnDrawerOpen = document.getElementById('btn-drawer-open');
  const btnDrawerClose = document.getElementById('btn-drawer-close');
  const mobileMQ = window.matchMedia('(max-width: 860px)');

  function setDrawerOpen(open) {
    const active = !!open && mobileMQ.matches;
    sidebar.classList.toggle('is-open', active);
    backdrop.hidden = !active;
    backdrop.classList.toggle('is-open', active);
    if (btnDrawerOpen) btnDrawerOpen.setAttribute('aria-expanded', active ? 'true' : 'false');
    workspace.inert = active;
    if (active && btnDrawerClose) btnDrawerClose.focus();
  }

  if (btnDrawerOpen) btnDrawerOpen.addEventListener('click', () => setDrawerOpen(true));
  if (btnDrawerClose) btnDrawerClose.addEventListener('click', () => { setDrawerOpen(false); btnDrawerOpen.focus(); });
  backdrop.addEventListener('click', () => { setDrawerOpen(false); if (btnDrawerOpen) btnDrawerOpen.focus(); });
  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape' && sidebar.classList.contains('is-open')) {
      setDrawerOpen(false);
      if (btnDrawerOpen) btnDrawerOpen.focus();
    }
  });
  mobileMQ.addEventListener('change', () => {
    if (!mobileMQ.matches) setDrawerOpen(false);
  });

  // Scrollspy (native scroll-target-group with IntersectionObserver fallback)
  const navLinks = document.querySelectorAll('.scrollspy-nav a');
  navLinks.forEach((link) => {
    link.addEventListener('click', () => setDrawerOpen(false));
  });

  if (CSS.supports && CSS.supports('scroll-target-group: auto')) {
    const syncAriaCurrent = () => {
      const currentLink = document.querySelector('.scrollspy-nav a:target-current');
      navLinks.forEach((link) => {
        link.setAttribute('aria-current', link === currentLink ? 'true' : 'false');
      });
    };
    syncAriaCurrent();
    document.addEventListener('scrollend', syncAriaCurrent);
  } else {
    const sections = document.querySelectorAll('main section[id]');
    const observer = new IntersectionObserver((entries) => {
      entries.forEach((entry) => {
        if (entry.isIntersecting) {
          const id = entry.target.getAttribute('id');
          navLinks.forEach((link) => {
            const isActive = link.getAttribute('href') === `#${id}`;
            link.classList.toggle('target-current', isActive);
            link.setAttribute('aria-current', isActive ? 'true' : 'false');
          });
        }
      });
    }, { rootMargin: '-40% 0px -50% 0px', threshold: 0 });
    sections.forEach((section) => observer.observe(section));
  }

  // Top-layer dialog close fallback
  let supportsDisplayTransition;
  function canTransitionDisplay() {
    if (supportsDisplayTransition !== undefined) return supportsDisplayTransition;
    if (!window.CSS?.supports?.('transition-behavior', 'allow-discrete') || !document.body) return false;
    const probe = document.createElement('div');
    probe.style.cssText = 'transition: display 1s allow-discrete !important; display: block;';
    document.body.appendChild(probe);
    getComputedStyle(probe).display;
    probe.style.display = 'none';
    supportsDisplayTransition = getComputedStyle(probe).display === 'block';
    probe.remove();
    return supportsDisplayTransition;
  }

  async function closeDialog(dlg) {
    if (!dlg.open) return;
    if (!(window.CSS?.supports?.('overlay', 'auto') && canTransitionDisplay())) {
      dlg.setAttribute('data-closing', '');
      const animations = dlg.getAnimations({ subtree: true });
      if (animations.length > 0) {
        await Promise.race([
          Promise.allSettled(animations.map((a) => a.finished)),
          new Promise((r) => setTimeout(r, 400))
        ]);
      }
      if (!dlg.hasAttribute('data-closing')) return;
      dlg.removeAttribute('data-closing');
    }
    dlg.close();
  }

  document.querySelectorAll('dialog').forEach((dlg) => {
    dlg.addEventListener('cancel', (event) => {
      event.preventDefault();
      closeDialog(dlg);
    });
  });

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
      const jobList = jobs.jobs || [];
      const leaseDetails = await Promise.all(jobList.filter(window.ColumbinaAssignmentMap.needsLeaseDetail).map(async (job) => {
        try { return [job.id, await fetchJSON('/api/v1/jobs/' + encodeURIComponent(job.id))]; }
        catch { return [job.id, null]; }
      }));
      const detailsByJobID = Object.fromEntries(leaseDetails);

      document.getElementById('metrics-strip').setAttribute('data-loading', 'false');
      const fp = status.ca_fingerprint || '';
      document.getElementById('ca-fp').textContent = fp ? fp.slice(0, 23) + '...' : '-';
      document.getElementById('ca-fp').title = 'Local CA SHA-256: ' + fp;
      document.getElementById('m-workers-total').textContent = status.workers_total ?? 0;
      document.getElementById('m-workers-sub').textContent =
        `${status.workers_idle ?? 0} idle, ${status.workers_busy ?? 0} busy, ${status.workers_paused ?? 0} paused · slots ${status.worker_slots_used ?? 0}/${status.worker_slots_total ?? 0}`;
      const familyRollups = status.family_queue_rollups || {};
      document.getElementById('family-queue-rollups').textContent = Object.keys(familyRollups).sort().map((family) => {
        const counts = familyRollups[family];
        return `${family}: ${counts.running ?? 0} running, ${counts.waiting ?? 0} waiting, ${counts.publishing ?? 0} publishing`;
      }).join(' · ') || 'No family queue activity';
      document.getElementById('m-jobs-queued').textContent = status.jobs_queued ?? 0;
      document.getElementById('m-jobs-running').textContent = `${status.jobs_running ?? 0} leased or running`;
      document.getElementById('m-jobs-completed').textContent = status.jobs_completed ?? 0;
      document.getElementById('m-jobs-failed').textContent = `${status.jobs_failed ?? 0} failed`;
      document.getElementById('m-retention').textContent = `${status.retention_days ?? 14}d`;
      const policyBadge = document.getElementById('routing-policy-badge');
      if (policyBadge) {
        const pol = status.execution_policy || 'prefer_remote';
        const waitSec = status.remote_fallback_sec ?? 15;
        policyBadge.textContent = `${pol} (${waitSec}s, local ${status.local_worker_enabled ? 'on' : 'off'})`;
      }

      const banner = document.getElementById('outage-banner');
      const warnings = status.single_replica_warnings || [];
      if (warnings.length > 0) {
        banner.hidden = false;
        banner.textContent = warnings.map((w) => w.warning_message).join(' | ');
      } else {
        banner.hidden = true;
        banner.textContent = '';
      }

      renderAssignmentMap(jobList, workers.workers || [], detailsByJobID, status.jobs_queued ?? 0);
      renderWorkers(workers.workers || []);
      renderJobs(jobList);
      renderServices(services.services || []);
      renderAudit(audit.events || []);
    } catch (err) {
      document.getElementById('maint-status').textContent = 'Refresh error: ' + err.message;
    }
  }

  function renderAssignmentMap(jobs, workers, detailsByJobID, queuedTotal) {
    if (!window.ColumbinaAssignmentMap || !window.ColumbinaAssignmentView) return;
    const model = window.ColumbinaAssignmentMap.build(jobs, workers, detailsByJobID, queuedTotal);
    window.ColumbinaAssignmentView.render(model, esc);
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
      let overloaded = false;
      if (cap.live_resources_sampled) {
        const maxCPU = con.max_host_cpu_percent || 90;
        const maxRAM = con.max_host_ram_percent || 90;
        const minDisk = con.min_free_disk_mb || 512;
        if (maxCPU < 100 && (cap.cpu_usage_percent || 0) >= maxCPU) overloaded = true;
        if ((cap.ram_mb || 0) > 0 && maxRAM < 100) {
          const avail = Math.max(0, Math.min(cap.ram_mb, cap.available_ram_mb || 0));
          if (Math.floor(((cap.ram_mb - avail) * 100) / cap.ram_mb) >= maxRAM) overloaded = true;
        }
        if (minDisk > 0 && (cap.free_disk_mb || 0) < minDisk) overloaded = true;
      }
      const resLine = cap.live_resources_sampled
        ? `<div class="hint" title="${esc(cap.available_ram_mb ?? 0)} of ${esc(cap.ram_mb || 0)} MB RAM available">CPU ${esc(cap.cpu_usage_percent ?? 0)}%, ${esc(cap.available_ram_mb ?? 0)} MB free</div>`
        : `<div class="hint">${cap.cpu_cores || 0}c, ${cap.ram_mb || 0} MB</div>`;
      const loadBadge = overloaded ? '<span class="badge badge-warn">high load</span>' : '';
      const action = w.status === 'revoked'
        ? '<span class="hint">revoked</span>'
        : `<button type="button" class="btn btn-danger btn-sm" data-revoke="${esc(w.id)}" data-name="${esc(w.name)}">Revoke</button>`;
      return `<tr>
        <td><strong>${esc(w.name)}</strong>${cap.is_local ? ' <span class="badge badge-info">local</span>' : ''}<div class="hint mono">${esc(w.id)}</div></td>
        <td class="mono">${esc(w.os)}/${esc(w.arch)}${resLine}</td>
        <td><div class="status-stack">${statusBadge(w.status)}${loadBadge}</div></td>
        <td>opt-in: <strong>${con.opted_in ? 'yes' : 'no'}</strong><div class="hint">Slots ${esc(w.active_slots ?? 0)} / ${esc(w.max_concurrent_jobs ?? 1)} · GPU ${esc(w.gpu_active_slots ?? 0)} active<br>CPU ${con.cpu_percent_cap || 0}%, RAM ${con.memory_mb_cap || 0} MB</div></td>
        <td><span class="badge">${esc(con.gpu_policy || 'idle_only')}</span></td>
        <td class="mono">${idle.is_idle ? 'idle' : 'active'} (${idle.idle_seconds || 0}s)<div class="hint">${esc(idle.source || '')}${idle.in_quiet_hours ? ', quiet hours' : ''}</div></td>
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
      <td class="mono">${j.active_lease_id ? '#' + esc(j.active_lease_id) : '-'}</td>
      <td class="mono">${esc(j.attempt_count)} / ${esc(j.max_retries + 1)}</td>
      <td class="hint mono">${esc(new Date(j.updated_at).toLocaleString())}</td>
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
      <td class="mono">${esc(s.enabled_replicas)}</td>
      <td class="mono">${esc(s.healthy_replicas)}</td>
      <td class="mono">${esc(s.draining_replicas)}</td>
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

  const dlgPair = document.getElementById('dlg-pair');
  document.getElementById('btn-open-pair').addEventListener('click', () => {
    document.getElementById('pair-result').hidden = true;
    dlgPair.showModal();
  });
  document.getElementById('btn-pair-close').addEventListener('click', () => closeDialog(dlgPair));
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
  document.getElementById('btn-job-cancel').addEventListener('click', () => closeDialog(dlgJob));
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
    const payload = {
      name: fd.get('name'),
      family: fd.get('family'),
      spec: specObj
    };
    const pol = String(fd.get('execution_policy') || '').trim();
    if (pol) payload.requirements = { execution_policy: pol };
    try {
      await fetchJSON('/api/v1/jobs', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      });
      await closeDialog(dlgJob);
      refresh();
    } catch (err) {
      errEl.hidden = false;
      errEl.textContent = err.message;
    }
  });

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
