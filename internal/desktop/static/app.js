(() => {
  'use strict';

  const tabMeta = {
    home: ['Home', ''],
    cluster: ['Cluster & Jobs', ''],
    worker: ['Worker & Consent', ''],
    settings: ['Settings & Startup', '']
  };

  const defaultSpecs = {
    ci_dev: JSON.stringify({ repo_path: './examples/sample-ci-repo', command: ['go', 'test', '-v', './...'] }, null, 2),
    ai: JSON.stringify({ model_id: 'embed-v1', model_share_path: 'share://models/embed-v1.bin', batch_items: ['item-1', 'item-2'], chunk_size: 1 }, null, 2),
    media: JSON.stringify({ input_share_path: 'share://media/input.bin', output_share_path: 'share://media/out', mode: 'chunked_copy_verify' }, null, 2),
    data_batch: JSON.stringify({ input_share_path: 'share://data/docs', output_share_path: 'share://data/out', operation: 'word_index' }, null, 2),
    large_files: JSON.stringify({ source_share_path: 'share://files/raw', output_share_path: 'share://files/out', operation: 'checksum_tree', bandwidth_limit_mbps: 50 }, null, 2)
  };

  const THEME_KEY = 'columbina-theme';
  const themeOrder = ['system', 'light', 'dark'];
  const themeNames = { system: 'System', light: 'Light', dark: 'Dark' };

  let appState = null;
  let formsInitialized = false;
  let confirmCallback = null;
  let toastTimer = null;
  let isRestarting = false;
  let lastAssignmentModel = null;
  let workerFilter = 'all';
  let workerSort = 'cluster';
  let coordinatorSettingsDirty = false;

  // Theme management (System / Light / Dark)
  function applyTheme(mode) {
    const valid = themeOrder.includes(mode) ? mode : 'system';
    if (valid === 'system') {
      document.documentElement.removeAttribute('data-theme');
    } else {
      document.documentElement.setAttribute('data-theme', valid);
    }
    const label = document.getElementById('theme-label');
    const btn = document.getElementById('btn-theme');
    const settingsBtn = document.getElementById('btn-settings-theme');
    if (label) label.textContent = themeNames[valid];
    if (settingsBtn) settingsBtn.textContent = themeNames[valid];
    if (btn) btn.setAttribute('aria-label', `Theme: ${themeNames[valid]}. Click to change.`);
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
  try {
    currentTheme = localStorage.getItem(THEME_KEY) || 'dark';
  } catch {
    currentTheme = 'dark';
  }
  applyTheme(currentTheme);

  const btnTheme = document.getElementById('btn-theme');
  const btnSettingsTheme = document.getElementById('btn-settings-theme');
  function cycleTheme() {
    const idx = themeOrder.indexOf(currentTheme);
    currentTheme = themeOrder[(idx + 1) % themeOrder.length];
    try { localStorage.setItem(THEME_KEY, currentTheme); } catch {}
    applyTheme(currentTheme);
  }
  if (btnTheme) {
    btnTheme.addEventListener('click', cycleTheme);
  }
  if (btnSettingsTheme) btnSettingsTheme.addEventListener('click', cycleTheme);

  // Mobile sidebar drawer
  const sidebar = document.getElementById('app-sidebar');
  const backdrop = document.getElementById('sidebar-backdrop');
  const workspace = document.getElementById('workspace');
  const btnDrawerOpen = document.getElementById('btn-drawer-open');
  const btnDrawerClose = document.getElementById('btn-drawer-close');
  const mobileMQ = window.matchMedia('(max-width: 860px)');

  function setDrawerOpen(open) {
    const isMobile = mobileMQ.matches;
    const active = !!open && isMobile;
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

  // Top-layer dialog close fallback for browsers lacking overlay / discrete display transitions
  let supportsDisplayTransition;
  function canTransitionDisplay() {
    if (supportsDisplayTransition !== undefined) return supportsDisplayTransition;
    if (!window.CSS?.supports?.('transition-behavior', 'allow-discrete') || !document.body) {
      return false;
    }
    const probe = document.createElement('div');
    probe.style.cssText = 'transition: display 1s allow-discrete !important; display: block;';
    document.body.appendChild(probe);
    getComputedStyle(probe).display;
    probe.style.display = 'none';
    supportsDisplayTransition = getComputedStyle(probe).display === 'block';
    probe.remove();
    return supportsDisplayTransition;
  }

  function supportsTopLayerExit() {
    return window.CSS?.supports?.('overlay', 'auto') && canTransitionDisplay();
  }

  async function closeDialog(dlg) {
    if (!dlg.open) return;
    if (!supportsTopLayerExit()) {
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

  const esc = (v) => String(v ?? '').replace(/[&<>"']/g, (c) => (
    { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]
  ));

  const showToast = (msg, isErr = false) => {
    const el = document.getElementById('toast');
    el.hidden = false;
    el.textContent = msg;
    el.classList.toggle('is-err', isErr);
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => { el.hidden = true; }, 4500);
  };

  const statusBadge = (st) => {
    const s = String(st || '').toLowerCase();
    let cls = 'status-tag';
    if (s === 'idle' || s === 'completed' || s === 'healthy' || s === 'running') cls += ' status-ok';
    else if (s === 'paused' || s === 'draining' || s === 'yielded' || s === 'queued' || s === 'paired') cls += ' status-warn';
    else if (s === 'revoked' || s === 'failed' || s === 'unhealthy' || s === 'canceled') cls += ' status-danger';
    else if (s === 'busy' || s === 'leased') cls += ' status-info';
    return `<span class="${cls}">${esc(st)}</span>`;
  };

  const mapToLines = (obj) => Object.entries(obj || {}).map(([k, v]) => `${k}=${v}`).join('\n');
  const linesToMap = (text, asInt = false) => {
    const out = {};
    String(text || '').split('\n').forEach((line) => {
      const t = line.trim();
      if (!t || !t.includes('=')) return;
      const idx = t.indexOf('=');
      const k = t.slice(0, idx).trim().toLowerCase();
      const v = t.slice(idx + 1).trim();
      if (!k || !v) return;
      out[k] = asInt ? Number(v) : v;
    });
    return out;
  };

  async function api(url, opts) {
    const resp = await fetch(url, opts);
    const text = await resp.text();
    let data = {};
    try { data = text ? JSON.parse(text) : {}; } catch { data = { raw: text }; }
    if (!resp.ok) throw new Error(data.error || data.message || text || resp.statusText);
    return data;
  }

  function switchTab(tab) {
    document.querySelectorAll('.nav-item').forEach((btn) => {
      const active = btn.dataset.tab === tab;
      btn.classList.toggle('is-active', active);
      if (active) btn.setAttribute('aria-current', 'page');
      else btn.removeAttribute('aria-current');
    });
    document.querySelectorAll('.tab-panel').forEach((p) => {
      const active = p.id === `tab-${tab}`;
      p.hidden = !active;
      p.classList.toggle('is-active', active);
    });
    const meta = tabMeta[tab] || tabMeta.home;
    document.getElementById('page-title').textContent = meta[0];
    document.getElementById('page-subtitle').textContent = meta[1];
    document.getElementById('home-hero-actions').hidden = tab !== 'home';
    document.getElementById('cluster-hero-actions').hidden = tab !== 'cluster';
    document.getElementById('worker-hero-actions').hidden = tab !== 'worker';
    document.getElementById('settings-hero-actions').hidden = tab !== 'settings';
    const contextLink = document.getElementById('footer-context-link');
    const contextTab = tab === 'cluster' ? 'home' : 'cluster';
    contextLink.dataset.tab = contextTab;
    contextLink.textContent = tab === 'cluster' ? 'Home ↗' : 'Cluster & Jobs ↗';
    setDrawerOpen(false);
  }

  function askConfirm(title, msg, cb) {
    confirmCallback = cb;
    document.getElementById('dlg-confirm-title').textContent = title;
    document.getElementById('dlg-confirm-msg').textContent = msg;
    document.getElementById('dlg-confirm').showModal();
  }

  const dlgConfirm = document.getElementById('dlg-confirm');
  dlgConfirm.addEventListener('close', async () => {
    const choice = dlgConfirm.returnValue;
    dlgConfirm.returnValue = '';
    const cb = confirmCallback;
    confirmCallback = null;
    if (choice === 'confirm' && cb) {
      try { await cb(); } catch (err) { showToast(err.message, true); }
      refresh();
    }
  });

  function renderUpdateState(u) {
    const upd = u || {};
    const status = String(upd.status || 'idle');
    const busy = ['checking', 'downloading', 'verifying', 'applying', 'restarting'].includes(status);

    const badge = document.getElementById('upd-badge');
    const badgeLabels = {
      idle: ['Idle', 'status-tag'],
      checking: ['Checking', 'status-tag status-info'],
      up_to_date: ['Up to date', 'status-tag status-ok'],
      available: ['Update available', 'status-tag status-info'],
      downloading: ['Downloading', 'status-tag status-info'],
      verifying: ['Verifying', 'status-tag status-info'],
      applying: ['Installing', 'status-tag status-info'],
      restarting: ['Restarting', 'status-tag status-warn'],
      offline: ['Offline', 'status-tag status-warn'],
      error: ['Error', 'status-tag status-danger']
    };
    const [bText, bCls] = badgeLabels[status] || [status, 'status-tag'];
    badge.textContent = bText;
    badge.className = bCls;

    document.getElementById('upd-current').textContent = upd.current_version || '-';
    document.getElementById('upd-latest').textContent = upd.update_available ? 'Available' : (status === 'error' || status === 'offline' ? 'Unavailable' : 'Current');
    document.getElementById('upd-exe-path').textContent = upd.executable_path || '-';
    document.getElementById('upd-checked').textContent = upd.checked_at
      ? new Date(upd.checked_at).toLocaleString()
      : 'Not checked yet';

    const relLink = document.getElementById('upd-release-link');
    if (upd.release_url) {
      relLink.href = upd.release_url;
      relLink.hidden = false;
    } else {
      relLink.hidden = true;
    }

    const msgEl = document.getElementById('upd-message');
    msgEl.textContent = upd.error || '';
    msgEl.style.color = upd.error ? 'var(--danger-ink)' : '';

    const notesEl = document.getElementById('upd-notes');
    notesEl.hidden = true;

    const btnCheck = document.getElementById('btn-update-check');
    btnCheck.disabled = busy;
    btnCheck.textContent = status === 'checking' ? 'Checking...' : 'Check for Updates';

    const btnApply = document.getElementById('btn-update-apply');
    btnApply.hidden = !upd.update_available || busy;

    const btnSidebar = document.getElementById('btn-sidebar-update');
    btnSidebar.hidden = true;
    document.getElementById('sidebar-update-label').textContent = 'Update available';
  }

  function renderState(s) {
    appState = s;
    document.getElementById('home-telemetry').setAttribute('data-loading', 'false');
    document.getElementById('app-version').textContent = s.version || 'Desktop';
    renderUpdateState(s.update);
    document.getElementById('host-badge').textContent = s.hostname || 'local';
    document.getElementById('footer-platform').textContent = `${s.os || 'unknown'}-${s.arch || 'unknown'}`;
    document.getElementById('home-os').textContent = `${s.os}/${s.arch}`;
    document.getElementById('home-ips').textContent = (s.lan_ips || []).join(', ') || '127.0.0.1';
    document.getElementById('home-datadir').textContent = s.data_dir || '-';

    // Autostart
    const as = s.autostart || {};
    document.getElementById('home-autostart').checked = !!as.enabled;
    document.getElementById('settings-autostart').checked = !!as.enabled;
    document.getElementById('footer-runboot').textContent = `Run on Boot: ${as.enabled ? 'On' : 'Off'}`;
    document.getElementById('home-boot-method').textContent = as.method || '-';
    document.getElementById('as-status').textContent = as.enabled ? 'Enabled' : 'Disabled';
    document.getElementById('as-method').textContent = as.method || '-';
    document.getElementById('as-path').textContent = as.path || '-';
    document.getElementById('as-command').textContent = as.command || '-';
    document.getElementById('as-details').textContent = as.details || '';

    // Coordinator
    const c = s.coordinator || {};
    const cRun = !!c.running;
    const cAttached = !!c.attached;
    document.getElementById('dot-coord').className = 'dot ' + (cRun ? 'is-ok' : '');
    document.getElementById('lbl-coord').textContent = cAttached ? 'Attached' : (cRun ? 'Running' : 'Stopped');
    document.getElementById('home-coord-dot').className = 'status-dot ' + (cRun ? 'status-dot-ok' : 'status-dot-neutral');
    document.getElementById('home-hero-coord-dot').className = 'status-dot ' + (cRun ? 'status-dot-ok' : 'status-dot-neutral');
    document.getElementById('home-hero-coord-text').textContent = cAttached ? 'Attached' : (cRun ? 'Running' : 'Stopped');
    document.getElementById('home-coord-badge').className = 'status-tag ' + (cRun ? 'status-ok' : '');
    document.getElementById('home-coord-url').textContent = cRun ? (c.mtls_url || c.mtls_addr) : '-';
    document.getElementById('home-coord-fp').textContent = cRun ? (c.ca_fingerprint || '-') : '-';
    const ccCfg = c.config || {};
    document.getElementById('home-coord-auto').checked = !!ccCfg.auto_start;
    document.getElementById('home-coord-auto').disabled = cAttached;
    document.getElementById('btn-coord-start').hidden = cRun;
    document.getElementById('btn-coord-stop').hidden = !cRun || cAttached;
    document.getElementById('btn-home-pair-token').hidden = !cRun;
    document.getElementById('btn-nav-pair-token').hidden = !cRun;
    document.getElementById('cluster-live-label').textContent = cRun ? 'Live' : 'Offline';
    document.querySelector('#cluster-live-status')?.classList.toggle('status-ok', cRun);
    document.getElementById('cluster-stopped').hidden = cRun;
    document.getElementById('cluster-running').hidden = !cRun;
    document.querySelectorAll('#form-coord-config input, #form-coord-config select, #form-coord-config button').forEach((el) => {
      el.disabled = cAttached;
    });
    document.getElementById('btn-settings-save').disabled = cAttached || !coordinatorSettingsDirty;
    document.getElementById('settings-save-status').textContent = cAttached ? 'Attached' : (coordinatorSettingsDirty ? 'Unsaved changes' : 'Saved');

    const stripText = document.getElementById('home-strip-text');
    const copyLan = document.getElementById('btn-copy-lan');
    if (cRun) {
      stripText.textContent = c.mtls_url || c.mtls_addr || 'Endpoint active';
      copyLan.hidden = false;
      copyLan.dataset.copy = c.mtls_url || c.mtls_addr || '';
    } else {
      stripText.textContent = 'Endpoint inactive';
      copyLan.hidden = true;
    }

    const lanIPs = Array.from(new Set((s.lan_ips || []).filter((ip) => ip && ip !== '127.0.0.1')));
    let primaryIP = s.primary_lan_ip || '';
    if (!lanIPs.includes(primaryIP)) primaryIP = '';
    try {
      const mtlsHost = new URL(c.mtls_url || '').hostname;
      if (lanIPs.includes(mtlsHost)) primaryIP = mtlsHost;
    } catch {}
    if (!primaryIP && lanIPs.includes(window.location.hostname)) primaryIP = window.location.hostname;
    if (!primaryIP) primaryIP = lanIPs[0] || '127.0.0.1';
    const moreIPs = lanIPs.filter((ip) => ip !== primaryIP);
    document.getElementById('home-ips').textContent = primaryIP;
    document.getElementById('home-ips-more-wrap').hidden = moreIPs.length === 0;
    document.getElementById('home-ips-more-summary').textContent = `+${moreIPs.length} more`;
    document.getElementById('home-ips-more').textContent = moreIPs.join(' · ');
    document.getElementById('home-ips-more-wrap').title = moreIPs.join('\n');

    // Worker
    const w = s.worker || {};
    const wPaired = !!w.paired;
    const wRun = !!w.running;
    const wPaused = !!(w.config && w.config.consent && w.config.consent.paused);
    const wStatus = wRun ? (w.live_status && w.live_status.status ? w.live_status.status : 'running') : (wPaired ? 'stopped' : 'unpaired');

    document.getElementById('dot-worker').className = 'dot ' + (wRun ? (wPaused ? 'is-warn' : 'is-ok') : '');
    document.getElementById('lbl-worker').textContent = wRun ? (wPaused ? 'Paused' : wStatus) : (wPaired ? 'Stopped' : 'Unpaired');
    const visibleWorkerStatus = wRun ? (wPaused ? 'Paused' : wStatus) : (wPaired ? 'Stopped' : 'Unpaired');
    const isWorkerBusy = wStatus === 'busy' || Number(w.active_slots || 0) > 0;
    const workerDotClass = wRun
      ? (wPaused || isWorkerBusy ? 'status-dot-warn' : (/error|offline|unhealthy|failed/i.test(wStatus) ? 'status-dot-danger' : 'status-dot-ok'))
      : 'status-dot-neutral';
    const workerTagClass = wRun ? (wPaused || isWorkerBusy ? 'status-warn' : (/error|offline|unhealthy|failed/i.test(wStatus) ? 'status-danger' : 'status-ok')) : '';
    document.getElementById('home-worker-dot').className = `status-dot ${workerDotClass}`;
    document.getElementById('home-hero-worker-dot').className = `status-dot ${workerDotClass}`;
    document.getElementById('home-hero-worker-text').textContent = visibleWorkerStatus;
    document.getElementById('home-worker-badge').className = 'status-tag ' + workerTagClass;
    document.getElementById('worker-hero-status-text').textContent = visibleWorkerStatus;
    document.getElementById('worker-hero-status').className = 'status-tag ' + workerTagClass;
    document.getElementById('worker-hero-dot').className = `status-dot ${workerDotClass}`;
    document.getElementById('home-worker-id').textContent = wPaired ? w.config.worker_id : 'Not paired';
    document.getElementById('home-worker-gpu').textContent = (w.config && w.config.consent && w.config.consent.gpu_policy) || 'idle_only';
    const idleInfo = w.live_status && w.live_status.idle;
    document.getElementById('home-worker-idle').textContent = idleInfo
      ? `${idleInfo.is_idle ? 'idle' : 'active'} (${idleInfo.idle_seconds || 0}s, ${idleInfo.source || 'local'})`
      : '-';

    const consent = (w.config && w.config.consent) || {};
    const cacheMB = Number(consent.disk_cache_quota_mb || 10240);
    const cacheLabel = cacheMB >= 1024 ? `${(cacheMB / 1024).toFixed(cacheMB % 1024 ? 1 : 0)} GiB` : `${cacheMB} MB`;
    document.getElementById('worker-kpi-idle').textContent = `${consent.idle_threshold_sec || 300}s`;
    document.getElementById('worker-kpi-alloc').textContent = `${consent.cpu_percent_cap || 50}% · ${consent.gpu_policy || 'idle_only'}`;
    document.getElementById('worker-kpi-storage').textContent = cacheLabel;
    document.getElementById('worker-kpi-consent').textContent = consent.opted_in ? (consent.paused ? 'Paused' : 'Opted in') : 'Opted out';

    document.getElementById('home-worker-auto').checked = !!w.auto_start;
    document.getElementById('home-worker-optin').checked = !!(w.config && w.config.consent && w.config.consent.opted_in);
    document.getElementById('btn-worker-go-pair').hidden = wPaired;
    document.getElementById('btn-worker-start').hidden = !wPaired || wRun;
    document.getElementById('btn-worker-stop').hidden = !wRun;
    document.getElementById('btn-top-pause').hidden = !wRun || wPaused;
    document.getElementById('btn-top-resume').hidden = !wRun || !wPaused;

    // Worker tab pairing / paired card
    document.getElementById('worker-pair-card').hidden = wPaired;
    document.getElementById('worker-paired-card').hidden = !wPaired;
    if (wPaired) {
      document.getElementById('w-id').textContent = w.config.worker_id || '-';
      document.getElementById('w-coord-url').textContent = w.config.coordinator_url || '-';
      document.getElementById('w-cert-serial').textContent = w.config.cert_serial || '-';
      document.getElementById('w-status-badge').textContent = wStatus;
      document.getElementById('w-status-badge').className = 'status-tag ' + (wRun ? (wPaused ? 'status-warn' : 'status-ok') : '');
      document.getElementById('w-btn-start').hidden = wRun;
      document.getElementById('w-btn-stop').hidden = !wRun;
    }

    // Capabilities
    const caps = w.capabilities || {};
    document.getElementById('cap-cpu-ram').textContent = caps.live_resources_sampled
      ? `${caps.cpu_cores || 0} cores (${caps.cpu_usage_percent ?? 0}% load), ${caps.available_ram_mb ?? 0} / ${caps.ram_mb || 0} MB RAM free`
      : `${caps.cpu_cores || 0} cores, ${caps.ram_mb || 0} MB RAM`;
    document.getElementById('cap-disk').textContent = `${caps.free_disk_mb || 0} MB free`;
    document.getElementById('cap-gpus').textContent = (caps.gpus || []).map((g) => `${g.name} (${g.vram_mb} MB)`).join(', ') || 'None';
    document.getElementById('cap-runtimes').textContent = (caps.runtimes || []).join(', ') || 'None';
    document.getElementById('cap-codecs').textContent = (caps.codecs || []).join(', ') || 'None';
    document.getElementById('cap-sandbox').textContent = (caps.sandbox_backends || []).join(', ') || 'None';
    document.getElementById('cap-mounts').textContent = (caps.storage_mounts || []).join(', ') || 'None';

    if (!formsInitialized) {
      formsInitialized = true;
      const cc = c.config || {};
      const fc = document.getElementById('form-coord-config');
      fc.auto_start.checked = !!cc.auto_start;
      fc.mtls_listen.value = cc.mtls_listen || '0.0.0.0:8443';
      fc.admin_listen.value = cc.admin_listen || '127.0.0.1:8080';
      fc.retention_days.value = cc.retention_days || 14;
      fc.execution_policy.value = cc.execution_policy || 'prefer_remote';
      fc.remote_fallback_sec.value = cc.remote_fallback_sec ?? 15;
      fc.local_worker_enabled.checked = cc.local_worker_enabled !== false;
      fc.local_worker_cpu_cap.value = cc.local_worker_cpu_cap || 50;
      fc.local_worker_memory_mb.value = cc.local_worker_memory_mb || 2048;
      fc.shared_mounts.value = mapToLines(cc.shared_mounts);

      const wc = w.config || {};
      const con = wc.consent || {};
      const qh = con.quiet_hours || {};
      const fw = document.getElementById('form-worker-config');
      fw.opted_in.checked = !!con.opted_in;
      fw.auto_start.checked = !!w.auto_start;
      fw.max_concurrent_jobs.value = con.max_concurrent_jobs || 1;
      fw.idle_threshold_sec.value = con.idle_threshold_sec || 300;
      fw.cpu_percent_cap.value = con.cpu_percent_cap || 50;
      fw.memory_mb_cap.value = con.memory_mb_cap || 4096;
      fw.gpu_policy.value = con.gpu_policy || 'idle_only';
      fw.disk_cache_quota_mb.value = con.disk_cache_quota_mb || 10240;
      fw.grace_period_sec.value = con.grace_period_sec || 10;
      fw.max_host_cpu_percent.value = con.max_host_cpu_percent || 90;
      fw.max_host_ram_percent.value = con.max_host_ram_percent || 90;
      fw.min_free_disk_mb.value = con.min_free_disk_mb || 512;
      fw.quiet_enabled.checked = !!qh.enabled;
      fw.quiet_start.value = qh.start || '22:00';
      fw.quiet_end.value = qh.end || '07:00';
      fw.storage_mounts.value = mapToLines(wc.storage_mounts);
      fw.service_ports.value = mapToLines(wc.service_ports);
    }
  }

  function renderAssignmentModel() {
    if (lastAssignmentModel && window.ColumbinaAssignmentView) {
      window.ColumbinaAssignmentView.render(lastAssignmentModel, esc, { filter: workerFilter, sort: workerSort });
    }
  }

  function updateWorkerFilterCounts(workers) {
    const totals = { all: workers.length, busy: 0, ready: 0, paused: 0, offline: 0 };
    workers.forEach((worker) => {
      if (window.ColumbinaAssignmentView.workerMatches(worker, 'busy')) totals.busy++;
      if (window.ColumbinaAssignmentView.workerMatches(worker, 'ready')) totals.ready++;
      if (window.ColumbinaAssignmentView.workerMatches(worker, 'paused')) totals.paused++;
      if (window.ColumbinaAssignmentView.workerMatches(worker, 'offline')) totals.offline++;
    });
    Object.entries(totals).forEach(([key, value]) => {
      const el = document.getElementById(`filter-count-${key}`);
      if (el) el.textContent = String(value);
    });
  }

  async function refreshCluster() {
    const [status, workers, jobs, services, audit] = await Promise.all([
      api('/api/app/coord/status'),
      api('/api/app/coord/workers'),
      api('/api/app/coord/jobs'),
      api('/api/app/coord/services'),
      api('/api/app/coord/audit?limit=30')
    ]);
    const wList = workers.workers || [];
    const jList = jobs.jobs || [];
    const leaseDetails = await Promise.all(jList.filter(window.ColumbinaAssignmentMap.needsLeaseDetail).map(async (job) => {
      try { return [job.id, await api('/api/app/coord/jobs/' + encodeURIComponent(job.id))]; }
      catch { return [job.id, null]; }
    }));
    const familyRollups = status.family_queue_rollups || {};
    lastAssignmentModel = window.ColumbinaAssignmentMap.build(jList, wList, Object.fromEntries(leaseDetails), status.jobs_queued ?? 0, familyRollups);
    renderAssignmentModel();
    updateWorkerFilterCounts(wList);
    document.getElementById('m-workers-total').textContent = status.workers_total ?? 0;
    const publishingTotal = Object.values(familyRollups).reduce((sum, counts) => sum + Number(counts.publishing || 0), 0);
    document.getElementById('m-jobs-publishing').textContent = publishingTotal;
    document.getElementById('m-jobs-queued').textContent = status.jobs_queued ?? 0;
    document.getElementById('m-jobs-running').textContent = Math.max(0, Number(status.jobs_running || 0) - publishingTotal);
    document.getElementById('m-slots-in-use').textContent = `${status.worker_slots_used ?? 0} / ${status.worker_slots_total ?? 0}`;
    const stamp = Date.parse(status.server_time || '');
    const elapsed = Number.isFinite(stamp) ? Math.max(0, Math.round((Date.now() - stamp) / 1000)) : 0;
    document.getElementById('cluster-updated-at').textContent = elapsed < 2 ? 'Updated just now' : `Updated ${elapsed}s ago`;
    document.getElementById('home-m-workers').textContent = status.workers_total ?? 0;
    document.getElementById('home-m-idle').textContent = status.workers_idle ?? 0;
    document.getElementById('home-m-jobs').textContent = (status.jobs_queued ?? 0) + (status.jobs_running ?? 0);
    document.getElementById('home-m-retention').textContent = `${status.retention_days ?? 14}d`;
    document.getElementById('cluster-summary-line').textContent = `${status.workers_total ?? 0} workers · ${status.jobs_completed ?? 0} completed · ${status.jobs_failed ?? 0} failed · logs ${status.retention_days ?? 14}d`;
    if (appState && appState.coordinator && appState.coordinator.attached && status.execution_policy) {
      const coordForm = document.getElementById('form-coord-config');
      coordForm.execution_policy.value = status.execution_policy;
      coordForm.remote_fallback_sec.value = status.remote_fallback_sec ?? 15;
      coordForm.local_worker_enabled.checked = !!status.local_worker_enabled;
    }

    const warns = status.single_replica_warnings || [];
    document.getElementById('cluster-warning').textContent = warns.length
      ? `${warns.length} service alert${warns.length === 1 ? '' : 's'} · ${warns.map((item) => item.warning_message).join(' · ')}`
      : '';
    document.getElementById('outage-banner').hidden = true;
    if (coordinatorSettingsDirty) {
      const saveStatus = document.getElementById('settings-save-status');
      if (saveStatus) saveStatus.textContent = 'Unsaved changes';
    }

    const wtb = document.getElementById('workers-tbody');
    const isHostOverloaded = (w) => {
      const cap = w.capabilities || {};
      if (!cap.live_resources_sampled) return false;
      const con = w.consent || {};
      const maxCPU = con.max_host_cpu_percent || 90;
      const maxRAM = con.max_host_ram_percent || 90;
      const minDisk = con.min_free_disk_mb || 512;
      if (maxCPU < 100 && (cap.cpu_usage_percent || 0) >= maxCPU) return true;
      if ((cap.ram_mb || 0) > 0 && maxRAM < 100) {
        const avail = Math.max(0, Math.min(cap.ram_mb, cap.available_ram_mb || 0));
        const usedPct = Math.floor(((cap.ram_mb - avail) * 100) / cap.ram_mb);
        if (usedPct >= maxRAM) return true;
      }
      if (minDisk > 0 && (cap.free_disk_mb || 0) < minDisk) return true;
      return false;
    };

    wtb.innerHTML = wList.length ? wList.map((w) => {
      const cap = w.capabilities || {};
      const liveRes = cap.live_resources_sampled
        ? `<div class="hint mono">CPU ${esc(cap.cpu_usage_percent ?? 0)}%, ${esc(cap.available_ram_mb ?? 0)}/${esc(cap.ram_mb || 0)} MB free</div>`
        : '';
      const loadTag = isHostOverloaded(w) ? ' <span class="status-tag status-warn">high load</span>' : '';
      return `<tr>
      <td><strong>${esc(w.name)}</strong>${cap.is_local ? ' <span class="status-tag status-info">local</span>' : ''}<div class="hint mono">${esc(w.id)}</div></td>
      <td class="mono">${esc(w.os)}/${esc(w.arch)}${liveRes}</td>
      <td>${statusBadge(w.status)}${loadTag}</td>
      <td>opt-in: <strong>${w.consent && w.consent.opted_in ? 'yes' : 'no'}</strong><div class="hint">Slots ${esc(w.active_slots ?? 0)} / ${esc(w.max_concurrent_jobs ?? (w.consent && w.consent.max_concurrent_jobs) ?? 1)} · GPU ${esc(w.gpu_active_slots ?? 0)} active<br>GPU: ${esc((w.consent && w.consent.gpu_policy) || 'idle_only')}</div></td>
      <td class="mono">${w.idle && w.idle.is_idle ? 'idle' : 'active'} (${(w.idle && w.idle.idle_seconds) || 0}s)</td>
      <td>${w.status === 'revoked' ? '<span class="hint">revoked</span>' : `<button type="button" class="btn btn-danger btn-sm" data-revoke="${esc(w.id)}" data-name="${esc(w.name)}">Revoke</button>`}</td>
    </tr>`;
    }).join('') : '<tr><td colspan="6" class="empty">No paired workers.</td></tr>';
    wtb.querySelectorAll('[data-revoke]').forEach((btn) => {
      btn.addEventListener('click', () => {
        askConfirm('Revoke worker certificate?', `Revoking ${btn.dataset.name} immediately invalidates its mTLS certificate.`, async () => {
          await api('/api/app/coord/workers/' + encodeURIComponent(btn.dataset.revoke) + '/revoke', {
            method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ reason: 'desktop_app_revoke' })
          });
          showToast('Worker revoked.');
        });
      });
    });

    const jtb = document.getElementById('jobs-tbody');
    jtb.innerHTML = jList.length ? jList.map((j) => `<tr>
      <td><strong>${esc(j.name)}</strong><div class="hint mono">${esc(j.id)}</div></td>
      <td><span class="status-tag">${esc(j.family)}</span></td>
      <td>${statusBadge(j.status)}</td>
      <td class="mono">${j.active_lease_id ? '#' + esc(j.active_lease_id) : '-'}</td>
      <td class="mono">${esc(j.attempt_count)} / ${esc(j.max_retries + 1)}</td>
      <td><button type="button" class="btn btn-secondary btn-sm" data-inspect="${esc(j.id)}">Inspect</button></td>
    </tr>`).join('') : '<tr><td colspan="6" class="empty">No jobs.</td></tr>';
    jtb.querySelectorAll('[data-inspect]').forEach((btn) => {
      btn.addEventListener('click', async () => {
        const detail = await api('/api/app/coord/jobs/' + encodeURIComponent(btn.dataset.inspect));
        document.getElementById('inspect-content').textContent = JSON.stringify(detail, null, 2);
        document.getElementById('dlg-inspect').showModal();
      });
    });

    const stb = document.getElementById('services-tbody');
    const sList = services.services || [];
    stb.innerHTML = sList.length ? sList.map((sv) => `<tr>
      <td><strong>${esc(sv.name)}</strong></td>
      <td class="mono">${esc(sv.enabled_replicas)}</td>
      <td class="mono">${esc(sv.healthy_replicas)}</td>
      <td class="mono">${esc(sv.draining_replicas)}</td>
      <td>${sv.single_replica_warning ? `<span class="status-tag status-warn">Outage Risk</span> ${esc(sv.warning_message)}` : '<span class="status-tag status-ok">Redundant</span>'}</td>
    </tr>`).join('') : '<tr><td colspan="5" class="empty">No live services.</td></tr>';

    const atb = document.getElementById('audit-tbody');
    const aList = audit.events || [];
    atb.innerHTML = aList.length ? aList.map((ev) => `<tr>
      <td class="hint mono">${esc(new Date(ev.timestamp).toLocaleTimeString())}</td>
      <td class="mono">${esc(ev.actor)}</td>
      <td>${esc(ev.action)}</td>
      <td class="mono">${esc(ev.target_type)}:${esc(ev.target_id)}</td>
      <td class="hint mono">${esc(ev.details ? JSON.stringify(ev.details) : '')}</td>
    </tr>`).join('') : '<tr><td colspan="5" class="empty">No audit events recorded yet.</td></tr>';
  }

  async function refresh() {
    if (isRestarting) return;
    try {
      const s = await api('/api/app/state');
      renderState(s);
      if (s.coordinator && s.coordinator.running) {
        await refreshCluster();
      }
    } catch (err) {
      if (!isRestarting) showToast('Status error: ' + err.message, true);
    }
  }

  async function toggleAutostart(enable) {
    try {
      const path = enable ? '/api/app/autostart/enable' : '/api/app/autostart/disable';
      await api(path, { method: 'POST' });
      showToast(enable ? 'Run on Boot enabled.' : 'Run on Boot disabled.');
    } catch (err) {
      showToast('Run on Boot failed: ' + err.message, true);
    }
    refresh();
  }

  // Nav tabs
  document.querySelectorAll('.nav-item').forEach((btn) => {
    btn.addEventListener('click', () => switchTab(btn.dataset.tab));
  });
  document.querySelector('.brand').addEventListener('click', (event) => { event.preventDefault(); switchTab('home'); });
  document.getElementById('footer-context-link').addEventListener('click', (event) => switchTab(event.currentTarget.dataset.tab));
  document.getElementById('footer-runboot').addEventListener('click', () => switchTab('settings'));
  document.getElementById('btn-refresh').addEventListener('click', refresh);
  document.getElementById('btn-cluster-refresh').addEventListener('click', refreshCluster);
  document.getElementById('btn-worker-go-pair').addEventListener('click', () => switchTab('worker'));

  document.querySelectorAll('[data-worker-filter]').forEach((btn) => {
    btn.addEventListener('click', () => {
      workerFilter = btn.dataset.workerFilter;
      document.querySelectorAll('[data-worker-filter]').forEach((item) => item.classList.toggle('is-active', item === btn));
      renderAssignmentModel();
    });
  });
  document.querySelectorAll('[data-worker-sort]').forEach((btn) => {
    btn.addEventListener('click', () => {
      workerSort = btn.dataset.workerSort;
      document.querySelectorAll('[data-worker-sort]').forEach((item) => item.classList.toggle('is-active', item === btn));
      renderAssignmentModel();
    });
  });

  // Autostart toggles
  document.getElementById('home-autostart').addEventListener('change', (e) => toggleAutostart(e.target.checked));
  document.getElementById('settings-autostart').addEventListener('change', (e) => toggleAutostart(e.target.checked));

  // Coordinator controls
  const startCoord = async () => {
    try { await api('/api/app/coordinator/start', { method: 'POST' }); showToast('Coordinator started.'); }
    catch (err) { showToast(err.message, true); }
    refresh();
  };
  document.getElementById('btn-coord-start').addEventListener('click', startCoord);
  document.getElementById('btn-cluster-start-coord').addEventListener('click', startCoord);
  document.getElementById('btn-coord-stop').addEventListener('click', async () => {
    try { await api('/api/app/coordinator/stop', { method: 'POST' }); showToast('Coordinator stopped.'); }
    catch (err) { showToast(err.message, true); }
    refresh();
  });
  document.getElementById('home-coord-auto').addEventListener('change', async (e) => {
    const cfg = Object.assign({}, (appState && appState.coordinator && appState.coordinator.config) || {}, { auto_start: e.target.checked });
    try {
      await api('/api/app/coordinator/config', { method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(cfg) });
      document.getElementById('cc-auto-start').checked = e.target.checked;
      showToast('Coordinator startup setting saved.');
    } catch (err) { showToast(err.message, true); }
    refresh();
  });

  // Worker controls
  const startWorker = async () => {
    try { await api('/api/app/worker/start', { method: 'POST' }); showToast('Worker started.'); }
    catch (err) { showToast(err.message, true); }
    refresh();
  };
  const stopWorker = async () => {
    try { await api('/api/app/worker/stop', { method: 'POST' }); showToast('Worker stopped.'); }
    catch (err) { showToast(err.message, true); }
    refresh();
  };
  document.getElementById('btn-worker-start').addEventListener('click', startWorker);
  document.getElementById('w-btn-start').addEventListener('click', startWorker);
  document.getElementById('btn-worker-stop').addEventListener('click', stopWorker);
  document.getElementById('w-btn-stop').addEventListener('click', stopWorker);

  document.getElementById('btn-top-pause').addEventListener('click', async () => {
    try { await api('/api/app/worker/pause', { method: 'POST' }); showToast('Worker paused immediately.'); }
    catch (err) { showToast(err.message, true); }
    refresh();
  });
  document.getElementById('btn-top-resume').addEventListener('click', async () => {
    try { await api('/api/app/worker/resume', { method: 'POST' }); showToast('Worker resumed.'); }
    catch (err) { showToast(err.message, true); }
    refresh();
  });

  document.getElementById('home-worker-auto').addEventListener('change', async (e) => {
    try {
      await api('/api/app/worker/config', { method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ auto_start: e.target.checked }) });
      document.getElementById('wc-auto-start').checked = e.target.checked;
      showToast('Worker startup setting saved.');
    } catch (err) { showToast(err.message, true); }
    refresh();
  });

  document.getElementById('home-worker-optin').addEventListener('change', async (e) => {
    try {
      await api('/api/app/worker/config', { method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ opted_in: e.target.checked }) });
      document.getElementById('wc-opted-in').checked = e.target.checked;
      showToast(e.target.checked ? 'Worker opted in.' : 'Worker opted out.');
    } catch (err) { showToast(err.message, true); }
    refresh();
  });

  document.getElementById('w-btn-revoke').addEventListener('click', () => {
    askConfirm('Revoke this worker?', 'This immediately revokes the device certificate on the coordinator and deletes local keys.', async () => {
      try {
        const res = await api('/api/app/worker/revoke', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ force_local: false })
        });
        showToast(res.coordinator_revoked ? 'Worker pairing revoked on coordinator.' : 'Local credentials removed.');
      } catch (err) {
        askConfirm(
          'Coordinator unreachable',
          `Could not confirm revocation on the coordinator (${err.message}). Remove local credentials anyway? You must still revoke this certificate on the coordinator.`,
          async () => {
            await api('/api/app/worker/revoke', {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({ force_local: true })
            });
            showToast('Local keys removed. Revoke on coordinator when online.');
          }
        );
      }
    });
  });

  // Forms
  document.getElementById('form-worker-pair').addEventListener('submit', async (e) => {
    e.preventDefault();
    const fd = new FormData(e.target);
    try {
      await api('/api/app/worker/pair', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          coordinator_url: fd.get('coordinator_url'),
          token: fd.get('token'),
          worker_name: fd.get('worker_name'),
          ca_fingerprint: fd.get('ca_fingerprint')
        })
      });
      formsInitialized = false;
      showToast('Paired.');
      refresh();
    } catch (err) { showToast('Pair failed: ' + err.message, true); }
  });

  document.getElementById('form-worker-config').addEventListener('submit', async (e) => {
    e.preventDefault();
    const fd = new FormData(e.target);
    try {
      await api('/api/app/worker/config', {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          opted_in: !!fd.get('opted_in'),
          auto_start: !!fd.get('auto_start'),
          max_concurrent_jobs: Number(fd.get('max_concurrent_jobs')),
          idle_threshold_sec: Number(fd.get('idle_threshold_sec')),
          cpu_percent_cap: Number(fd.get('cpu_percent_cap')),
          memory_mb_cap: Number(fd.get('memory_mb_cap')),
          gpu_policy: fd.get('gpu_policy'),
          disk_cache_quota_mb: Number(fd.get('disk_cache_quota_mb')),
          grace_period_sec: Number(fd.get('grace_period_sec')),
          max_host_cpu_percent: Number(fd.get('max_host_cpu_percent')),
          max_host_ram_percent: Number(fd.get('max_host_ram_percent')),
          min_free_disk_mb: Number(fd.get('min_free_disk_mb')),
          quiet_hours: {
            enabled: !!fd.get('quiet_enabled'),
            start: String(fd.get('quiet_start') || '22:00'),
            end: String(fd.get('quiet_end') || '07:00')
          },
          storage_mounts: linesToMap(fd.get('storage_mounts'), false),
          service_ports: linesToMap(fd.get('service_ports'), true)
        })
      });
      showToast('Worker consent settings saved.');
      refresh();
    } catch (err) { showToast('Save failed: ' + err.message, true); }
  });

  document.getElementById('form-coord-config').addEventListener('submit', async (e) => {
    e.preventDefault();
    const fd = new FormData(e.target);
    try {
      await api('/api/app/coordinator/config', {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          auto_start: !!fd.get('auto_start'),
          mtls_listen: fd.get('mtls_listen'),
          admin_listen: fd.get('admin_listen'),
          retention_days: Number(fd.get('retention_days')),
          execution_policy: fd.get('execution_policy'),
          remote_fallback_sec: Number(fd.get('remote_fallback_sec')),
          local_worker_enabled: !!fd.get('local_worker_enabled'),
          local_worker_cpu_cap: Number(fd.get('local_worker_cpu_cap')),
          local_worker_memory_mb: Number(fd.get('local_worker_memory_mb')),
          shared_mounts: linesToMap(fd.get('shared_mounts'), false)
        })
      });
      coordinatorSettingsDirty = false;
      document.getElementById('settings-save-status').textContent = 'Saved';
      document.getElementById('btn-settings-save').disabled = true;
      showToast('Coordinator configuration saved.');
      refresh();
    } catch (err) { showToast('Save failed: ' + err.message, true); }
  });

  const coordinatorForm = document.getElementById('form-coord-config');
  const setCoordinatorSettingsDirty = (dirty) => {
    coordinatorSettingsDirty = !!dirty;
    const attached = !!(appState && appState.coordinator && appState.coordinator.attached);
    document.getElementById('btn-settings-save').disabled = attached || !coordinatorSettingsDirty;
    document.getElementById('settings-save-status').textContent = attached ? 'Attached' : (coordinatorSettingsDirty ? 'Unsaved changes' : 'Saved');
  };
  coordinatorForm.addEventListener('input', () => setCoordinatorSettingsDirty(true));
  coordinatorForm.addEventListener('change', () => setCoordinatorSettingsDirty(true));
  document.getElementById('btn-settings-save').addEventListener('click', () => coordinatorForm.requestSubmit());

  // Pair Token dialog
  const dlgPair = document.getElementById('dlg-pair');
  const openPairDlg = () => {
    document.getElementById('pair-token-out').hidden = true;
    dlgPair.showModal();
  };
  document.getElementById('btn-open-pair').addEventListener('click', openPairDlg);
  document.getElementById('btn-home-pair-token').addEventListener('click', openPairDlg);
  document.getElementById('btn-nav-pair-token').addEventListener('click', openPairDlg);
  document.getElementById('btn-copy-lan').addEventListener('click', async (e) => {
    const btn = e.currentTarget;
    const val = btn.dataset.copy || '';
    if (!val) return;
    try { await navigator.clipboard.writeText(val); showToast('Coordinator URL copied.'); }
    catch { showToast(val); }
  });
  document.getElementById('btn-pair-close').addEventListener('click', () => closeDialog(dlgPair));
  dlgPair.addEventListener('close', () => { dlgPair.returnValue = ''; });
  document.getElementById('form-pair-token').addEventListener('submit', async (e) => {
    e.preventDefault();
    const fd = new FormData(e.target);
    try {
      const res = await api('/api/app/coord/pairing/tokens', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ label: fd.get('label'), ttl_minutes: Number(fd.get('ttl_minutes')) })
      });
      const coordURL = (appState && appState.coordinator && appState.coordinator.mtls_url) || 'https://<main-pc-ip>:8443';
      const box = document.getElementById('pair-token-out');
      box.hidden = false;
      box.textContent = `Token: ${res.token}\nExpires: ${res.expires_at}\nCoordinator URL: ${coordURL}`;
    } catch (err) { showToast(err.message, true); }
  });

  // Submit Job dialog
  const dlgJob = document.getElementById('dlg-job');
  const jobSpec = document.getElementById('job-spec');
  jobSpec.value = defaultSpecs.ci_dev;
  document.getElementById('job-family').addEventListener('change', (e) => {
    jobSpec.value = defaultSpecs[e.target.value] || '{}';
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
    try { specObj = JSON.parse(String(fd.get('spec') || '{}')); }
    catch (pErr) { errEl.hidden = false; errEl.textContent = 'Invalid JSON: ' + pErr.message; return; }
    const payload = { name: fd.get('name'), family: fd.get('family'), spec: specObj };
    const pol = String(fd.get('execution_policy') || '').trim();
    if (pol) payload.requirements = { execution_policy: pol };
    try {
      await api('/api/app/coord/jobs', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      });
      await closeDialog(dlgJob);
      showToast('Job queued.');
      refresh();
    } catch (err) { errEl.hidden = false; errEl.textContent = err.message; }
  });

  // Updates UI
  document.getElementById('btn-sidebar-update').addEventListener('click', () => {
    switchTab('settings');
    const card = document.getElementById('card-updates');
    if (card) card.scrollIntoView({ behavior: 'smooth', block: 'start' });
  });

  document.getElementById('btn-update-check').addEventListener('click', async () => {
    const btn = document.getElementById('btn-update-check');
    btn.disabled = true;
    btn.textContent = 'Checking...';
    try {
      const st = await api('/api/app/update/check', { method: 'POST' });
      renderUpdateState(st);
      if (st.update_available) {
        showToast('A new update is available.');
      } else {
        showToast('Columbina is up to date.');
      }
    } catch (err) {
      showToast('Update check failed: ' + err.message, true);
      refresh();
    }
  });

  async function waitForRestartAndReload(targetVersion) {
    const deadline = Date.now() + 30000;
    while (Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 600));
      try {
        const res = await fetch('/api/app/ping', { cache: 'no-store' });
        if (res.ok) {
          const data = await res.json();
          if (data && data.ok && (!targetVersion || data.version === targetVersion || data.version !== (appState && appState.version))) {
            window.location.reload();
            return;
          }
        }
      } catch {
        // Expected briefly while the updated executable restarts.
      }
    }
    isRestarting = false;
    showToast('Restart took longer than expected. Reload this page manually.', true);
  }

  document.getElementById('btn-update-apply').addEventListener('click', () => {
    askConfirm(
      'Update and restart Columbina?',
      'Verify and install the available update, then restart Columbina. Active local jobs will stop cleanly.',
      async () => {
        isRestarting = true;
        renderUpdateState(Object.assign({}, (appState && appState.update) || {}, {
          status: 'downloading',
          message: 'Downloading release binary and SHA256SUMS.txt...'
        }));
        try {
          const res = await api('/api/app/update/apply', { method: 'POST' });
          renderUpdateState(Object.assign({}, (appState && appState.update) || {}, {
            status: 'restarting',
            message: 'Update installed. Restarting...'
          }));
          showToast('Update verified. Restarting Columbina...');
          waitForRestartAndReload(res.target_version);
        } catch (err) {
          isRestarting = false;
          showToast('Update failed: ' + err.message, true);
          throw err;
        }
      }
    );
  });

  // Maintenance & Quit
  document.getElementById('btn-backup').addEventListener('click', async () => {
    try { const r = await api('/api/app/coord/admin/backup', { method: 'POST' }); showToast('Backup verified: ' + r.path); }
    catch (err) { showToast(err.message, true); }
  });
  document.getElementById('btn-prune').addEventListener('click', async () => {
    try { const r = await api('/api/app/coord/admin/prune', { method: 'POST' }); showToast(`Pruned ${r.deleted} expired log row(s).`); }
    catch (err) { showToast(err.message, true); }
  });
  document.getElementById('btn-quit').addEventListener('click', () => {
    askConfirm('Quit Columbina?', 'The app and its local worker will shut down.', async () => {
      await api('/api/app/quit', { method: 'POST' });
      showToast('Columbina is shutting down.');
    });
  });

  refresh();
  setInterval(refresh, 3000);
})();
