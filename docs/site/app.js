(() => {
  'use strict';

  const dlCmds = {
    linux: `curl -fLo columbina https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-linux-amd64\nchmod +x columbina\n./columbina`,
    windows: `Invoke-WebRequest -Uri "https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-windows-amd64.exe" -OutFile "columbina.exe"\n.\\columbina.exe`,
    source: `git clone https://github.com/FireFlyDeveloper/Columbina.git\ncd Columbina\nmake build`
  };

  // Theme management
  const THEME_KEY = 'columbina-site-theme';
  const themeOrder = ['system', 'light', 'dark'];
  const themeNames = { system: 'System', light: 'Light', dark: 'Dark' };

  function applyTheme(mode) {
    const valid = themeOrder.includes(mode) ? mode : 'system';
    if (valid === 'system') document.documentElement.removeAttribute('data-theme');
    else document.documentElement.setAttribute('data-theme', valid);
    const btn = document.getElementById('btn-theme');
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

  let currentTheme = 'system';
  try { currentTheme = localStorage.getItem(THEME_KEY) || 'system'; } catch {}
  applyTheme(currentTheme);

  const btnTheme = document.getElementById('btn-theme');
  if (btnTheme) {
    btnTheme.addEventListener('click', () => {
      currentTheme = themeOrder[(themeOrder.indexOf(currentTheme) + 1) % themeOrder.length];
      try { localStorage.setItem(THEME_KEY, currentTheme); } catch {}
      applyTheme(currentTheme);
    });
  }

  // Mobile menu overlay
  const menuBtn = document.getElementById('btn-menu-toggle');
  const mobileMenu = document.getElementById('mobile-menu');
  const mainEl = document.getElementById('main-content');

  function setMenuOpen(open) {
    mobileMenu.hidden = !open;
    mobileMenu.classList.toggle('is-open', open);
    menuBtn.setAttribute('aria-expanded', open ? 'true' : 'false');
    menuBtn.setAttribute('aria-label', open ? 'Close menu' : 'Open menu');
    mainEl.inert = open;
  }

  if (menuBtn && mobileMenu) {
    menuBtn.addEventListener('click', () => {
      setMenuOpen(mobileMenu.hidden);
    });
    mobileMenu.querySelectorAll('.mobile-link').forEach((link) => {
      link.addEventListener('click', () => setMenuOpen(false));
    });
    document.addEventListener('keydown', (e) => {
      if (e.key === 'Escape' && !mobileMenu.hidden) {
        setMenuOpen(false);
        menuBtn.focus();
      }
    });
  }

  // Download platform command tabs
  document.querySelectorAll('[data-dl]').forEach((btn) => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('[data-dl]').forEach((b) => {
        const active = b === btn;
        b.classList.toggle('is-active', active);
        b.setAttribute('aria-selected', active ? 'true' : 'false');
      });
      document.getElementById('dl-cmd').textContent = dlCmds[btn.dataset.dl] || dlCmds.linux;
    });
  });

  // Copy command buttons
  document.querySelectorAll('.copy-btn').forEach((btn) => {
    btn.addEventListener('click', async () => {
      const target = document.getElementById(btn.dataset.target);
      const label = btn.querySelector('span');
      if (!target || !label) return;
      const orig = label.textContent;
      try {
        await navigator.clipboard.writeText(target.textContent.trim());
        label.textContent = 'Copied';
      } catch {
        label.textContent = 'Select and copy';
      }
      setTimeout(() => { label.textContent = orig; }, 1600);
    });
  });

  // Scroll reveals via IntersectionObserver (never scroll event listeners)
  const revealItems = document.querySelectorAll('[data-reveal]');
  const reduceMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  if (reduceMotion || !('IntersectionObserver' in window)) {
    revealItems.forEach((el) => el.classList.add('is-revealed'));
  } else {
    const observer = new IntersectionObserver((entries, obs) => {
      entries.forEach((entry) => {
        if (entry.isIntersecting) {
          entry.target.classList.add('is-revealed');
          obs.unobserve(entry.target);
        }
      });
    }, { threshold: 0.12 });
    revealItems.forEach((el) => observer.observe(el));
  }
})();
