(() => {
  'use strict';

  const heroCmds = {
    linux: 'curl -fLo columbina https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-linux-amd64 && chmod +x columbina',
    windows: 'Invoke-WebRequest -Uri "https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-windows-amd64.exe" -OutFile "columbina.exe"'
  };

  const dlCmds = {
    linux: `curl -fLo columbina https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-linux-amd64\nchmod +x columbina\n./columbina`,
    windows: `Invoke-WebRequest -Uri "https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-windows-amd64.exe" -OutFile "columbina.exe"\n.\\columbina.exe`,
    source: `git clone https://github.com/FireFlyDeveloper/Columbina.git\ncd Columbina\nmake build`
  };

  document.querySelectorAll('[data-cmd]').forEach((btn) => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('[data-cmd]').forEach((b) => b.classList.toggle('is-active', b === btn));
      document.getElementById('hero-cmd').textContent = heroCmds[btn.dataset.cmd] || heroCmds.linux;
    });
  });

  document.querySelectorAll('[data-dl]').forEach((btn) => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('[data-dl]').forEach((b) => b.classList.toggle('is-active', b === btn));
      document.getElementById('dl-cmd').textContent = dlCmds[btn.dataset.dl] || dlCmds.linux;
    });
  });

  document.querySelectorAll('.copy-btn').forEach((btn) => {
    btn.addEventListener('click', async () => {
      const target = document.getElementById(btn.dataset.target);
      if (!target) return;
      const orig = btn.textContent;
      try {
        await navigator.clipboard.writeText(target.textContent.trim());
        btn.textContent = 'Copied';
      } catch {
        btn.textContent = 'Select & Copy';
      }
      setTimeout(() => { btn.textContent = orig; }, 1600);
    });
  });
})();
