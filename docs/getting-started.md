# Getting Started

Columbina ships as a **single static executable** (`columbina` on Linux, `columbina.exe` on Windows) with zero dependencies and no unzipping required.

---

## 1. Download

Grab the latest binary from [**GitHub Releases**](https://github.com/FireFlyDeveloper/Columbina/releases/latest):

| Platform | Direct Download | Notes |
| --- | --- | --- |
| **Windows (`amd64`)** | [`columbina-windows-amd64.exe`](https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-windows-amd64.exe) | Native GUI — no terminal window |
| **Windows (`arm64`)** | [`columbina-windows-arm64.exe`](https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-windows-arm64.exe) | Native GUI — no terminal window |
| **Linux (`amd64`)** | [`columbina-linux-amd64`](https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-linux-amd64) | Static ELF64 (`Terminal=false` menu entry) |
| **Linux (`arm64`)** | [`columbina-linux-arm64`](https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-linux-arm64) | Static ELF64 (`Terminal=false` menu entry) |

### Verify Checksums (Optional)

```bash
# Linux (amd64)
curl -fLo columbina https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-linux-amd64
chmod +x columbina
curl -fsSLO https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/SHA256SUMS.txt
grep columbina-linux-amd64 SHA256SUMS.txt | sed 's/columbina-linux-amd64/columbina/' | sha256sum -c -
```

```powershell
# Windows (amd64)
Invoke-WebRequest -Uri "https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-windows-amd64.exe" -OutFile "columbina.exe"
Get-FileHash .\columbina.exe -Algorithm SHA256
```

### Build from Source (Optional)

Requires **Go 1.24+** (zero CGo required):

```bash
git clone https://github.com/FireFlyDeveloper/Columbina.git
cd Columbina
make build   # outputs bin/linux/columbina and bin/windows/columbina.exe
```

---

## 2. Launch the Desktop App (No Terminal Required)

- **Windows**: Double-click `columbina.exe`. It opens directly into the Desktop App window with a system tray icon (**Open Columbina**, **Pause Now**, **Resume**, **Revoke Pairing**, **Quit Columbina**) and no console window. Logs are written to `%APPDATA%\Columbina\columbina-app.log`.
- **Linux**: Run `./columbina` once to open the Desktop App. On desktop sessions it automatically installs a `Terminal=false` entry at `~/.local/share/applications/columbina.desktop` so you can launch it from your application menu afterward.

Re-launching Columbina while it is already running brings up the existing instance.

---

## 3. Enable Run on Boot

Open the **Home** tab (or **Settings & Startup**) and toggle **Run Columbina on Boot / Login**:

- **Windows**: Registers `HKCU\Software\Microsoft\Windows\CurrentVersion\Run\Columbina` (no admin/UAC required). Starts in your interactive desktop session so keyboard/mouse idle sensing (`GetLastInputInfo`) and the tray icon work automatically.
- **Linux (desktop)**: Creates `~/.config/autostart/columbina.desktop` (XDG autostart).
- **Linux (headless)**: Installs and enables a `systemd --user` unit (`~/.config/systemd/user/columbina.service`).

---

## 4. Set Up Your Pool

### On Your Main PC (Coordinator)

1. Open **Home** → click **Start Coordinator** (and optionally check *Start Coordinator automatically on boot*).
2. Click **Generate Pair Token**, label your worker PC, and copy the **Token** and **Coordinator mTLS URL** (e.g. `https://192.168.1.10:8443`).
3. Use **Cluster & Jobs** to monitor workers, submit jobs, view live services, run SQLite backups, or prune old logs.

### On Each Worker PC (Idle Compute)

1. Open **Worker & Consent**.
2. Enter the **Coordinator mTLS URL** and **One-Time Pairing Token**, then click **Pair This PC**.
3. Review your **Owner Consent & Resource Limits** (defaults are conservative: `opted_in` off, `gpu_policy = idle_only`, live services off).
4. Toggle **Opt In**, optionally check *Start Worker automatically on boot*, and click **Start Worker**.
5. Anytime you need your machine back immediately, click **Pause Now** in the top bar or system tray.

---

## Next Steps

- Learn how Columbina keeps work isolated and fault-tolerant in [**Architecture & Workloads**](architecture.md) and [**Security Model**](security.md).
- Automating headless servers or scripts? See the optional [**CLI Reference**](cli-reference.md).
