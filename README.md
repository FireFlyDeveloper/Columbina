<p align="center">
  <img src="docs/assets/hero-banner.jpg" alt="Columbina — A LAN-First Pool of Consent-Based Compute" width="100%">
</p>

<h1 align="center">Columbina</h1>

<p align="center">
  <strong>Move suitable work to idle PCs—without taking control away from the people using them.</strong>
</p>

<p align="center">
  <a href="https://github.com/FireFlyDeveloper/Columbina/releases/latest"><img src="https://img.shields.io/github/v/release/FireFlyDeveloper/Columbina?style=flat-square&color=4c9aff" alt="Latest Release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-2ecc71?style=flat-square" alt="MIT License"></a>
  <img src="https://img.shields.io/badge/Go-1.24%20(CGO__ENABLED%3D0)-00ADD8?style=flat-square&logo=go&logoColor=white" alt="Go 1.24 Zero-CGo">
  <img src="https://img.shields.io/badge/platform-Linux%20%7C%20Windows-141a23?style=flat-square" alt="Linux and Windows">
  <img src="https://img.shields.io/badge/transport-TLS%201.3%20mTLS-f1a638?style=flat-square" alt="TLS 1.3 mTLS">
</p>

<p align="center">
  <a href="#architecture">Architecture</a> •
  <a href="#fault-tolerant-execution--preemption">Lifecycle &amp; Preemption</a> •
  <a href="#installation">Installation</a> •
  <a href="#quickstart">Quickstart</a> •
  <a href="#workload-families">Workloads</a> •
  <a href="#security-model">Security</a> •
  <a href="#contributing">Contributing</a>
</p>

---

**Columbina** is a self-hosted, LAN-first compute pool shipped as a **single static binary** (`columbina` / `columbina.exe`) with zero CGo dependencies for **Linux** and **Windows**. It pairs a main-PC coordinator (with a strictly local SQLite queue and embedded offline web dashboard) with opt-in worker agents across a trusted local network.

> **Why Columbina?** Most distributed schedulers assume dedicated servers and always-on availability. Columbina is designed for *real desks and home/lab PCs*: explicit owner opt-in, interactive idle sensing, instant **Pause Now**, hard process-group preemption, and zero public network exposure.

---

## Core Principles

- **Explicit Owner Consent** — Devices join only via short-lived, one-time pairing tokens signed by the coordinator's local ECDSA P-256 CA. `opted_in`, GPU compute during active use, and live services all default to off / conservative settings.
- **Local Owner Activity Always Wins** — The moment a person touches their keyboard/mouse or clicks **Pause Now**, the worker stops accepting work, requests cooperative yield/checkpointing, drains live services, and hard-kills unresponsive process trees within a bounded grace window.
- **Fail-Closed Capability Matching** — Jobs declare OS, architecture, CPU/RAM/disk, GPU/VRAM, runtimes, codecs, logical storage mounts (`share://`), and sandbox requirements. Missing prerequisites block dispatch.
- **Split Data Paths** — Small CI logs and reports move over bounded coordinator HTTPS endpoints (50 MB cap). Media, AI models, batch datasets, and large files run directly on pre-mounted shared storage (SMB/NAS) plus worker-local LRU model caching under hard disk quotas.
- **Zero-CGo, Strictly Local State** — Uses `modernc.org/sqlite` (WAL, `synchronous=FULL`) strictly on local disk and refuses network filesystems (NFS/CIFS/SMB/UNC) by default.

---

## Architecture

<p align="center">
  <img src="docs/assets/architecture.jpg" alt="Columbina Architecture Diagram" width="100%">
</p>

| Role | Subcommand | Responsibility |
| --- | --- | --- |
| **Coordinator** | `columbina coordinator` | Local ECDSA CA, TLS 1.3 mTLS control plane, local-only SQLite queue, lease sweeper, log pruner, backup/restore, and embedded offline web dashboard |
| **Worker Agent** | `columbina worker` | Opt-in job runner with live capability probing, LRU model cache, OS sandboxing, process-group caps, and local IPC control |
| **Tray / Companion** | `columbina tray` | Windows interactive user-session helper (`GetLastInputInfo` → Named Pipe `\\.\pipe\columbina-worker` + **Pause Now** tray menu) & Linux Unix-socket monitor |
| **Operator CLI** | `columbina <cmd>` | Pairing tokens, worker inspection/revocation, job submission, live services, audit logs, SQLite backup/restore, inventory validation, and Ed25519 signed updates |

---

## Fault-Tolerant Execution & Preemption

<p align="center">
  <img src="docs/assets/lifecycle-preemption.jpg" alt="Fault-Tolerant Execution and Preemption Lifecycle" width="100%">
</p>

1. **Monotonic Lease Fencing** — Every claimed job receives a time-limited, monotonically increasing `lease_id`. Outputs are written only to `.staging/<job_id>_<lease_id>/`.
2. **Hard Process-Group Preemption** — On owner activity or **Pause Now**, workers signal cooperative yield (and save checkpoints when supported). If a process tree (e.g., a GPU inference or transcode child holding VRAM) ignores `SIGTERM` past the grace window, the OS adapter enforces hard termination via **cgroups v2** (`cgroup.kill`) on Linux and **Windows Job Objects** (`TerminateJobObject`) on Windows.
3. **SHA-256 Verification & Atomic Promotion** — The coordinator validates the active lease and output manifest before atomically promoting artifacts. Stale or waking workers attempting to commit an expired lease are rejected with `409 Conflict`, and stale staging directories are garbage-collected automatically.

---

## Workload Families

| Family | Example Work | Isolation & Data Path |
| --- | --- | --- |
| `ci_dev` | Unit tests, builds, linting, packaging | Mandatory strict sandbox (Linux `unshare` + `pivot_root` / rootless Podman/Docker; Windows WSL2 / Docker / low-privilege ACL user); small artifacts via coordinator HTTP |
| `ai` | Batch inference, embeddings, evaluations | GPU/VRAM matching, `idle_only` GPU policy by default, local LRU model cache with hard disk quota, chunked checkpoint/resume |
| `media` | Transcoding, rendering, integrity checks | Codec checks (`ffmpeg`), chunked progress, SHA-256 output verification, direct `share://` SMB/NAS storage |
| `data_batch` | Word indexing, CSV summaries, simulations | Explicit inputs/outputs, deterministic repeat-safe execution, lease-fenced output promotion |
| `large_files` | Checksums, tar.gz archival, gzip compression | Strict data locality (rejects non-`share://` paths), optional LAN bandwidth limiting |

### Optional Always-On Service Balancing

Live service mode is **disabled by default**. When a worker owner explicitly opts into serving a named HTTP service, the coordinator performs active `/healthz` checks, respects drain windows on owner return, and emits explicit **single-replica outage warnings** in logs, API responses, and the dashboard whenever fewer than two healthy replicas are available.

---

## Installation

### Option 1: Single-File Binary Download (Recommended)

One executable per platform (~11 MB), zero dependencies, no unzipping required. Download from [**GitHub Releases**](https://github.com/FireFlyDeveloper/Columbina/releases/latest):

| Platform | Direct Download |
| --- | --- |
| **Linux (amd64)** | [`columbina-linux-amd64`](https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-linux-amd64) |
| **Linux (arm64)** | [`columbina-linux-arm64`](https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-linux-arm64) |
| **Windows (amd64)** | [`columbina-windows-amd64.exe`](https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-windows-amd64.exe) |
| **Windows (arm64)** | [`columbina-windows-arm64.exe`](https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-windows-arm64.exe) |

```bash
# Linux (amd64) — download & verify
curl -fLo columbina https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-linux-amd64
chmod +x columbina
./columbina version

# Optional SHA-256 verification
curl -fsSLO https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/SHA256SUMS.txt
grep columbina-linux-amd64 SHA256SUMS.txt | sed 's/columbina-linux-amd64/columbina/' | sha256sum -c -
```

```powershell
# Windows (amd64) — download & verify in PowerShell
Invoke-WebRequest -Uri "https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-windows-amd64.exe" -OutFile "columbina.exe"
.\columbina.exe version
```

### Option 2: Build from Source

Requires **Go 1.24+**. Zero CGo dependencies are needed.

```bash
git clone https://github.com/FireFlyDeveloper/Columbina.git
cd Columbina
make build        # produces bin/linux/columbina and bin/windows/columbina.exe
```

---

## Quickstart (Desktop GUI — No CLI Required)

Download `columbina` (Linux) or `columbina.exe` (Windows) and **simply open / double-click it** — no command line or terminal required:

1. **Launch Columbina** — opens the built-in Desktop App window (and on Windows adds a system tray icon with **Open Columbina**, **Pause Now**, **Resume**, **Revoke Pairing**, and **Quit**).
2. **Toggle Run on Boot** on the **Home** tab (or **Settings & Startup**):
   - **Windows**: registers `HKCU\Software\Microsoft\Windows\CurrentVersion\Run\Columbina` (no admin/UAC required; launches in your desktop session so `GetLastInputInfo` idle detection and the tray icon work automatically).
   - **Linux**: creates an XDG desktop autostart + menu entry (`~/.config/autostart/columbina.desktop`) for desktop sessions, or a `systemd --user` service on headless hosts.
3. **Choose this PC's role visually**:
   - **Main PC (Coordinator)**: click **Start Coordinator** (and optionally *Start Coordinator automatically on boot*), then click **Generate Pair Token** and manage workers, jobs, services, and backups in **Cluster & Jobs**.
   - **Worker PC (Idle Compute)**: open **Worker & Consent**, paste the Coordinator URL & one-time token, toggle **Opt In**, adjust CPU/RAM/GPU/quiet-hours limits, and click **Start Worker**. Click **Pause Now** anytime to preempt immediately.

---

## Optional CLI / Headless Mode

Every feature also works headlessly via optional subcommands (`columbina help` lists all flags):

### 1. Run on Boot (CLI)

```bash
./columbina autostart enable     # auto-picks XDG on Linux desktops, systemd --user on headless, HKCU Run on Windows
./columbina autostart status
./columbina autostart disable
```

### 2. Start the Coordinator (Main PC)

```bash
./columbina coordinator \
  --data-dir ./data/coordinator \
  --mtls-listen 0.0.0.0:8443 \
  --admin-listen 127.0.0.1:8080 \
  --share media=/mnt/media \
  --share models=/mnt/models \
  --share data=/mnt/data \
  --share files=/mnt/files
```

Open **`http://127.0.0.1:8080`** for the embedded offline LAN dashboard (no external CDN dependencies).

### 3. Pair a Worker PC

```bash
# On the coordinator PC: generate a short-lived one-time pairing token
./columbina pair-token --label worker-01 --ttl 10

# On the worker PC: pair using the token (optional --ca-fingerprint pinning)
./columbina worker pair \
  --data-dir ./data/worker \
  --coordinator https://192.168.1.10:8443 \
  --token XXXX-XXXX-XXXX-XXXX
```

### 4. Explicitly Opt In and Run the Worker

```bash
# Linux
./columbina worker run \
  --data-dir ./data/worker \
  --opt-in \
  --cpu-cap 50 \
  --gpu-policy idle_only \
  --cache-quota-mb 10240 \
  --share media=/mnt/media \
  --share models=/mnt/models \
  --share data=/mnt/data \
  --share files=/mnt/files
```

> **Windows Session 0 Note:** Windows background services cannot read interactive desktop idle time via `GetLastInputInfo`. Using the same `columbina.exe`, run `columbina.exe worker run --require-tray` as the background service and run `columbina.exe tray` inside the interactive desktop session. They communicate locally over `\\.\pipe\columbina-worker` for idle telemetry and the one-click **Pause Now** menu.

### 5. Submit a Sandboxed CI Job

```bash
./columbina submit \
  --family ci_dev \
  --name sample-ci \
  --spec '{"repo_path":"./examples/sample-ci-repo","command":["go","test","-v","./..."]}'
```

---

## Security Model

- **Trusted LAN Only** — No public internet exposure assumed or configured by default.
- **Mutual TLS (TLS 1.3)** — Workers authenticate with per-device certificates signed by the coordinator's local ECDSA P-256 CA. Revoking a worker immediately rejects future heartbeats, polls, and active lease commits (`401 Unauthorized`).
- **CI Sandbox Isolation** — Linux CI jobs execute inside unprivileged namespaces (`unshare` + `pivot_root` with minimal read-only toolchain mounts and scrubbed environment) or rootless containers, preventing access to the owner's `$HOME`, `~/.ssh`, or `.env` files.
- **Owner-Controlled Local IPC** — Unix domain sockets (`0600`, with a deterministic hashed fallback in `os.TempDir()` when `dataDir/worker.sock` exceeds 100 bytes) and Windows Named Pipes expose instant `pause`, `resume`, `status`, and `revoke` controls.
- **Retention & Hardening** — SQLite job metadata is retained indefinitely; task logs auto-prune after 14–30 days (`--retention-days`, default `14`). Phase 5 adds `VACUUM INTO` online backup/restore and Ed25519 signed binary updates with atomic rollback.

---

## Project Layout

```text
Columbina/
├── cmd/
│   └── columbina/              # Unified single binary (coordinator, worker, tray, CLI)
├── internal/
│   ├── adapters/               # ci_dev, ai, media, data_batch, large_files
│   ├── app/                    # Desktop app controller (coordinator, worker, autostart)
│   ├── autostart/              # Windows Registry & Linux XDG / systemd user autostart
│   ├── cache/                  # Hard-quota LRU disk cache
│   ├── coordinator/            # mTLS + admin HTTP servers, sweeper, pruner
│   ├── dashboard/              # Embedded offline web UI (native <dialog> modals)
│   ├── desktop/                # Embedded desktop app GUI & window/console launcher
│   ├── idle/                   # Linux IPC/TTY & Windows GetLastInputInfo sensing
│   ├── integration/            # End-to-end acceptance test suite
│   ├── localipc/               # Unix socket & pure Win32 Named Pipe IPC
│   ├── pki/                    # Local ECDSA P-256 CA & TLS 1.3 mTLS helpers
│   ├── procgroup/              # Linux cgroups v2 & Windows Job Objects
│   ├── sandbox/                # unshare+pivot_root / containers / Windows ACLs
│   ├── scheduler/              # Fail-closed capability & consent matcher
│   ├── services/               # Optional always-on service balancing & warnings
│   ├── storage/                # share:// mapping, atomic promotion, netfs checks
│   ├── store/                  # Local SQLite store (WAL, synchronous=FULL)
│   ├── tray/                   # Windows Win32 tray & Linux CLI watcher
│   ├── types/                  # Shared JSON domain types
│   ├── updater/                # Ed25519 signed updates & atomic rollback
│   └── worker/                 # Worker lifecycle & live capability probing
├── docs/
│   ├── assets/                 # README banner & architecture/lifecycle visuals
│   ├── inventory-template.json # Phase 0 device/mount/consent inventory template
│   └── grpc-evaluation.md      # Phase 4 HTTPS+JSON vs gRPC evaluation
└── examples/
    └── sample-ci-repo/         # Self-contained deterministic Go unit-test repo
```

---

## Verification

```bash
go vet ./...
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go vet ./...
go test -v -race ./...
(cd examples/sample-ci-repo && go test -v ./...)
make build
```

All 12 unit test packages and all 7 end-to-end acceptance tests (pairing & instant revocation, fail-closed matching, hard preemption & checkpoint resume, coordinator restart & stale-lease fencing, CI secret isolation, live-service drain & single-replica warnings, and all five workload families + Phase 5 hardening) pass with `-race`. Windows binaries cross-compile and pass `go vet` cleanly; live Windows runtime testing is welcome as a community contribution.

---

## Contributing

Contributions are welcome! Please read [CONTRIBUTING.md](CONTRIBUTING.md) before opening a pull request.

## License

Licensed under the [MIT License](LICENSE).
