# Architecture & Workloads

Columbina pairs a **main-PC coordinator** with **opt-in worker agents** across a trusted local network (LAN). Every role runs out of the same single static binary (`columbina` / `columbina.exe`).

![Columbina Architecture](assets/architecture.jpg)

## Roles

| Role | Subcommand | Responsibility |
| --- | --- | --- |
| **Desktop App** | `columbina` (default) | Built-in offline GUI managing Coordinator, Worker, Run on Boot, and System Tray |
| **Coordinator** | `columbina coordinator` | Local ECDSA P-256 CA, TLS 1.3 mTLS control plane, local-only SQLite queue, lease sweeper, log pruner, backup/restore, and embedded dashboard |
| **Worker Agent** | `columbina worker` | Opt-in job runner with live capability probing, LRU model cache, OS sandboxing, process-group caps, and local IPC control |
| **Tray / Companion** | `columbina tray` | Windows interactive user-session helper (`GetLastInputInfo` → Named Pipe `\\.\pipe\columbina-worker` + **Pause Now** menu) & Linux Unix-socket monitor |

> **Why Windows uses a Session 0 / tray split:** Windows background services running in Session 0 cannot read interactive keyboard/mouse idle time via `GetLastInputInfo`. The desktop app handles this automatically by running the tray helper in your interactive desktop session and communicating over a local Named Pipe.

---

## Fault-Tolerant Execution & Preemption

![Fault-Tolerant Execution and Preemption](assets/lifecycle-preemption.jpg)

1. **Monotonic Lease Fencing** — Each claimed job receives a time-limited, monotonically increasing `lease_id`. Outputs are written only to `.staging/<job_id>_<lease_id>/`.
2. **Owner-First Hard Preemption** — On keyboard/mouse activity or **Pause Now**, workers stop accepting new jobs, signal cooperative yield (saving checkpoints when supported), and drain live services. If a process tree (such as a GPU inference or transcode child holding VRAM) ignores `SIGTERM` past the grace window, the OS adapter enforces hard termination via **cgroups v2** (`cgroup.kill`) on Linux and **Windows Job Objects** (`TerminateJobObject`) on Windows.
3. **SHA-256 Verification & Atomic Promotion** — The coordinator validates the active lease and SHA-256 manifest before atomically promoting artifacts. Expired or waking workers attempting to commit a stale lease are rejected with `409 Conflict`, and stale staging directories are garbage-collected automatically.

---

## Workload Families

| Family | Example Work | Isolation & Data Path |
| --- | --- | --- |
| `ci_dev` | Unit tests, builds, linting, packaging | Mandatory strict sandbox (Linux `unshare` + `pivot_root` / rootless Podman/Docker; Windows WSL2 / Docker / low-privilege ACL user); small artifacts via coordinator HTTP (50 MB cap) |
| `ai` | Batch inference, embeddings, evaluations | GPU/VRAM matching, `idle_only` GPU policy by default, local LRU model cache with hard disk quota, chunked checkpoint/resume |
| `media` | Transcoding, rendering, integrity checks | Codec checks (`ffmpeg`), chunked progress, SHA-256 output verification, direct `share://` SMB/NAS storage |
| `data_batch` | Word indexing, CSV summaries, simulations | Explicit inputs/outputs, deterministic repeat-safe execution, lease-fenced output promotion |
| `large_files` | Checksums, `tar.gz` archival, gzip compression | Strict data locality (rejects non-`share://` paths), optional LAN bandwidth limiting |

### Optional Always-On Service Balancing

Live service mode is **disabled by default**. When a worker owner explicitly enables a named HTTP service, the coordinator performs active `/healthz` checks, respects drain windows on owner return, and emits explicit **single-replica outage warnings** in logs, API responses, and the UI whenever fewer than two healthy replicas exist.

---

## Repository Layout

```text
Columbina/
├── cmd/columbina/              # Unified single binary (GUI, coordinator, worker, tray, CLI)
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
├── docs/                       # Documentation, visual assets, and templates
└── examples/sample-ci-repo/    # Self-contained deterministic Go unit-test repo
```
