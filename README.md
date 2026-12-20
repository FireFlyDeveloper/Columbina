# Columbina

**A LAN-First Pool of Consent-Based Compute**

> Move suitable work to idle PCs—without taking control away from the people using them.

Columbina is a single-codebase Go implementation (`CGO_ENABLED=0`, static binaries for **Linux** and **Windows**) of the Revision 2 Architecture & Implementation Proposal. It pairs a main-PC coordinator (with a strictly local SQLite database and embedded offline web dashboard) with opt-in worker agents across a trusted local network.

## Core Design Principles

- **Explicit owner consent**: Workers join only via short-lived, one-time pairing tokens signed by the coordinator's local ECDSA P-256 CA; all subsequent control-plane traffic uses **TLS 1.3 mutual TLS (mTLS)**. Opt-in, GPU compute, and live services default to off/conservative settings.
- **Local owner activity always wins**: Interactive activity or clicking **Pause Now** stops new work immediately, requests cooperative yield/checkpointing, drains live services, and enforces hard process-group termination (**cgroups v2** `cgroup.kill` on Linux, **Windows Job Objects** `TerminateJobObject` on Windows) after a bounded grace window.
- **Fail-closed capability matching**: Jobs declare OS, arch, CPU/RAM/disk, GPU/VRAM, runtime, codec, logical storage mount, and sandbox requirements. Missing prerequisites or unmapped mounts prevent assignment.
- **Lease fencing & atomic promotion**: Every lease carries a monotonic `lease_id` fencing token. Outputs write to `.staging/<job_id>_<lease_id>/`, and the coordinator verifies the active lease and SHA-256 manifest before atomic promotion. Stale staging directories are garbage-collected automatically.
- **Split data paths**: Small CI logs/artifacts travel via bounded coordinator HTTPS endpoints (50 MB cap). Media, AI models, Data/batch, and Large Files operate directly on pre-mounted shared storage (`share://<mount>/...` mapped per OS) plus worker-local LRU model caching under hard disk quotas.
- **Zero CGo, strictly local SQLite**: Uses `modernc.org/sqlite` with WAL and `synchronous=FULL` strictly local to the coordinator host (refuses NFS/CIFS/SMB/UNC paths by default).

## Project Layout

| Path | Description |
| --- | --- |
| `cmd/columbina-coordinator` | Main-PC coordinator (mTLS control plane, local admin/dashboard, SQLite store, lease sweeper, log pruner, backup/restore) |
| `cmd/columbina-worker` | Opt-in worker agent (`pair`, `run`, `capabilities`, `revoke`) |
| `cmd/columbina-tray` | Windows user-session tray helper (`GetLastInputInfo` over named pipe) & Linux local IPC control/status helper |
| `cmd/columbina` | Operator CLI (`pair-token`, `workers`, `revoke`, `submit`, `jobs`, `services`, `audit`, `backup`, `restore`, `inventory-validate`, `update-*`) |
| `internal/adapters` | All five workload adapters: `ci_dev`, `ai`, `media`, `data_batch`, `large_files` |
| `internal/sandbox` | Strict Linux namespace (`unshare` + `pivot_root`) / rootless container & Windows WSL2/Docker/low-privilege user sandboxing |
| `internal/procgroup` | Linux cgroups v2 (`UseCgroupFD` + `cgroup.kill`) & Windows Job Objects (`TerminateJobObject`, CPU/RAM caps) |
| `internal/idle` | Linux IPC/TTY & Windows `GetLastInputInfo` interactive idle detection + overnight quiet hours |
| `internal/localipc` | Unix domain socket (Linux, `0600`) & pure Win32 Named Pipe (`\\.\pipe\columbina-worker`) |
| `internal/services` | Optional always-on service balancing with health checks, drain windows, and explicit single-replica outage warnings |
| `internal/dashboard` | Embedded offline-ready LAN web UI served by the coordinator (native `<dialog>` modals) |
| `internal/updater` | Phase 5 Ed25519 signed binary updates, verification, atomic swap, and rollback |
| `docs/inventory-template.json` | Phase 0 device, LAN, shared-storage, and consent inventory template |
| `docs/grpc-evaluation.md` | Phase 4 evaluation of HTTPS+JSON (mTLS) vs optional gRPC bidirectional streaming |
| `examples/sample-ci-repo` | Phase 1 self-contained deterministic Go unit-test repo (zero secrets) |

## Quickstart

### Build Static Binaries (Linux & Windows)

```bash
make build
```

Outputs are written to `bin/linux/` and `bin/windows/*.exe`.

### Run Coordinator

```bash
./bin/linux/columbina-coordinator \
  --data-dir ./data/coordinator \
  --mtls-listen 0.0.0.0:8443 \
  --admin-listen 127.0.0.1:8080 \
  --share media=/mnt/media \
  --share models=/mnt/models \
  --share data=/mnt/data \
  --share files=/mnt/files
```

Open `http://127.0.0.1:8080` for the embedded dashboard.

### Pair & Run a Worker

```bash
# 1. Generate a one-time pairing token on the coordinator
./bin/linux/columbina pair-token --label worker-01 --ttl 10

# 2. Pair the worker using the token
./bin/linux/columbina-worker pair \
  --data-dir ./data/worker \
  --coordinator https://127.0.0.1:8443 \
  --token XXXX-XXXX-XXXX-XXXX

# 3. Explicitly opt in and start the worker
./bin/linux/columbina-worker run \
  --data-dir ./data/worker \
  --opt-in \
  --assume-idle \
  --cpu-cap 50 \
  --gpu-policy idle_only \
  --share media=/mnt/media \
  --share models=/mnt/models \
  --share data=/mnt/data \
  --share files=/mnt/files
```

On Windows, run `columbina-worker.exe run --require-tray` as a background service and run `columbina-tray.exe` inside the interactive desktop session so `GetLastInputInfo` telemetry and the **Pause Now** tray menu communicate over `\\.\pipe\columbina-worker`.

### Submit a Sandboxed CI Job

```bash
./bin/linux/columbina submit \
  --family ci_dev \
  --name sample-ci \
  --spec '{"repo_path":"./examples/sample-ci-repo","command":["go","test","-v","./..."]}'
```

### Verification

```bash
go vet ./...
go test -v -race ./...
make build
```

## Retention & Defaults

- **SQLite job metadata**: retained indefinitely.
- **Task logs**: auto-pruned after 14–30 days (`--retention-days`, default `14`).
- **Worker local model cache**: bounded by `--cache-quota-mb` with LRU eviction.
- **GPU policy**: `idle_only` by default.
- **Live services**: disabled by default; when enabled with a single healthy replica, coordinator logs, API responses, and the dashboard emit an explicit outage warning.
