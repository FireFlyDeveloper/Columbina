# Security Model

Columbina is designed for **trusted local networks (LAN)** with explicit local owner control at every layer.

---

## Trust Boundary

- **No Public Exposure** — Columbina does not assume, configure, or authorize public internet exposure. Admin and Desktop GUI listeners bind to `127.0.0.1` by default.
- **No Implicit LAN Trust** — Being on the same subnet does not grant access. Every worker must be paired using a short-lived, one-time pairing token generated on the coordinator.

## Pairing & Mutual TLS (mTLS)

- On initialization, the coordinator creates a local **ECDSA P-256 Certificate Authority (CA)** (`ca.crt` / `ca.key`, mode `0600`).
- During pairing, the worker fetches `ca.crt`, verifies its SHA-256 fingerprint when pinned (`--ca-fingerprint`), pins its TLS client strictly to that CA, and only then submits the one-time token and CSR.
- All subsequent control-plane traffic uses **TLS 1.3 mTLS**.
- Revoking a worker (from the dashboard, Desktop App, CLI, or the worker's own tray/IPC) **immediately** invalidates its certificate, cancels active leases, marks live services unhealthy, and returns `401 Unauthorized` on every subsequent request.

## Workload Isolation & CI Sandboxing

Resource limits alone do not stop untrusted build scripts from reading owner credentials. Columbina enforces strict per-OS isolation for `ci_dev` workloads:

- **Linux**: Unprivileged namespaces (`unshare` + `pivot_root` with minimal read-only toolchain mounts, read-write `/workspace` and `/staging` only, and scrubbed environment variables) or rootless containers (Podman/Docker). Host `$HOME`, `~/.ssh`, and `.env` files are absent inside the sandbox.
- **Windows**: WSL2/Docker containers when available, or a dedicated low-privilege local OS user account with NTFS ACLs restricted exclusively to the worker's scratch directories.

## Conservative Defaults & Fail-Closed Matching

- `opted_in`: **off** until the device owner explicitly enables it.
- `gpu_policy`: **`idle_only`** by default (prevents desktop stutter or VRAM contention while the owner is active).
- Live services: **disabled by default**; single-replica outage warnings are surfaced explicitly.
- Missing OS/arch, CPU/RAM/disk, GPU/VRAM, runtime, codec, sandbox backend, or unmapped `share://` storage mount **rejects dispatch** rather than falling back silently.

## Local State, Hardening & Retention

- **SQLite Locality Guard** — The coordinator uses `modernc.org/sqlite` with `WAL`, `foreign_keys=ON`, and `synchronous=FULL` strictly on local disk and **refuses to open SQLite on network filesystems** (NFS/CIFS/SMB/UNC) unless explicitly overridden.
- **Retention Policy** — Job metadata is retained indefinitely; task logs auto-prune after 14–30 days (`--retention-days`, default `14`); worker local model caches are bounded by hard disk quotas with LRU eviction.
- **Signed Updates & Backups** — Includes `VACUUM INTO` online SQLite backup/restore with `PRAGMA integrity_check`, and Ed25519 signed binary updates with atomic swap and rollback (`columbina update-*`).
- **Local IPC** — Linux Unix domain sockets use mode `0600` (with a deterministic hashed fallback under `os.TempDir()` when the path exceeds 100 bytes for the 108-byte `AF_UNIX` limit). Windows uses a local Named Pipe (`\\.\pipe\columbina-worker`).
