# Columbina Documentation

Welcome to the **Columbina** documentation. Pick a guide below:

| Guide | What it covers |
| --- | --- |
| [**Getting Started**](getting-started.md) | Downloading the single binary, launching the Desktop GUI (no terminal), **Run on Boot**, and pairing your first worker |
| [**Landing Page (`docs/site/`)**](site/index.html) | Static 9-section open-source showcase page (ready for GitHub Pages) built from the Columbina Brand Kit |
| [**Architecture & Workloads**](architecture.md) | LAN topology, lease-fenced job lifecycle, owner-first preemption, all five workload families, live service balancing, and repo layout |
| [**Security Model**](security.md) | mTLS trust boundary, one-time pairing & instant revocation, CI sandboxing, local-only SQLite, and retention defaults |
| [**CLI Reference (Optional)**](cli-reference.md) | Headless server flags, `coordinator`, `worker`, `tray`, `autostart`, job submission, backups, and signed updates |

### Specifications & Templates

- [**Phase 0 Inventory Template**](inventory-template.json) — Device matrix, LAN topology, shared storage mounts, and consent policy template
- [**Phase 4 gRPC Evaluation**](grpc-evaluation.md) — Architectural evaluation of HTTPS + JSON (mTLS) vs optional gRPC bidirectional streaming
