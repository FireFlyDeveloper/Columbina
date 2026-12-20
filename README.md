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
  <a href="https://github.com/FireFlyDeveloper/Columbina/releases/latest"><strong>Download</strong></a> •
  <a href="docs/getting-started.md"><strong>Getting Started</strong></a> •
  <a href="docs/README.md"><strong>Documentation</strong></a> •
  <a href="CONTRIBUTING.md"><strong>Contributing</strong></a>
</p>

---

Most distributed compute tools assume dedicated servers and always-on uptime. **Columbina** is built for *real desks, home labs, and shared studio PCs*: a **single ~12 MB static app** for **Windows** and **Linux** with a built-in Desktop GUI, native **Run on Boot**, and zero terminal required.

## Highlights

- **Single Binary, Zero Setup** — Download one executable (`columbina` / `columbina.exe`) and open it. No installers, no runtime dependencies, no terminal window.
- **Consent-First by Default** — Devices pair with short-lived one-time tokens over **TLS 1.3 mutual TLS (mTLS)**. Opt-in, active-use GPU compute, and live services all start off.
- **Your PC Always Comes First** — The instant someone touches the keyboard/mouse or clicks **Pause Now**, work yields cooperatively, checkpoints when supported, and unresponsive child trees are hard-killed (`cgroups v2` on Linux, **Job Objects** on Windows).
- **Runs Five Workload Families** — Sandboxed CI/dev builds, AI batch inference (with local LRU model caching), media processing, deterministic data/batch jobs, and large-file operations directly on SMB/NAS shared storage.
- **Private & Local-Only** — Designed strictly for trusted LANs with a local-only SQLite database, CI secret isolation, and an offline embedded web dashboard.

<p align="center">
  <img src="docs/assets/architecture.jpg" alt="Columbina Architecture Diagram" width="100%">
</p>

## Download

Get the latest prebuilt binary from [**GitHub Releases**](https://github.com/FireFlyDeveloper/Columbina/releases/latest):

| Platform | Binary |
| --- | --- |
| **Windows (`amd64` / `arm64`)** | [`columbina-windows-amd64.exe`](https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-windows-amd64.exe) · [`arm64`](https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-windows-arm64.exe) |
| **Linux (`amd64` / `arm64`)** | [`columbina-linux-amd64`](https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-linux-amd64) · [`arm64`](https://github.com/FireFlyDeveloper/Columbina/releases/latest/download/columbina-linux-arm64) |

Simply launch the app to open the GUI, or follow [**Getting Started**](docs/getting-started.md) to enable **Run on Boot** and pair your first worker PC.

## Documentation

Everything else lives cleanly in [**`docs/`**](docs/README.md):

- [**Getting Started**](docs/getting-started.md) — Install, Desktop GUI walkthrough, Run on Boot, and pairing your first worker
- [**Architecture & Workloads**](docs/architecture.md) — Topology, lease-fenced execution & preemption, workload families, and repo layout
- [**Security Model**](docs/security.md) — mTLS trust boundary, sandboxing, fail-closed matching, and retention defaults
- [**CLI Reference (Optional)**](docs/cli-reference.md) — Headless server flags, scripting, backups, and Ed25519 signed updates

## Contributing & License

Contributions are welcome — see [CONTRIBUTING.md](CONTRIBUTING.md).
Licensed under the [MIT License](LICENSE).
