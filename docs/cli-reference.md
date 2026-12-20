# CLI Reference (Optional)

All Columbina features work in the Desktop GUI with no terminal required. The CLI subcommands below are optional for headless servers, scripting, and automation.

Run `columbina help` to display the full built-in command list. On Windows, running `columbina.exe <command>` from an existing PowerShell/CMD terminal automatically attaches to that terminal without spawning a new window.

---

## Desktop App & Run on Boot

```bash
columbina                                  # Opens Desktop GUI (same as 'columbina app')
columbina app --listen 127.0.0.1:8090 --minimized --no-browser
columbina autostart enable                 # Auto-selects XDG / systemd (Linux) or HKCU Run (Windows)
columbina autostart enable --method systemd
columbina autostart status
columbina autostart disable
columbina version                          # Print embedded version and OS/arch
```

## Headless Coordinator

```bash
columbina coordinator \
  --data-dir ./data/coordinator \
  --mtls-listen 0.0.0.0:8443 \
  --admin-listen 127.0.0.1:8080 \
  --retention-days 14 \
  --share media=/mnt/media \
  --share models=/mnt/models \
  --share data=/mnt/data \
  --share files=/mnt/files
```

Backup and restore:

```bash
columbina coordinator backup --data-dir ./data/coordinator --dest ./backup.db
columbina coordinator restore --backup ./backup.db --dest ./data/coordinator/columbina.db
```

## Headless Worker

```bash
# 1. Pair using a one-time token (optional --ca-fingerprint pinning)
columbina worker pair \
  --data-dir ./data/worker \
  --coordinator https://192.168.1.10:8443 \
  --token XXXX-XXXX-XXXX-XXXX

# 2. Explicitly opt in and start
columbina worker run \
  --data-dir ./data/worker \
  --opt-in \
  --cpu-cap 50 \
  --gpu-policy idle_only \
  --cache-quota-mb 10240 \
  --share media=/mnt/media \
  --share models=/mnt/models \
  --share data=/mnt/data \
  --share files=/mnt/files

# Other worker commands
columbina worker capabilities --data-dir ./data/worker
columbina worker revoke --data-dir ./data/worker
```

## Tray / Companion Helper

```bash
columbina tray --data-dir ./data/worker --action watch    # watch | status | pause | resume | revoke
```

## Operator Commands

```bash
columbina status [--admin http://127.0.0.1:8080]
columbina pair-token --label worker-01 --ttl 10
columbina workers
columbina revoke --id WORKER_ID --reason "decommissioned"
columbina submit --family ci_dev --name sample-ci --spec '{"repo_path":"./examples/sample-ci-repo","command":["go","test","-v","./..."]}'
columbina jobs
columbina job --id JOB_ID
columbina cancel --id JOB_ID
columbina services
columbina audit
columbina backup --dest ./backup.db
columbina restore --backup ./backup.db --dest ./data/coordinator/columbina.db
columbina inventory-validate --file ./docs/inventory-template.json
```

## Signed Binary Updates (Ed25519)

```bash
columbina update-keygen --pub update.pub --priv update.priv
columbina update-sign --binary columbina-new --version v0.4.0 --os linux --arch amd64 --priv update.priv --out manifest.json
columbina update-verify --binary columbina-new --manifest manifest.json --pub update.pub
columbina update-apply --target ./columbina --binary columbina-new --manifest manifest.json --pub update.pub
columbina update-rollback --target ./columbina
```

---

## Development & Verification

```bash
go vet ./...
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go vet ./...
go test -v -race ./...
(cd examples/sample-ci-repo && go test -v ./...)
make build
```
