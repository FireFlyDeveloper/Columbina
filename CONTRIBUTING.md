# Contributing to Columbina

Thank you for helping improve **Columbina**.

## Principles to Keep in Mind

1. **Consent & Owner First**: Never weaken default opt-in settings (`opted_in=false`), `gpu_policy=idle_only`, live-service default-off behavior, or immediate preemption on local owner activity / **Pause Now**.
2. **LAN-First Security**: All worker control-plane traffic must stay behind TLS 1.3 mutual TLS (mTLS) with local CA pairing. Do not introduce public exposure defaults, unauthenticated control routes, or arbitrary remote command execution.
3. **Zero-CGo Portability**: Keep the codebase pure Go (`CGO_ENABLED=0`) building cleanly for both `linux/amd64` and `windows/amd64`.
4. **Fail-Closed Matching**: Missing runtimes, codecs, GPUs/VRAM, sandboxes, or unmapped `share://` mounts must reject assignment rather than falling back silently.

## Local Development

```bash
# Vet both Linux and Windows targets
go vet ./...
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go vet ./...

# Run unit + end-to-end integration tests with the race detector
go test -v -race ./...
(cd examples/sample-ci-repo && go test -v ./...)

# Build all static Linux and Windows binaries
make build
```

## Pull Request Checklist

- Include targeted unit or integration tests for behavioral changes.
- Keep `go vet` clean on both Linux and Windows (`GOOS=windows GOARCH=amd64`).
- Ensure `go test -race ./...` passes with zero race warnings.
- Update [README.md](README.md) or docs in `docs/` if CLI flags, API contracts, or architecture boundaries change.
