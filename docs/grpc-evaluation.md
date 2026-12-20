# Phase 4 Evaluation: HTTPS + JSON (mTLS) vs gRPC Bidirectional Streaming

## Context

In v1 (Phases 1–3), Columbina uses **HTTPS + JSON over TLS 1.3 with mutual TLS (mTLS)** for all worker-to-coordinator control-plane traffic:

- Pairing (`GET /api/v1/ca.crt`, `POST /api/v1/pair`)
- Worker telemetry & idle state (`POST /api/v1/worker/heartbeat`)
- Job leasing (`POST /api/v1/worker/poll`)
- Lease heartbeats, checkpoints, yield, fail, and atomic completion
- Small CI artifact upload/download (bounded HTTP endpoints)

In Phase 4 (Optional Always-On Service Balancing), the proposal calls for evaluating optional **gRPC bidirectional streaming** as a transport upgrade if high-frequency heartbeats or live service routing require lower overhead or push-based preemption.

## Comparison

| Dimension | HTTPS + JSON (mTLS) — v1 Default | gRPC Bidirectional Streaming — Phase 4+ Option |
| --- | --- | --- |
| Debuggability & Inspection | Trivial with `curl`, browser tools, and plain logs | Requires `grpcurl` + protobuf reflection/schemas |
| Static Binary Dependencies | Pure Go stdlib (`net/http`, `crypto/tls`) | Adds `google.golang.org/grpc`, `protobuf`, `x/net/http2` |
| Heartbeat Overhead (10–50 LAN workers, 3s interval) | Negligible (~3–16 req/s, TLS session reuse, keep-alive) | Slightly lower framing overhead on 100+ workers |
| Preemption Signal Latency | Up to 1 heartbeat interval (~250ms–3s) via lease heartbeat response or immediate local IPC | Sub-10ms server-initiated push over persistent stream |
| Live Service Routing | HTTP reverse proxy to healthy opted-in worker endpoints | Useful primarily for gRPC-native backends or multiplexed tunnels |
| NAT / Firewall Traversal | Standard single TCP port over LAN | Same single TCP port (HTTP/2), though middleboxes sometimes buffer |

## Transport Abstraction Boundary

Columbina isolates control-plane transport behind cohesive coordinator endpoints and worker client methods:

- `internal/coordinator/server.go` separates route handlers from `internal/store`, `internal/scheduler`, and `internal/services`.
- `internal/worker/agent.go` isolates HTTP/mTLS control calls (`heartbeat`, `poll`, `leaseHeartbeat`, `completeLease`, `yieldLease`, `failLease`) from idle detection, sandboxing, process-group preemption, and workload adapters.

Because both sides operate purely on typed Go structs in `internal/types`, introducing a `proto` service with `rpc ControlStream(stream WorkerFrame) returns (stream CoordinatorFrame)` in a future release requires no changes to SQLite schemas, lease fencing, workload adapters, or owner-first preemption logic.

## Recommendation

Keep **HTTPS + JSON (mTLS)** as the default v1 transport through Phases 1–5 for LAN pools up to ~50 workers: it minimizes dependencies, preserves zero-CGo static builds, keeps security auditing straightforward, and already meets preemption SLAs via local IPC + short lease heartbeat intervals. Revisit gRPC bidirectional streaming only if fleet size exceeds ~100 workers, sub-second coordinator-initiated preemption is required without local activity triggers, or multiplexed tunnels replace direct LAN HTTP routing for live services.
