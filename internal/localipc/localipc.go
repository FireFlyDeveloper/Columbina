package localipc

import (
	"context"
	"encoding/json"
	"io"

	"columbina/internal/types"
)

// Handler processes one local IPC request from the tray helper or local owner CLI.
type Handler func(req types.LocalIPCRequest) types.LocalIPCResponse

// Server exposes a local-only IPC endpoint (Unix domain socket on Linux, Named Pipe on Windows).
type Server interface {
	Addr() string
	Serve(ctx context.Context, handler Handler) error
	Close() error
}

// DefaultAddress returns the platform-default local IPC endpoint address.
func DefaultAddress(dataDir string) string {
	return defaultOSAddress(dataDir)
}

// Listen starts a local IPC listener at addr.
func Listen(addr string) (Server, error) {
	return listenOS(addr)
}

// Send dispatches a single request over the local IPC endpoint and returns the parsed response.
func Send(ctx context.Context, addr string, req types.LocalIPCRequest) (types.LocalIPCResponse, error) {
	return sendOS(ctx, addr, req)
}

func handleConn(rw io.ReadWriter, handler Handler) {
	dec := json.NewDecoder(rw)
	enc := json.NewEncoder(rw)
	var req types.LocalIPCRequest
	if err := dec.Decode(&req); err != nil {
		_ = enc.Encode(types.LocalIPCResponse{OK: false, Error: "invalid request: " + err.Error()})
		return
	}
	resp := handler(req)
	_ = enc.Encode(resp)
}
