package localipc

import (
	"context"
	"testing"
	"time"

	"columbina/internal/types"
)

func TestLocalIPCRoundTrip(t *testing.T) {
	addr := DefaultAddress(t.TempDir())
	srv, err := Listen(addr)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	paused := false
	go func() {
		_ = srv.Serve(ctx, func(req types.LocalIPCRequest) types.LocalIPCResponse {
			switch req.Action {
			case "pause":
				paused = true
				return types.LocalIPCResponse{OK: true, Paused: true, Message: "paused"}
			case "resume":
				paused = false
				return types.LocalIPCResponse{OK: true, Paused: false, Message: "resumed"}
			default:
				return types.LocalIPCResponse{OK: true, Paused: paused, Status: types.WorkerIdle}
			}
		})
	}()
	time.Sleep(30 * time.Millisecond)

	resp, err := Send(ctx, addr, types.LocalIPCRequest{Action: "pause"})
	if err != nil || !resp.OK || !resp.Paused {
		t.Fatalf("pause resp=%+v err=%v", resp, err)
	}
	resp, err = Send(ctx, addr, types.LocalIPCRequest{Action: "status"})
	if err != nil || !resp.Paused {
		t.Fatalf("status resp=%+v err=%v", resp, err)
	}
	resp, err = Send(ctx, addr, types.LocalIPCRequest{Action: "resume"})
	if err != nil || resp.Paused {
		t.Fatalf("resume resp=%+v err=%v", resp, err)
	}
}
