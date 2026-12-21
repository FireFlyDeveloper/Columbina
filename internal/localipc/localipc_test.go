package localipc

import (
	"context"
	"net"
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

func TestServeWaitsForAcceptedHandlersAndClosesIdleConnections(t *testing.T) {
	addr := DefaultAddress(t.TempDir())
	srv, err := Listen(addr)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())

	handlerEntered := make(chan struct{}, 1)
	releaseHandler := make(chan struct{})
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = srv.Serve(ctx, func(req types.LocalIPCRequest) types.LocalIPCResponse {
			select {
			case handlerEntered <- struct{}{}:
			default:
			}
			<-releaseHandler
			return types.LocalIPCResponse{OK: true, Message: "completed-after-cancel"}
		})
	}()

	// Open an idle connection that never sends a request; it must not block Serve shutdown.
	idleConn, err := net.DialTimeout("unix", addr, time.Second)
	if err != nil {
		t.Skipf("unix dial unavailable: %v", err)
	}
	defer idleConn.Close()

	respCh := make(chan struct {
		resp types.LocalIPCResponse
		err  error
	}, 1)
	go func() {
		r, e := Send(context.Background(), addr, types.LocalIPCRequest{Action: "status"})
		respCh <- struct {
			resp types.LocalIPCResponse
			err  error
		}{resp: r, err: e}
	}()

	select {
	case <-handlerEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for handler to start")
	}

	// Cancel context while handler is in-flight; Serve must wait for handler to return.
	cancel()
	select {
	case <-serveDone:
		t.Fatal("Serve returned while an accepted handler was still running")
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseHandler)
	select {
	case res := <-respCh:
		if res.err != nil || !res.resp.OK || res.resp.Message != "completed-after-cancel" {
			t.Fatalf("expected handler response completed cleanly, got %+v err=%v", res.resp, res.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for client response")
	}
	select {
	case <-serveDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not exit after handler finished and idle connection unblocked")
	}
}
