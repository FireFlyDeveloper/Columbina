//go:build windows

package localipc

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"golang.org/x/sys/windows"

	"columbina/internal/types"
)

const defaultPipeName = `\\.\pipe\columbina-worker`

const (
	pipeAccessDuplex       = 0x00000003
	pipeTypeMessage        = 0x00000004
	pipeReadModeMessage    = 0x00000002
	pipeWait               = 0x00000000
	pipeUnlimitedInstances = 255
	pipeBufSize            = 65536
)

func defaultOSAddress(_ string) string {
	return defaultPipeName
}

type pipeServer struct {
	addr   string
	mu     sync.Mutex
	closed bool
}

func listenOS(addr string) (Server, error) {
	if addr == "" {
		addr = defaultPipeName
	}
	return &pipeServer{addr: addr}, nil
}

func (s *pipeServer) Addr() string { return s.addr }

func (s *pipeServer) Serve(ctx context.Context, handler Handler) error {
	namePtr, err := windows.UTF16PtrFromString(s.addr)
	if err != nil {
		return err
	}
	var connWG sync.WaitGroup
	defer connWG.Wait()

	ctxDone := make(chan struct{})
	defer close(ctxDone)
	go func() {
		select {
		case <-ctx.Done():
			_ = s.Close()
		case <-ctxDone:
		}
	}()
	for {
		s.mu.Lock()
		closed := s.closed
		s.mu.Unlock()
		if closed || ctx.Err() != nil {
			return nil
		}

		pipeHandle, err := windows.CreateNamedPipe(
			namePtr,
			pipeAccessDuplex,
			pipeTypeMessage|pipeReadModeMessage|pipeWait,
			pipeUnlimitedInstances,
			pipeBufSize,
			pipeBufSize,
			0,
			nil,
		)
		if err != nil {
			return err
		}
		err = windows.ConnectNamedPipe(pipeHandle, nil)
		if err != nil && !errors.Is(err, windows.ERROR_PIPE_CONNECTED) {
			_ = windows.CloseHandle(pipeHandle)
			if ctx.Err() != nil {
				return nil
			}
			continue
		}
		s.mu.Lock()
		if s.closed || ctx.Err() != nil {
			s.mu.Unlock()
			_ = windows.DisconnectNamedPipe(pipeHandle)
			_ = windows.CloseHandle(pipeHandle)
			return nil
		}
		connWG.Add(1)
		s.mu.Unlock()
		go func(h windows.Handle) {
			defer func() {
				_ = windows.FlushFileBuffers(h)
				_ = windows.DisconnectNamedPipe(h)
				_ = windows.CloseHandle(h)
				connWG.Done()
			}()
			rw := &pipeReadWriter{h: h}
			handleConn(rw, handler)
		}(pipeHandle)
	}
}

func (s *pipeServer) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	// Unblock any pending ConnectNamedPipe by briefly connecting to the pipe.
	_, _ = sendOS(context.Background(), s.addr, types.LocalIPCRequest{Action: "status"})
	return nil
}

type pipeReadWriter struct {
	h windows.Handle
}

func (p *pipeReadWriter) Read(b []byte) (int, error) {
	var n uint32
	err := windows.ReadFile(p.h, b, &n, nil)
	return int(n), err
}

func (p *pipeReadWriter) Write(b []byte) (int, error) {
	var n uint32
	err := windows.WriteFile(p.h, b, &n, nil)
	return int(n), err
}

func sendOS(_ context.Context, addr string, req types.LocalIPCRequest) (types.LocalIPCResponse, error) {
	if addr == "" {
		addr = defaultPipeName
	}
	namePtr, err := windows.UTF16PtrFromString(addr)
	if err != nil {
		return types.LocalIPCResponse{}, err
	}
	var h windows.Handle
	deadline := time.Now().Add(2 * time.Second)
	for {
		h, err = windows.CreateFile(
			namePtr,
			windows.GENERIC_READ|windows.GENERIC_WRITE,
			0,
			nil,
			windows.OPEN_EXISTING,
			0,
			0,
		)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			return types.LocalIPCResponse{}, err
		}
		time.Sleep(50 * time.Millisecond)
	}
	defer windows.CloseHandle(h)
	rw := &pipeReadWriter{h: h}
	if err := json.NewEncoder(rw).Encode(req); err != nil {
		return types.LocalIPCResponse{}, err
	}
	var resp types.LocalIPCResponse
	if err := json.NewDecoder(rw).Decode(&resp); err != nil {
		return types.LocalIPCResponse{}, err
	}
	return resp, nil
}
