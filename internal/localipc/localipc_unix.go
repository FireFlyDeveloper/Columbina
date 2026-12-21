//go:build !windows

package localipc

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"columbina/internal/types"
)

func defaultOSAddress(dataDir string) string {
	candidate := filepath.Join(dataDir, "worker.sock")
	if len(candidate) <= 100 {
		return candidate
	}
	abs, err := filepath.Abs(dataDir)
	if err != nil {
		abs = dataDir
	}
	sum := sha256.Sum256([]byte(abs))
	return filepath.Join(os.TempDir(), "columbina-"+hex.EncodeToString(sum[:8])+".sock")
}

type unixServer struct {
	addr      string
	ln        net.Listener
	mu        sync.Mutex
	conns     map[net.Conn]struct{}
	closed    bool
	closeOnce sync.Once
}

func listenOS(addr string) (Server, error) {
	if err := os.MkdirAll(filepath.Dir(addr), 0o700); err != nil {
		return nil, err
	}
	_ = os.Remove(addr)
	ln, err := net.Listen("unix", addr)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(addr, 0o600); err != nil {
		_ = ln.Close()
		return nil, err
	}
	return &unixServer{addr: addr, ln: ln, conns: make(map[net.Conn]struct{})}, nil
}

func (s *unixServer) Addr() string { return s.addr }

func (s *unixServer) Serve(ctx context.Context, handler Handler) error {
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
		conn, err := s.ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return nil
			}
			return err
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return nil
		}
		s.conns[conn] = struct{}{}
		connWG.Add(1)
		s.mu.Unlock()
		go func(c net.Conn) {
			defer func() {
				s.mu.Lock()
				delete(s.conns, c)
				s.mu.Unlock()
				_ = c.Close()
				connWG.Done()
			}()
			_ = c.SetDeadline(time.Now().Add(5 * time.Second))
			handleConn(c, handler)
		}(conn)
	}
}

func (s *unixServer) Close() error {
	var err error
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		active := make([]net.Conn, 0, len(s.conns))
		for c := range s.conns {
			active = append(active, c)
		}
		s.mu.Unlock()

		err = s.ln.Close()
		_ = os.Remove(s.addr)
		// Unblock idle connections waiting to read a request without cutting off in-flight responses.
		now := time.Now()
		for _, c := range active {
			_ = c.SetReadDeadline(now)
		}
	})
	return err
}

func sendOS(ctx context.Context, addr string, req types.LocalIPCRequest) (types.LocalIPCResponse, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", addr)
	if err != nil {
		return types.LocalIPCResponse{}, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if err := json.NewEncoder(conn).Encode(req); err != nil {
		return types.LocalIPCResponse{}, err
	}
	var resp types.LocalIPCResponse
	if err := json.NewDecoder(conn).Decode(&resp); err != nil {
		return types.LocalIPCResponse{}, err
	}
	return resp, nil
}
