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
	addr string
	ln   net.Listener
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
	return &unixServer{addr: addr, ln: ln}, nil
}

func (s *unixServer) Addr() string { return s.addr }

func (s *unixServer) Serve(ctx context.Context, handler Handler) error {
	go func() {
		<-ctx.Done()
		_ = s.Close()
	}()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return nil
			}
			return err
		}
		go func(c net.Conn) {
			defer c.Close()
			_ = c.SetDeadline(time.Now().Add(5 * time.Second))
			handleConn(c, handler)
		}(conn)
	}
}

func (s *unixServer) Close() error {
	err := s.ln.Close()
	_ = os.Remove(s.addr)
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
