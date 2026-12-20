package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"columbina/internal/localipc"
	"columbina/internal/tray"
)

func main() {
	dataDir := flag.String("data-dir", "./data/worker", "worker data directory (used for default Unix socket path on Linux)")
	ipcAddr := flag.String("ipc-addr", "", "local IPC socket (Linux) or named pipe (Windows)")
	action := flag.String("action", "watch", "action: watch/run, status, pause, resume, revoke")
	flag.Parse()

	addr := *ipcAddr
	if addr == "" {
		addr = localipc.DefaultAddress(*dataDir)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if err := tray.Run(ctx, tray.Options{IPCAddr: addr, Action: *action}); err != nil {
		log.Fatalf("columbina-tray: %v", err)
	}
}
