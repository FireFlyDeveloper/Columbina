//go:build !windows

package tray

import (
	"context"
	"fmt"
	"time"

	"columbina/internal/localipc"
	"columbina/internal/types"
)

// Options configures the local companion helper (Linux CLI/monitor mode).
type Options struct {
	IPCAddr   string
	Action    string // watch, status, pause, resume, revoke
	OnOpenGUI func()
	OnQuit    func()
}

// Run connects to the worker's local Unix socket to display status or execute owner controls.
func Run(ctx context.Context, opts Options) error {
	action := opts.Action
	if action == "" {
		action = "watch"
	}
	switch action {
	case "status", "pause", "resume", "revoke":
		resp, err := localipc.Send(ctx, opts.IPCAddr, types.LocalIPCRequest{Action: action, Reason: "tray_user_action"})
		if err != nil {
			return err
		}
		fmt.Printf("ok=%v worker=%s status=%s paused=%v opted_in=%v active_job=%s msg=%s\n",
			resp.OK, resp.WorkerID, resp.Status, resp.Paused, resp.OptedIn, resp.ActiveJobID, resp.Message)
		return nil
	case "watch":
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			resp, err := localipc.Send(ctx, opts.IPCAddr, types.LocalIPCRequest{Action: "status"})
			if err != nil {
				fmt.Printf("[columbina tray] waiting for worker at %s: %v\n", opts.IPCAddr, err)
			} else {
				idleSec := 0
				isIdle := false
				if resp.Idle != nil {
					idleSec = resp.Idle.IdleSeconds
					isIdle = resp.Idle.IsIdle
				}
				fmt.Printf("[columbina tray] worker=%s status=%s paused=%v idle=%v (%ds) active_job=%s\n",
					resp.WorkerID, resp.Status, resp.Paused, isIdle, idleSec, resp.ActiveJobID)
			}
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C:
			}
		}
	default:
		return fmt.Errorf("unknown tray action: %s", action)
	}
}
