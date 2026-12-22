package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"syscall"

	"columbina/internal/app"
	"columbina/internal/autostart"
	"columbina/internal/desktop"
)

func cmdApp(args []string) {
	fs := flag.NewFlagSet("app", flag.ExitOnError)
	dataDir := fs.String("data-dir", app.DefaultAppDataDir(), "desktop app data directory")
	listen := fs.String("listen", "127.0.0.1:8090", "local Desktop GUI listen address")
	attachAdminURL := fs.String("attach-admin-url", "", "attach Desktop GUI to an existing coordinator admin API on loopback (for example http://127.0.0.1:8080)")
	attachMTLSURL := fs.String("attach-mtls-url", "", "LAN-reachable mTLS endpoint shown by the attached coordinator")
	minimized := fs.Bool("minimized", false, "start minimized (for run-on-boot launch)")
	noBrowser := fs.Bool("no-browser", false, "do not open a desktop browser/app window")
	noTray := fs.Bool("no-tray", false, "do not start the Windows system tray icon")
	_ = fs.Parse(args)

	desktop.HideDetachedConsole()

	if err := os.MkdirAll(*dataDir, 0o700); err == nil {
		if runtime.GOOS == "windows" {
			// Redirect GUI-mode logs to disk since -H=windowsgui has no console window.
			if logFile, lErr := os.OpenFile(filepath.Join(*dataDir, "columbina-app.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600); lErr == nil {
				defer logFile.Close()
				log.SetOutput(logFile)
			}
		}
		if exe, eErr := autostart.ExecutablePath(); eErr == nil {
			desktop.EnsureDesktopEntry(exe)
		}
	}

	ctrl := app.NewController(app.Options{
		DataDir:             *dataDir,
		ListenAddr:          *listen,
		Version:             version,
		Minimized:           *minimized,
		NoBrowser:           *noBrowser,
		NoTray:              *noTray,
		CoordinatorAdminURL: *attachAdminURL,
		CoordinatorMTLSURL:  *attachMTLSURL,
	})
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if err := ctrl.Run(ctx); err != nil {
		log.Fatalf("columbina app: %v", err)
	}
}

func cmdAutostart(args []string) {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "usage: columbina autostart <enable|disable|status> [--method auto|xdg|systemd]")
		os.Exit(2)
	}
	action := args[0]
	fs := flag.NewFlagSet("autostart "+action, flag.ExitOnError)
	method := fs.String("method", "auto", "Linux autostart method: auto, xdg, or systemd (ignored on Windows)")
	_ = fs.Parse(args[1:])

	var st autostart.Status
	var err error
	switch action {
	case "status":
		st, err = autostart.Check(*method)
	case "enable":
		st, err = autostart.Enable("", *method)
	case "disable":
		st, err = autostart.Disable(*method)
	default:
		fmt.Fprintf(os.Stderr, "unknown autostart action %q (expected enable, disable, or status)\n", action)
		os.Exit(2)
	}
	if err != nil {
		log.Fatalf("autostart %s failed: %v", action, err)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(st)
}
