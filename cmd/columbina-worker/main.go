package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"columbina/internal/cache"
	"columbina/internal/localipc"
	"columbina/internal/storage"
	"columbina/internal/types"
	"columbina/internal/worker"
)

type kvFlags map[string]string

func (k kvFlags) String() string { return "" }
func (k kvFlags) Set(val string) error {
	parts := strings.SplitN(val, "=", 2)
	if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
		return fmt.Errorf("expected name=value, got %q", val)
	}
	k[strings.ToLower(strings.TrimSpace(parts[0]))] = strings.TrimSpace(parts[1])
	return nil
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: columbina-worker <pair|run|capabilities|revoke> [flags]")
		os.Exit(2)
	}
	sub := os.Args[1]
	switch sub {
	case "pair":
		cmdPair(os.Args[2:])
	case "run":
		cmdRun(os.Args[2:])
	case "capabilities":
		cmdCaps(os.Args[2:])
	case "revoke":
		cmdRevoke(os.Args[2:])
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", sub)
		os.Exit(2)
	}
}

func cmdPair(args []string) {
	fs := flag.NewFlagSet("pair", flag.ExitOnError)
	dataDir := fs.String("data-dir", "./data/worker", "worker local data dir")
	coordURL := fs.String("coordinator", "", "coordinator mTLS URL (e.g. https://192.168.1.10:8443)")
	token := fs.String("token", "", "one-time pairing token")
	caFP := fs.String("ca-fingerprint", "", "optional expected coordinator CA SHA-256 fingerprint")
	name := fs.String("name", "", "friendly worker name")
	ipcAddr := fs.String("ipc-addr", "", "local IPC Unix socket / named pipe path")
	_ = fs.Parse(args)

	cfg := worker.DefaultConfig()
	if *name != "" {
		cfg.WorkerName = *name
	}
	cfg.IPCAddr = *ipcAddr

	paired, err := worker.Pair(context.Background(), *coordURL, *token, *caFP, *dataDir, cfg)
	if err != nil {
		log.Fatalf("pairing failed: %v", err)
	}
	fmt.Printf("paired worker_id=%s cert_serial=%s data_dir=%s\n", paired.WorkerID, paired.CertSerial, *dataDir)
	fmt.Println("Note: owner opt-in and live services remain disabled until explicitly enabled.")
}

func cmdRun(args []string) {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	dataDir := fs.String("data-dir", "./data/worker", "worker local data dir")
	optIn := fs.Bool("opt-in", false, "explicitly opt this PC into accepting idle batch jobs")
	assumeIdle := fs.Bool("assume-idle", false, "treat headless host as idle unless IPC activity or Pause Now is triggered")
	requireTray := fs.Bool("require-tray", false, "Windows Session 0 mode: require recent tray GetLastInputInfo telemetry")
	idleThreshold := fs.Int("idle-threshold", 0, "override idle threshold seconds")
	cpuCap := fs.Int("cpu-cap", 0, "override CPU percent cap (1-100)")
	memCap := fs.Int("mem-cap", 0, "override memory cap in MB")
	gpuPolicy := fs.String("gpu-policy", "", "GPU policy: idle_only (default), disabled, always")
	cacheQuotaMB := fs.Int("cache-quota-mb", 0, "local AI model LRU cache quota in MB")
	gracePeriod := fs.Int("grace-period", 0, "cooperative yield grace period seconds before hard kill")
	ipcAddr := fs.String("ipc-addr", "", "local IPC socket or named pipe path")
	restrictedUser := fs.String("restricted-windows-user", "", "dedicated low-privilege Windows sandbox user")
	shares := kvFlags{}
	fs.Var(shares, "share", "logical shared storage mount mapping name=path (repeatable)")
	enableServices := kvFlags{}
	fs.Var(enableServices, "enable-service", "opt-in live service name=port (disabled by default)")
	_ = fs.Parse(args)

	cfg, err := worker.LoadConfig(*dataDir)
	if err != nil {
		log.Fatalf("load worker config (run pair first): %v", err)
	}
	if *optIn {
		cfg.Consent.OptedIn = true
	}
	if *assumeIdle {
		cfg.AssumeIdle = true
	}
	if *requireTray {
		cfg.RequireTrayTelemetry = true
	}
	if *idleThreshold > 0 {
		cfg.Consent.IdleThresholdSec = *idleThreshold
	}
	if *cpuCap > 0 && *cpuCap <= 100 {
		cfg.Consent.CPUPercentCap = *cpuCap
	}
	if *memCap > 0 {
		cfg.Consent.MemoryMBCap = *memCap
	}
	if *gpuPolicy != "" {
		cfg.Consent.GPUPolicy = types.GPUPolicy(*gpuPolicy)
	}
	if *cacheQuotaMB > 0 {
		cfg.Consent.DiskCacheQuotaMB = *cacheQuotaMB
	}
	if *gracePeriod > 0 {
		cfg.Consent.GracePeriodSec = *gracePeriod
	}
	if *ipcAddr != "" {
		cfg.IPCAddr = *ipcAddr
	}
	if *restrictedUser != "" {
		cfg.RestrictedWindowsUser = *restrictedUser
	}
	for k, v := range shares {
		cfg.StorageMounts[k] = v
	}
	for svcName, portStr := range enableServices {
		port, pErr := strconv.Atoi(portStr)
		if pErr != nil {
			log.Fatalf("invalid port for service %s: %v", svcName, pErr)
		}
		cfg.Consent.ServicesEnabled[svcName] = true
		cfg.ServicePorts[svcName] = port
	}
	_ = worker.SaveConfig(*dataDir, cfg)

	agent, err := worker.NewAgent(*dataDir, cfg)
	if err != nil {
		log.Fatalf("init worker agent: %v", err)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	log.Printf("Columbina worker %s starting (opt_in=%v gpu_policy=%s ipc=%s)",
		cfg.WorkerID, cfg.Consent.OptedIn, cfg.Consent.GPUPolicy, agent.IPCAddr())
	if err := agent.Run(ctx); err != nil {
		log.Fatalf("worker stopped: %v", err)
	}
}

func cmdCaps(args []string) {
	fs := flag.NewFlagSet("capabilities", flag.ExitOnError)
	dataDir := fs.String("data-dir", "./data/worker", "worker local data dir")
	shares := kvFlags{}
	fs.Var(shares, "share", "logical shared storage mount mapping name=path (repeatable)")
	_ = fs.Parse(args)
	_ = os.MkdirAll(*dataDir, 0o700)
	lru, _ := cache.NewLRUCache(*dataDir+"/model-cache", 1024*1024*1024)
	caps := worker.ProbeCapabilities(*dataDir, storage.NewPathMapper(shares), lru)
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(caps)
}

func cmdRevoke(args []string) {
	fs := flag.NewFlagSet("revoke", flag.ExitOnError)
	dataDir := fs.String("data-dir", "./data/worker", "worker local data dir")
	ipcAddr := fs.String("ipc-addr", "", "local IPC address")
	_ = fs.Parse(args)
	addr := *ipcAddr
	if addr == "" {
		addr = localipc.DefaultAddress(*dataDir)
	}
	resp, err := localipc.Send(context.Background(), addr, types.LocalIPCRequest{Action: "revoke", Reason: "cli_worker_revoke"})
	if err != nil {
		log.Fatalf("revoke via IPC failed: %v", err)
	}
	fmt.Printf("ok=%v message=%s\n", resp.OK, resp.Message)
}
