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
	"syscall"

	"columbina/internal/cache"
	"columbina/internal/localipc"
	"columbina/internal/storage"
	"columbina/internal/types"
	"columbina/internal/worker"
)

func cmdWorker(args []string) {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "usage: columbina worker <pair|run|capabilities|revoke> [flags]")
		os.Exit(2)
	}
	switch args[0] {
	case "pair":
		cmdWorkerPair(args[1:])
	case "run":
		cmdWorkerRun(args[1:])
	case "capabilities":
		cmdWorkerCaps(args[1:])
	case "revoke":
		cmdWorkerRevoke(args[1:])
	default:
		fmt.Fprintf(os.Stderr, "unknown worker subcommand %q (expected pair, run, capabilities, or revoke)\n", args[0])
		os.Exit(2)
	}
}

func cmdWorkerPair(args []string) {
	fs := flag.NewFlagSet("worker pair", flag.ExitOnError)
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

func cmdWorkerRun(args []string) {
	fs := flag.NewFlagSet("worker run", flag.ExitOnError)
	dataDir := fs.String("data-dir", "./data/worker", "worker local data dir")
	optIn := fs.Bool("opt-in", false, "explicitly opt this PC into accepting idle batch jobs")
	assumeIdle := fs.Bool("assume-idle", false, "treat headless host as idle unless IPC activity or Pause Now is triggered")
	requireTray := fs.Bool("require-tray", false, "Windows Session 0 mode: require recent tray GetLastInputInfo telemetry")
	idleThreshold := fs.Int("idle-threshold", 0, "override idle threshold seconds")
	maxConcurrentJobs := fs.Int("max-concurrent-jobs", 0, "allow 1-16 simultaneous jobs (default 1)")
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
		log.Fatalf("load worker config (run 'columbina worker pair' first): %v", err)
	}
	if *maxConcurrentJobs != 0 && (*maxConcurrentJobs < 1 || *maxConcurrentJobs > 16) {
		log.Fatal("--max-concurrent-jobs must be between 1 and 16")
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
	if *maxConcurrentJobs > 0 {
		cfg.Consent.MaxConcurrentJobs = *maxConcurrentJobs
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

	log.Printf("Columbina worker %s (%s) starting (opt_in=%v gpu_policy=%s ipc=%s)",
		cfg.WorkerID, version, cfg.Consent.OptedIn, cfg.Consent.GPUPolicy, agent.IPCAddr())
	if err := agent.Run(ctx); err != nil {
		log.Fatalf("worker stopped: %v", err)
	}
}

func cmdWorkerCaps(args []string) {
	fs := flag.NewFlagSet("worker capabilities", flag.ExitOnError)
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

func cmdWorkerRevoke(args []string) {
	fs := flag.NewFlagSet("worker revoke", flag.ExitOnError)
	dataDir := fs.String("data-dir", "./data/worker", "worker local data dir")
	ipcAddr := fs.String("ipc-addr", "", "local IPC address")
	forceLocal := fs.Bool("force-local", false, "remove local credentials even if coordinator is unreachable")
	_ = fs.Parse(args)
	addr := *ipcAddr
	if addr == "" {
		addr = localipc.DefaultAddress(*dataDir)
	}
	resp, err := localipc.Send(context.Background(), addr, types.LocalIPCRequest{
		Action:     "revoke",
		Reason:     "cli_worker_revoke",
		ForceLocal: *forceLocal,
	})
	if err != nil {
		log.Fatalf("revoke via IPC failed: %v", err)
	}
	if !resp.OK {
		log.Fatalf("revoke rejected: %s (re-run with --force-local to remove local keys without coordinator confirmation)", resp.Error)
	}
	fmt.Printf("ok=%v coordinator_revoked=%v message=%s\n", resp.OK, resp.CoordinatorRevoked, resp.Message)
}
