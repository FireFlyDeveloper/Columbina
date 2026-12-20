package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"columbina/internal/coordinator"
	"columbina/internal/store"
)

// kvFlags parses repeatable name=value CLI flags.
type kvFlags map[string]string

func (k kvFlags) String() string {
	var parts []string
	for key, val := range k {
		parts = append(parts, key+"="+val)
	}
	return strings.Join(parts, ",")
}

func (k kvFlags) Set(val string) error {
	parts := strings.SplitN(val, "=", 2)
	if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
		return fmt.Errorf("expected name=value, got %q", val)
	}
	k[strings.ToLower(strings.TrimSpace(parts[0]))] = strings.TrimSpace(parts[1])
	return nil
}

type strSlice []string

func (s *strSlice) String() string { return strings.Join(*s, ",") }
func (s *strSlice) Set(v string) error {
	*s = append(*s, v)
	return nil
}

func cmdCoordinator(args []string) {
	if len(args) > 0 {
		switch args[0] {
		case "backup":
			cmdCoordinatorBackup(args[1:])
			return
		case "restore":
			cmdCoordinatorRestore(args[1:])
			return
		}
	}

	fs := flag.NewFlagSet("coordinator", flag.ExitOnError)
	dataDir := fs.String("data-dir", "./data/coordinator", "local coordinator data directory (must not be SMB/NFS)")
	mtlsListen := fs.String("mtls-listen", "0.0.0.0:8443", "mTLS worker/pairing listen address")
	adminListen := fs.String("admin-listen", "127.0.0.1:8080", "local admin API & dashboard listen address")
	retentionDays := fs.Int("retention-days", 14, "task log retention days (14-30; job metadata kept indefinitely)")
	allowNetSQLite := fs.Bool("allow-network-sqlite-unsafe", false, "override refusal to open SQLite on network filesystems")
	shares := kvFlags{}
	fs.Var(shares, "share", "logical shared storage mount mapping name=path (repeatable)")
	var extraSANs strSlice
	fs.Var(&extraSANs, "san", "extra DNS or IP SAN for coordinator TLS certificate (repeatable)")
	_ = fs.Parse(args)

	if *retentionDays < 14 || *retentionDays > 30 {
		log.Fatalf("retention-days must be between 14 and 30 (got %d)", *retentionDays)
	}

	srv, err := coordinator.New(coordinator.Config{
		DataDir:                  *dataDir,
		MTLSListen:               *mtlsListen,
		AdminListen:              *adminListen,
		ExtraSANs:                extraSANs,
		SharedMounts:             shares,
		RetentionDays:            *retentionDays,
		AllowNetworkSQLiteUnsafe: *allowNetSQLite,
	})
	if err != nil {
		log.Fatalf("coordinator init failed: %v", err)
	}
	if err := srv.Start(); err != nil {
		log.Fatalf("coordinator start failed: %v", err)
	}

	log.Printf("Columbina coordinator (%s) started", version)
	log.Printf("  mTLS worker plane : https://%s", srv.MTLSAddr())
	log.Printf("  Dashboard & admin : http://%s", srv.AdminAddr())
	log.Printf("  Local CA SHA-256  : %s", srv.CAFingerprint())

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	<-sigCh
	log.Printf("shutting down coordinator...")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("shutdown error: %v", err)
	}
}

func cmdCoordinatorBackup(args []string) {
	fs := flag.NewFlagSet("coordinator backup", flag.ExitOnError)
	dataDir := fs.String("data-dir", "./data/coordinator", "coordinator data dir")
	dest := fs.String("dest", "", "destination SQLite backup path")
	_ = fs.Parse(args)
	if *dest == "" {
		log.Fatal("--dest is required")
	}
	st, err := store.Open(filepath.Join(*dataDir, "columbina.db"))
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer st.Close()
	if err := st.BackupTo(*dest); err != nil {
		log.Fatalf("backup failed: %v", err)
	}
	fmt.Printf("backup verified: %s\n", *dest)
}

func cmdCoordinatorRestore(args []string) {
	fs := flag.NewFlagSet("coordinator restore", flag.ExitOnError)
	backup := fs.String("backup", "", "source SQLite backup path")
	dest := fs.String("dest", "", "target live SQLite db path")
	_ = fs.Parse(args)
	if *backup == "" || *dest == "" {
		log.Fatal("--backup and --dest are required")
	}
	if err := store.RestoreFrom(*backup, *dest); err != nil {
		log.Fatalf("restore failed: %v", err)
	}
	fmt.Printf("restored and verified: %s\n", *dest)
}
