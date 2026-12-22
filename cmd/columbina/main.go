package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"runtime"
	"strings"
	"time"

	"columbina/internal/desktop"
	"columbina/internal/store"
	"columbina/internal/types"
	"columbina/internal/updater"
)

var version = "dev"

func main() {
	if len(os.Args) < 2 {
		cmdApp(nil)
		return
	}
	cmd := os.Args[1]
	args := os.Args[2:]
	if cmd != "app" && cmd != "gui" {
		// On Windows (-H=windowsgui), attach to the caller's existing PowerShell/CMD console
		// only for optional CLI subcommands without ever creating a new terminal window.
		desktop.AttachParentConsoleIfCLI()
	}
	switch cmd {
	case "app", "gui":
		cmdApp(args)
	case "autostart":
		cmdAutostart(args)
	case "help", "-h", "--help":
		printUsage()
	case "coordinator":
		cmdCoordinator(args)
	case "worker":
		cmdWorker(args)
	case "tray":
		cmdTray(args)
	case "version", "--version", "-v":
		fmt.Printf("columbina %s (%s/%s)\n", version, runtime.GOOS, runtime.GOARCH)
	case "status":
		adminGet(args, "/api/v1/status")
	case "pair-token":
		cmdPairToken(args)
	case "workers":
		adminGet(args, "/api/v1/workers")
	case "revoke":
		cmdRevoke(args)
	case "submit":
		cmdSubmit(args)
	case "jobs":
		adminGet(args, "/api/v1/jobs")
	case "job":
		cmdJob(args)
	case "cancel":
		cmdCancel(args)
	case "services":
		adminGet(args, "/api/v1/services")
	case "audit":
		adminGet(args, "/api/v1/audit?limit=100")
	case "backup":
		cmdBackup(args)
	case "restore":
		cmdRestore(args)
	case "inventory-validate":
		cmdInventoryValidate(args)
	case "update-check":
		cmdUpdateCheck(args)
	case "update-keygen":
		cmdUpdateKeygen(args)
	case "update-sign":
		cmdUpdateSign(args)
	case "update-verify":
		cmdUpdateVerify(args)
	case "update-apply":
		cmdUpdateApply(args)
	case "update-rollback":
		cmdUpdateRollback(args)
	default:
		printUsage()
		os.Exit(2)
	}
}

func printUsage() {
	fmt.Fprintln(os.Stderr, `Columbina — A LAN-First Pool of Consent-Based Compute

Running 'columbina' (or double-clicking columbina.exe) with no arguments opens the Desktop GUI.
All command-line options below are optional.

Desktop App & Boot Startup:
  app | gui [--data-dir DIR] [--listen 127.0.0.1:8090] [--minimized] [--no-browser] [--no-tray]
  autostart <enable|disable|status> [--method auto|xdg|systemd]

Daemon & Agent Commands (optional headless mode):
  coordinator [flags]                  Run main-PC coordinator (mTLS, SQLite, web dashboard)
  coordinator backup --data-dir DIR --dest PATH
  coordinator restore --backup PATH --dest DB_PATH
  worker <pair|run|capabilities|revoke> [flags]
  tray [--data-dir DIR] [--ipc-addr ADDR] [--action watch|run|status|pause|resume|revoke]

Operator CLI Commands:
  version
  status [--admin URL]
  pair-token [--admin URL] [--label NAME] [--ttl MIN]
  workers [--admin URL]
  revoke [--admin URL] --id WORKER_ID [--reason TEXT]
  submit [--admin URL] --family FAMILY --name NAME --spec JSON_OR_@FILE [--execution-policy MODE]
  jobs [--admin URL]
  job [--admin URL] --id JOB_ID
  cancel [--admin URL] --id JOB_ID
  services [--admin URL]
  audit [--admin URL]
  backup [--admin URL] [--dest PATH]
  restore --backup PATH --dest DB_PATH
  inventory-validate --file PATH
  update-check
  update-keygen --pub PATH --priv PATH
  update-sign --binary PATH --version VER --os OS --arch ARCH --priv PATH --out MANIFEST
  update-verify --binary PATH --manifest PATH --pub PATH
  update-apply --target PATH --binary PATH --manifest PATH --pub PATH
  update-rollback --target PATH`)
}

func adminGet(args []string, path string) {
	fs := flag.NewFlagSet("get", flag.ExitOnError)
	admin := fs.String("admin", "http://127.0.0.1:8080", "coordinator admin URL")
	_ = fs.Parse(args)
	doHTTP(http.MethodGet, strings.TrimRight(*admin, "/")+path, nil)
}

func cmdPairToken(args []string) {
	fs := flag.NewFlagSet("pair-token", flag.ExitOnError)
	admin := fs.String("admin", "http://127.0.0.1:8080", "coordinator admin URL")
	label := fs.String("label", "worker", "label for device token")
	ttl := fs.Int("ttl", 10, "token TTL minutes")
	_ = fs.Parse(args)
	body, _ := json.Marshal(map[string]any{"label": *label, "ttl_minutes": *ttl})
	doHTTP(http.MethodPost, strings.TrimRight(*admin, "/")+"/api/v1/pairing/tokens", body)
}

func cmdRevoke(args []string) {
	fs := flag.NewFlagSet("revoke", flag.ExitOnError)
	admin := fs.String("admin", "http://127.0.0.1:8080", "coordinator admin URL")
	id := fs.String("id", "", "worker ID")
	reason := fs.String("reason", "cli_operator_revoke", "revocation reason")
	_ = fs.Parse(args)
	if *id == "" {
		log.Fatal("--id is required")
	}
	body, _ := json.Marshal(map[string]string{"reason": *reason})
	doHTTP(http.MethodPost, strings.TrimRight(*admin, "/")+"/api/v1/workers/"+*id+"/revoke", body)
}

func cmdSubmit(args []string) {
	fs := flag.NewFlagSet("submit", flag.ExitOnError)
	admin := fs.String("admin", "http://127.0.0.1:8080", "coordinator admin URL")
	family := fs.String("family", "ci_dev", "workload family")
	name := fs.String("name", "", "job name")
	specStr := fs.String("spec", "{}", "JSON spec or @path/to/spec.json")
	policyStr := fs.String("execution-policy", "", "optional routing policy: prefer_remote, prefer_local, or remote_only")
	_ = fs.Parse(args)
	raw := *specStr
	if strings.HasPrefix(raw, "@") {
		b, err := os.ReadFile(strings.TrimPrefix(raw, "@"))
		if err != nil {
			log.Fatalf("read spec file: %v", err)
		}
		raw = string(b)
	}
	req := types.SubmitJobRequest{
		Family: types.WorkloadFamily(*family),
		Name:   *name,
		Spec:   json.RawMessage(raw),
	}
	if strings.TrimSpace(*policyStr) != "" {
		p := types.ExecutionPolicy(strings.TrimSpace(*policyStr))
		if !types.ValidExecutionPolicy(p) {
			log.Fatalf("invalid execution-policy %q (must be prefer_remote, prefer_local, or remote_only)", *policyStr)
		}
		req.Requirements = &types.JobRequirements{ExecutionPolicy: p}
	}
	body, _ := json.Marshal(req)
	doHTTP(http.MethodPost, strings.TrimRight(*admin, "/")+"/api/v1/jobs", body)
}

func cmdJob(args []string) {
	fs := flag.NewFlagSet("job", flag.ExitOnError)
	admin := fs.String("admin", "http://127.0.0.1:8080", "coordinator admin URL")
	id := fs.String("id", "", "job ID")
	_ = fs.Parse(args)
	if *id == "" {
		log.Fatal("--id is required")
	}
	doHTTP(http.MethodGet, strings.TrimRight(*admin, "/")+"/api/v1/jobs/"+*id, nil)
}

func cmdCancel(args []string) {
	fs := flag.NewFlagSet("cancel", flag.ExitOnError)
	admin := fs.String("admin", "http://127.0.0.1:8080", "coordinator admin URL")
	id := fs.String("id", "", "job ID")
	_ = fs.Parse(args)
	if *id == "" {
		log.Fatal("--id is required")
	}
	doHTTP(http.MethodPost, strings.TrimRight(*admin, "/")+"/api/v1/jobs/"+*id+"/cancel", []byte(`{}`))
}

func cmdBackup(args []string) {
	fs := flag.NewFlagSet("backup", flag.ExitOnError)
	admin := fs.String("admin", "http://127.0.0.1:8080", "coordinator admin URL")
	dest := fs.String("dest", "", "backup file path")
	_ = fs.Parse(args)
	body, _ := json.Marshal(map[string]string{"dest": *dest})
	doHTTP(http.MethodPost, strings.TrimRight(*admin, "/")+"/api/v1/admin/backup", body)
}

func cmdRestore(args []string) {
	fs := flag.NewFlagSet("restore", flag.ExitOnError)
	backup := fs.String("backup", "", "backup file path")
	dest := fs.String("dest", "", "target live SQLite path")
	_ = fs.Parse(args)
	if *backup == "" || *dest == "" {
		log.Fatal("--backup and --dest required")
	}
	if err := store.RestoreFrom(*backup, *dest); err != nil {
		log.Fatalf("restore failed: %v", err)
	}
	fmt.Printf("restored and verified: %s\n", *dest)
}

func cmdInventoryValidate(args []string) {
	fs := flag.NewFlagSet("inventory-validate", flag.ExitOnError)
	file := fs.String("file", "", "inventory JSON file")
	_ = fs.Parse(args)
	if *file == "" {
		log.Fatal("--file is required")
	}
	data, err := os.ReadFile(*file)
	if err != nil {
		log.Fatalf("read inventory: %v", err)
	}
	var doc types.InventoryDocument
	if err := json.Unmarshal(data, &doc); err != nil {
		log.Fatalf("parse inventory JSON: %v", err)
	}
	if doc.Project != "Columbina" {
		log.Fatalf("invalid project name %q (must be Columbina)", doc.Project)
	}
	if doc.RetentionPolicy.LogsDays < 14 || doc.RetentionPolicy.LogsDays > 30 {
		log.Fatalf("retention_policy.logs_days must be 14-30 (got %d)", doc.RetentionPolicy.LogsDays)
	}
	for _, dev := range doc.Devices {
		if dev.OS != "linux" && dev.OS != "windows" {
			log.Fatalf("unsupported v1 OS %q on device %s (Windows and Linux only)", dev.OS, dev.Name)
		}
		if dev.ConsentDefaults.GPUPolicy != "" && dev.ConsentDefaults.GPUPolicy != types.GPUPolicyIdleOnly && dev.ConsentDefaults.GPUPolicy != types.GPUPolicyDisabled {
			log.Printf("warning: device %s sets gpu_policy=%s (v1 default is idle_only)", dev.Name, dev.ConsentDefaults.GPUPolicy)
		}
	}
	fmt.Printf("inventory valid: project=%s devices=%d mounts=%d logs_days=%d\n",
		doc.Project, len(doc.Devices), len(doc.SharedStorageMounts), doc.RetentionPolicy.LogsDays)
}

func cmdUpdateCheck(args []string) {
	fs := flag.NewFlagSet("update-check", flag.ExitOnError)
	repo := fs.String("repo", updater.DefaultRepo, "GitHub owner/repo to check")
	_ = fs.Parse(args)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cli := &updater.GitHubClient{Repo: *repo}
	res, err := cli.CheckLatest(ctx, version)
	if err != nil {
		log.Fatalf("update check failed: %v", err)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(res)
}

func cmdUpdateKeygen(args []string) {
	fs := flag.NewFlagSet("update-keygen", flag.ExitOnError)
	pubPath := fs.String("pub", "update.pub", "public key path")
	privPath := fs.String("priv", "update.priv", "private key path")
	_ = fs.Parse(args)
	pub, priv, err := updater.GenerateSigningKeypair()
	if err != nil {
		log.Fatal(err)
	}
	if err := os.WriteFile(*pubPath, []byte(base64.StdEncoding.EncodeToString(pub)), 0o644); err != nil {
		log.Fatal(err)
	}
	if err := os.WriteFile(*privPath, []byte(base64.StdEncoding.EncodeToString(priv)), 0o600); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("generated Ed25519 keys: pub=%s priv=%s\n", *pubPath, *privPath)
}

func cmdUpdateSign(args []string) {
	fs := flag.NewFlagSet("update-sign", flag.ExitOnError)
	bin := fs.String("binary", "", "binary path")
	ver := fs.String("version", "", "version string")
	goos := fs.String("os", "", "target OS")
	goarch := fs.String("arch", "", "target arch")
	privPath := fs.String("priv", "", "private key path")
	out := fs.String("out", "manifest.json", "manifest output path")
	_ = fs.Parse(args)
	privRaw, err := os.ReadFile(*privPath)
	if err != nil {
		log.Fatal(err)
	}
	priv, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(privRaw)))
	if err != nil {
		log.Fatal(err)
	}
	m, err := updater.SignBinary(*bin, *ver, *goos, *goarch, ed25519.PrivateKey(priv))
	if err != nil {
		log.Fatal(err)
	}
	if err := updater.SaveManifest(*out, m); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("signed manifest written: %s\n", *out)
}

func cmdUpdateVerify(args []string) {
	fs := flag.NewFlagSet("update-verify", flag.ExitOnError)
	bin := fs.String("binary", "", "binary path")
	manifestPath := fs.String("manifest", "", "manifest path")
	pubPath := fs.String("pub", "", "public key path")
	_ = fs.Parse(args)
	pub := loadPub(*pubPath)
	m, err := updater.LoadManifest(*manifestPath)
	if err != nil {
		log.Fatal(err)
	}
	if err := updater.VerifyBinary(*bin, m, pub); err != nil {
		log.Fatalf("verify FAILED: %v", err)
	}
	fmt.Println("verify OK")
}

func cmdUpdateApply(args []string) {
	fs := flag.NewFlagSet("update-apply", flag.ExitOnError)
	target := fs.String("target", "", "installed binary path")
	bin := fs.String("binary", "", "new binary path")
	manifestPath := fs.String("manifest", "", "manifest path")
	pubPath := fs.String("pub", "", "public key path")
	_ = fs.Parse(args)
	pub := loadPub(*pubPath)
	m, err := updater.LoadManifest(*manifestPath)
	if err != nil {
		log.Fatal(err)
	}
	backup, err := updater.ApplyUpdate(*target, *bin, m, pub)
	if err != nil {
		log.Fatalf("update apply FAILED: %v", err)
	}
	fmt.Printf("update applied: target=%s backup=%s\n", *target, backup)
}

func cmdUpdateRollback(args []string) {
	fs := flag.NewFlagSet("update-rollback", flag.ExitOnError)
	target := fs.String("target", "", "installed binary path")
	_ = fs.Parse(args)
	if err := updater.Rollback(*target); err != nil {
		log.Fatalf("rollback FAILED: %v", err)
	}
	fmt.Printf("rollback complete: %s\n", *target)
}

func loadPub(path string) ed25519.PublicKey {
	raw, err := os.ReadFile(path)
	if err != nil {
		log.Fatal(err)
	}
	b, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(raw)))
	if err != nil {
		log.Fatal(err)
	}
	return ed25519.PublicKey(b)
}

func doHTTP(method, url string, body []byte) {
	cli := &http.Client{Timeout: 15 * time.Second}
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		log.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := cli.Do(req)
	if err != nil {
		log.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 400 {
		fmt.Fprintf(os.Stderr, "HTTP %d: %s\n", resp.StatusCode, string(data))
		os.Exit(1)
	}
	var pretty bytes.Buffer
	if json.Indent(&pretty, data, "", "  ") == nil {
		fmt.Println(pretty.String())
	} else {
		fmt.Println(string(data))
	}
}
