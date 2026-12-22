package types

import (
	"encoding/json"
	"time"
)

// WorkloadFamily enumerates the five Columbina workload families.
type WorkloadFamily string

const (
	FamilyCIDev      WorkloadFamily = "ci_dev"
	FamilyAI         WorkloadFamily = "ai"
	FamilyMedia      WorkloadFamily = "media"
	FamilyDataBatch  WorkloadFamily = "data_batch"
	FamilyLargeFiles WorkloadFamily = "large_files"
)

// ValidFamily reports whether f is one of the five supported workload families.
func ValidFamily(f WorkloadFamily) bool {
	switch f {
	case FamilyCIDev, FamilyAI, FamilyMedia, FamilyDataBatch, FamilyLargeFiles:
		return true
	default:
		return false
	}
}

// ExecutionPolicy controls whether jobs prefer remote workers, prefer the local fallback worker,
// or strictly require a remote worker.
type ExecutionPolicy string

const (
	PolicyPreferRemote ExecutionPolicy = "prefer_remote"
	PolicyPreferLocal  ExecutionPolicy = "prefer_local"
	PolicyRemoteOnly   ExecutionPolicy = "remote_only"
)

// ValidExecutionPolicy reports whether p is a supported routing policy.
func ValidExecutionPolicy(p ExecutionPolicy) bool {
	switch p {
	case PolicyPreferRemote, PolicyPreferLocal, PolicyRemoteOnly:
		return true
	default:
		return false
	}
}

// JobStatus represents a job's deterministic lifecycle state.
type JobStatus string

const (
	JobQueued    JobStatus = "queued"
	JobLeased    JobStatus = "leased"
	JobRunning   JobStatus = "running"
	JobPromoting JobStatus = "promoting"
	JobYielded   JobStatus = "yielded"
	JobRetryable JobStatus = "retryable"
	JobFailed    JobStatus = "failed"
	JobCompleted JobStatus = "completed"
	JobCanceled  JobStatus = "canceled"
)

// LeaseState represents the lifecycle state of a monotonic lease fencing token.
type LeaseState string

const (
	LeaseActive    LeaseState = "active"
	LeasePromoting LeaseState = "promoting"
	LeaseYielded   LeaseState = "yielded"
	LeaseCompleted LeaseState = "completed"
	LeaseExpired   LeaseState = "expired"
	LeaseRevoked   LeaseState = "revoked"
	LeaseFailed    LeaseState = "failed"
)

// WorkerStatus represents the live state of a paired worker agent.
type WorkerStatus string

const (
	WorkerPaired   WorkerStatus = "paired"
	WorkerIdle     WorkerStatus = "idle"
	WorkerBusy     WorkerStatus = "busy"
	WorkerPaused   WorkerStatus = "paused"
	WorkerDraining WorkerStatus = "draining"
	WorkerOffline  WorkerStatus = "offline"
	WorkerRevoked  WorkerStatus = "revoked"
)

// GPUPolicy governs whether a worker allows GPU compute jobs.
type GPUPolicy string

const (
	GPUPolicyIdleOnly GPUPolicy = "idle_only"
	GPUPolicyDisabled GPUPolicy = "disabled"
	GPUPolicyAlways   GPUPolicy = "always"
)

// QuietHours defines a local time window during which a worker refuses jobs.
// Start and End use 24-hour "HH:MM" format; ranges spanning midnight are supported.
type QuietHours struct {
	Enabled bool   `json:"enabled"`
	Start   string `json:"start"`
	End     string `json:"end"`
}

// ConsentConfig captures owner-controlled per-device opt-in and resource limits.
type ConsentConfig struct {
	OptedIn           bool            `json:"opted_in"`
	Paused            bool            `json:"paused"`
	MaxConcurrentJobs int             `json:"max_concurrent_jobs,omitempty"`
	IdleThresholdSec  int             `json:"idle_threshold_sec"`
	CPUPercentCap     int             `json:"cpu_percent_cap"`
	MemoryMBCap       int             `json:"memory_mb_cap"`
	GPUPolicy         GPUPolicy       `json:"gpu_policy"`
	DiskCacheQuotaMB  int             `json:"disk_cache_quota_mb"`
	QuietHours        QuietHours      `json:"quiet_hours"`
	GracePeriodSec    int             `json:"grace_period_sec"`
	MaxHostCPUPercent int             `json:"max_host_cpu_percent,omitempty"`
	MaxHostRAMPercent int             `json:"max_host_ram_percent,omitempty"`
	MinFreeDiskMB     int             `json:"min_free_disk_mb,omitempty"`
	ServicesEnabled   map[string]bool `json:"services_enabled"`
}

// EffectiveMaxConcurrentJobs preserves single-slot behavior for older configs.
func (c ConsentConfig) EffectiveMaxConcurrentJobs() int {
	if c.MaxConcurrentJobs <= 0 {
		return 1
	}
	if c.MaxConcurrentJobs > 16 {
		return 16
	}
	return c.MaxConcurrentJobs
}

// DefaultConsentConfig returns conservative owner-first defaults.
func DefaultConsentConfig() ConsentConfig {
	return ConsentConfig{
		OptedIn:           false,
		Paused:            false,
		MaxConcurrentJobs: 1,
		IdleThresholdSec:  300,
		CPUPercentCap:     50,
		MemoryMBCap:       4096,
		GPUPolicy:         GPUPolicyIdleOnly,
		DiskCacheQuotaMB:  10240,
		GracePeriodSec:    10,
		MaxHostCPUPercent: 90,
		MaxHostRAMPercent: 90,
		MinFreeDiskMB:     512,
		QuietHours:        QuietHours{Enabled: false, Start: "22:00", End: "07:00"},
		ServicesEnabled:   map[string]bool{},
	}
}

// GPUInfo describes an installed GPU device reported by a worker.
type GPUInfo struct {
	Name   string `json:"name"`
	Vendor string `json:"vendor"`
	VRAMMB int    `json:"vram_mb"`
}

// CapabilityRecord describes live host capabilities advertised by a worker.
type CapabilityRecord struct {
	OS                   string    `json:"os"`
	Arch                 string    `json:"arch"`
	Hostname             string    `json:"hostname"`
	CPUCores             int       `json:"cpu_cores"`
	RAMMB                int       `json:"ram_mb"`
	AvailableRAMMB       int       `json:"available_ram_mb,omitempty"`
	CPUUsagePercent      int       `json:"cpu_usage_percent,omitempty"`
	LiveResourcesSampled bool      `json:"live_resources_sampled,omitempty"`
	FreeDiskMB           int       `json:"free_disk_mb"`
	GPUs                 []GPUInfo `json:"gpus"`
	Runtimes             []string  `json:"runtimes"`
	Codecs               []string  `json:"codecs"`
	CachedModels         []string  `json:"cached_models"`
	StorageMounts        []string  `json:"storage_mounts"`
	SandboxBackends      []string  `json:"sandbox_backends"`
	IsLocal              bool      `json:"is_local,omitempty"`
}

// IdleSnapshot reports the worker host's interactive idle state.
type IdleSnapshot struct {
	IsIdle       bool      `json:"is_idle"`
	IdleSeconds  int       `json:"idle_seconds"`
	Source       string    `json:"source"`
	UserActive   bool      `json:"user_active"`
	InQuietHours bool      `json:"in_quiet_hours"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// JobRequirements declares strict fail-closed prerequisites for a job.
type JobRequirements struct {
	OS                string          `json:"os,omitempty"`
	Arch              string          `json:"arch,omitempty"`
	MinCPUCores       int             `json:"min_cpu_cores,omitempty"`
	MinRAMMB          int             `json:"min_ram_mb,omitempty"`
	MinFreeDiskMB     int             `json:"min_free_disk_mb,omitempty"`
	RequireGPU        bool            `json:"require_gpu,omitempty"`
	MinVRAMMB         int             `json:"min_vram_mb,omitempty"`
	RequiredRuntimes  []string        `json:"required_runtimes,omitempty"`
	RequiredCodecs    []string        `json:"required_codecs,omitempty"`
	RequiredMounts    []string        `json:"required_mounts,omitempty"`
	RequiredModels    []string        `json:"required_models,omitempty"`
	SandboxProfile    string          `json:"sandbox_profile,omitempty"`
	ExecutionPolicy   ExecutionPolicy `json:"execution_policy,omitempty"`
	RemoteFallbackSec int             `json:"remote_fallback_sec,omitempty"`
}

// RetryPolicy controls lease duration, checkpointing, and retry safety.
type RetryPolicy struct {
	RetrySafe           bool `json:"retry_safe"`
	SupportsCheckpoints bool `json:"supports_checkpoints"`
	MaxRetries          int  `json:"max_retries"`
	LeaseDurationSec    int  `json:"lease_duration_sec"`
}

// Worker represents a paired worker node tracked by the coordinator.
type Worker struct {
	ID                string           `json:"id"`
	Name              string           `json:"name"`
	Hostname          string           `json:"hostname"`
	OS                string           `json:"os"`
	Arch              string           `json:"arch"`
	Status            WorkerStatus     `json:"status"`
	ActiveSlots       int              `json:"active_slots,omitempty"`
	GPUActiveSlots    int              `json:"gpu_active_slots,omitempty"`
	MaxConcurrentJobs int              `json:"max_concurrent_jobs"`
	CertSerial        string           `json:"cert_serial"`
	CertPEM           string           `json:"-"`
	RevokedAt         *time.Time       `json:"revoked_at,omitempty"`
	LastSeenAt        *time.Time       `json:"last_seen_at,omitempty"`
	Capabilities      CapabilityRecord `json:"capabilities"`
	Consent           ConsentConfig    `json:"consent"`
	Idle              IdleSnapshot     `json:"idle"`
	CreatedAt         time.Time        `json:"created_at"`
}

// WorkerLeaseLoad reports live lease occupancy derived from unexpired active leases.
type WorkerLeaseLoad struct {
	ActiveSlots int
	GPUActive   int
}

// Job represents a submitted unit of work in the durable SQLite queue.
type Job struct {
	ID             string          `json:"id"`
	Family         WorkloadFamily  `json:"family"`
	Adapter        string          `json:"adapter"`
	Name           string          `json:"name"`
	Status         JobStatus       `json:"status"`
	Spec           json.RawMessage `json:"spec"`
	Requirements   JobRequirements `json:"requirements"`
	RetryPolicy    RetryPolicy     `json:"retry_policy"`
	AttemptCount   int             `json:"attempt_count"`
	MaxRetries     int             `json:"max_retries"`
	ActiveLeaseID  *int64          `json:"active_lease_id,omitempty"`
	Checkpoint     json.RawMessage `json:"checkpoint,omitempty"`
	OutputManifest *OutputManifest `json:"output_manifest,omitempty"`
	PromotedPath   string          `json:"promoted_path,omitempty"`
	ErrorMessage   string          `json:"error_message,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
	CompletedAt    *time.Time      `json:"completed_at,omitempty"`
}

// Lease represents a time-limited claim and monotonic fencing token for a job.
type Lease struct {
	ID              int64           `json:"id"`
	JobID           string          `json:"job_id"`
	WorkerID        string          `json:"worker_id"`
	State           LeaseState      `json:"state"`
	StagingRelPath  string          `json:"staging_rel_path"`
	GrantedAt       time.Time       `json:"granted_at"`
	ExpiresAt       time.Time       `json:"expires_at"`
	LastHeartbeatAt time.Time       `json:"last_heartbeat_at"`
	EndedAt         *time.Time      `json:"ended_at,omitempty"`
	Checkpoint      json.RawMessage `json:"checkpoint,omitempty"`
}

// ArtifactEntry describes one output file verified by SHA-256 and size.
type ArtifactEntry struct {
	Name        string `json:"name"`
	Kind        string `json:"kind"` // "small_http" or "shared_storage"
	RelPath     string `json:"rel_path"`
	LogicalPath string `json:"logical_path,omitempty"`
	SizeBytes   int64  `json:"size_bytes"`
	SHA256      string `json:"sha256"`
}

// OutputManifest records all artifacts produced under a lease for atomic promotion.
type OutputManifest struct {
	JobID          string          `json:"job_id"`
	LeaseID        int64           `json:"lease_id"`
	Kind           string          `json:"kind"` // "small_http" or "shared_storage"
	DestinationDir string          `json:"destination_dir,omitempty"`
	StagingLogical string          `json:"staging_logical,omitempty"`
	Entries        []ArtifactEntry `json:"entries"`
	CreatedAt      time.Time       `json:"created_at"`
}

// LogChunk carries bounded stdout/stderr lines from a worker lease.
type LogChunk struct {
	Stream    string    `json:"stream"`
	Content   string    `json:"content"`
	CreatedAt time.Time `json:"created_at"`
}

// JobDetail aggregates a job with its leases, artifacts, and recent logs.
type JobDetail struct {
	Job       Job             `json:"job"`
	Leases    []Lease         `json:"leases"`
	Artifacts []ArtifactEntry `json:"artifacts"`
	Logs      []LogChunk      `json:"logs"`
}

// ServiceRegistration is advertised by a worker only when explicitly opted in.
type ServiceRegistration struct {
	Name           string          `json:"name"`
	WorkerID       string          `json:"worker_id,omitempty"`
	EnabledByOwner bool            `json:"enabled_by_owner"`
	EndpointURL    string          `json:"endpoint_url"`
	HealthStatus   string          `json:"health_status"` // healthy, draining, unhealthy, stopped
	LastCheckAt    *time.Time      `json:"last_check_at,omitempty"`
	DrainWindowSec int             `json:"drain_window_sec"`
	Metadata       json.RawMessage `json:"metadata,omitempty"`
}

// ServiceView aggregates replicas for a named live service and flags single-replica outage risk.
type ServiceView struct {
	Name                 string                `json:"name"`
	EnabledReplicas      int                   `json:"enabled_replicas"`
	HealthyReplicas      int                   `json:"healthy_replicas"`
	DrainingReplicas     int                   `json:"draining_replicas"`
	SingleReplicaWarning bool                  `json:"single_replica_warning"`
	WarningMessage       string                `json:"warning_message,omitempty"`
	Replicas             []ServiceRegistration `json:"replicas"`
}

// AuditEvent records security-relevant coordinator and worker events.
type AuditEvent struct {
	ID         int64           `json:"id"`
	Timestamp  time.Time       `json:"timestamp"`
	Actor      string          `json:"actor"`
	Action     string          `json:"action"`
	TargetType string          `json:"target_type"`
	TargetID   string          `json:"target_id"`
	Details    json.RawMessage `json:"details,omitempty"`
}

// PairingTokenInfo describes a short-lived one-time pairing token returned to admins.
type PairingTokenInfo struct {
	Token     string    `json:"token"`
	Label     string    `json:"label"`
	ExpiresAt time.Time `json:"expires_at"`
}

// PairRequest is sent by a worker presenting a one-time token and CSR.
type PairRequest struct {
	Token      string `json:"token"`
	WorkerName string `json:"worker_name"`
	Hostname   string `json:"hostname"`
	OS         string `json:"os"`
	Arch       string `json:"arch"`
	CSRPEM     string `json:"csr_pem"`
}

// PairResponse returns the CA-signed client certificate and assigned worker ID.
type PairResponse struct {
	WorkerID      string `json:"worker_id"`
	CertSerial    string `json:"cert_serial"`
	ClientCertPEM string `json:"client_cert_pem"`
	CACertPEM     string `json:"ca_cert_pem"`
	CAFingerprint string `json:"ca_fingerprint"`
}

// HeartbeatRequest conveys live capabilities, consent state, idle telemetry, and opted-in services.
type HeartbeatRequest struct {
	Status       WorkerStatus          `json:"status"`
	Capabilities CapabilityRecord      `json:"capabilities"`
	Consent      ConsentConfig         `json:"consent"`
	Idle         IdleSnapshot          `json:"idle"`
	Services     []ServiceRegistration `json:"services,omitempty"`
}

// HeartbeatResponse instructs the worker whether to continue or respect coordinator state.
type HeartbeatResponse struct {
	ServerTime time.Time `json:"server_time"`
	WorkerID   string    `json:"worker_id"`
	OK         bool      `json:"ok"`
	Message    string    `json:"message,omitempty"`
}

// PollResponse returns either a leased job or empty when none matched.
type PollResponse struct {
	Assigned bool   `json:"assigned"`
	Job      *Job   `json:"job,omitempty"`
	Lease    *Lease `json:"lease,omitempty"`
}

// LeaseHeartbeatRequest reports active progress, optional checkpoint, and recent log lines.
type LeaseHeartbeatRequest struct {
	Progress   int             `json:"progress"`
	Checkpoint json.RawMessage `json:"checkpoint,omitempty"`
	Logs       []LogChunk      `json:"logs,omitempty"`
}

// LeaseHeartbeatResponse confirms the lease remains valid and returns its extended expiration.
type LeaseHeartbeatResponse struct {
	Active    bool      `json:"active"`
	ExpiresAt time.Time `json:"expires_at"`
	Cancel    bool      `json:"cancel,omitempty"`
}

// YieldRequest reports cooperative or hard-preempted release of a lease.
type YieldRequest struct {
	Reason     string          `json:"reason"`
	Checkpoint json.RawMessage `json:"checkpoint,omitempty"`
	Logs       []LogChunk      `json:"logs,omitempty"`
}

// FailRequest reports execution failure on a lease.
type FailRequest struct {
	Error     string     `json:"error"`
	Retryable bool       `json:"retryable"`
	Logs      []LogChunk `json:"logs,omitempty"`
}

// CompleteRequest submits the verified output manifest for atomic promotion.
type CompleteRequest struct {
	Manifest *OutputManifest `json:"manifest"`
	Logs     []LogChunk      `json:"logs,omitempty"`
}

// LocalIPCRequest is exchanged over Unix socket (Linux) or Named Pipe (Windows).
type LocalIPCRequest struct {
	Action      string `json:"action"` // status, pause, resume, revoke, report_idle, simulate_activity
	IdleSeconds int    `json:"idle_seconds,omitempty"`
	UserActive  bool   `json:"user_active,omitempty"`
	Source      string `json:"source,omitempty"`
	Reason      string `json:"reason,omitempty"`
	ForceLocal  bool   `json:"force_local,omitempty"`
}

// LocalIPCResponse returns worker local control status to the tray helper / CLI.
type LocalIPCResponse struct {
	OK                 bool          `json:"ok"`
	Message            string        `json:"message,omitempty"`
	WorkerID           string        `json:"worker_id,omitempty"`
	Status             WorkerStatus  `json:"status,omitempty"`
	Paused             bool          `json:"paused"`
	OptedIn            bool          `json:"opted_in"`
	ActiveJobID        string        `json:"active_job_id,omitempty"`
	Finalizing         bool          `json:"finalizing,omitempty"`
	Idle               *IdleSnapshot `json:"idle,omitempty"`
	CoordinatorRevoked bool          `json:"coordinator_revoked,omitempty"`
	Error              string        `json:"error,omitempty"`
}

// QueueFamilyRollup summarizes jobs by workload family and lifecycle phase.
type QueueFamilyRollup struct {
	Running    int `json:"running"`
	Waiting    int `json:"waiting"`
	Publishing int `json:"publishing"`
	Completed  int `json:"completed"`
	Failed     int `json:"failed"`
}

// ClusterStatus summarizes coordinator health for the dashboard and CLI.
type ClusterStatus struct {
	Project               string                       `json:"project"`
	ServerTime            time.Time                    `json:"server_time"`
	CAFingerprint         string                       `json:"ca_fingerprint"`
	WorkersTotal          int                          `json:"workers_total"`
	WorkersIdle           int                          `json:"workers_idle"`
	WorkersBusy           int                          `json:"workers_busy"`
	WorkersPaused         int                          `json:"workers_paused"`
	WorkersRevoked        int                          `json:"workers_revoked"`
	JobsQueued            int                          `json:"jobs_queued"`
	JobsRunning           int                          `json:"jobs_running"`
	JobsCompleted         int                          `json:"jobs_completed"`
	JobsFailed            int                          `json:"jobs_failed"`
	FamilyQueueRollups    map[string]QueueFamilyRollup `json:"family_queue_rollups,omitempty"`
	WorkerSlotsTotal      int                          `json:"worker_slots_total"`
	WorkerSlotsUsed       int                          `json:"worker_slots_used"`
	RetentionDays         int                          `json:"retention_days"`
	ExecutionPolicy       ExecutionPolicy              `json:"execution_policy"`
	RemoteFallbackSec     int                          `json:"remote_fallback_sec"`
	LocalWorkerEnabled    bool                         `json:"local_worker_enabled"`
	SingleReplicaWarnings []ServiceView                `json:"single_replica_warnings,omitempty"`
}

// SubmitJobRequest defines the admin API payload for enqueueing a job.
type SubmitJobRequest struct {
	Family       WorkloadFamily   `json:"family"`
	Adapter      string           `json:"adapter,omitempty"`
	Name         string           `json:"name"`
	Spec         json.RawMessage  `json:"spec"`
	Requirements *JobRequirements `json:"requirements,omitempty"`
	RetryPolicy  *RetryPolicy     `json:"retry_policy,omitempty"`
}

// InventoryDocument models the Phase 0 inventory JSON template for validation.
type InventoryDocument struct {
	SchemaVersion   string `json:"schema_version"`
	Project         string `json:"project"`
	Phase           string `json:"phase"`
	LANSubnet       string `json:"lan_subnet"`
	CoordinatorHost struct {
		Hostname    string `json:"hostname"`
		OS          string `json:"os"`
		Arch        string `json:"arch"`
		LANIP       string `json:"lan_ip"`
		MTLSPort    int    `json:"mtls_port"`
		AdminListen string `json:"admin_listen"`
		SQLitePath  string `json:"sqlite_path"`
	} `json:"coordinator_host"`
	Devices []struct {
		Name            string        `json:"name"`
		OS              string        `json:"os"`
		Arch            string        `json:"arch"`
		Role            string        `json:"role"`
		CPUCores        int           `json:"cpu_cores"`
		RAMMB           int           `json:"ram_mb"`
		FreeDiskMB      int           `json:"free_disk_mb"`
		Workloads       []string      `json:"workloads_allowed"`
		ConsentDefaults ConsentConfig `json:"consent_defaults"`
	} `json:"devices"`
	SharedStorageMounts []struct {
		LogicalName string `json:"logical_name"`
		URI         string `json:"uri"`
		Protocol    string `json:"protocol"`
		WindowsPath string `json:"windows_path"`
		LinuxPath   string `json:"linux_path"`
	} `json:"shared_storage_mounts"`
	RetentionPolicy struct {
		Metadata           string `json:"metadata"`
		LogsDays           int    `json:"logs_days"`
		WorkerCacheQuotaMB int    `json:"worker_cache_quota_mb"`
	} `json:"retention_policy"`
}
