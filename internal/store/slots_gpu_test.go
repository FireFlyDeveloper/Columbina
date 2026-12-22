package store

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"columbina/internal/types"
)

func TestClaimNextLeaseExcludesConcurrentGPUJobs(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	now := time.Now().UTC()
	tok, err := st.CreatePairingToken("test", time.Minute, now)
	if err != nil {
		t.Fatal(err)
	}
	w := &types.Worker{ID: "worker", Name: "worker", Hostname: "test", OS: "linux", Arch: "amd64", CertSerial: "serial", CertPEM: "pem"}
	if err := st.ConsumePairingTokenAndCreateWorker(tok.Token, w, now); err != nil {
		t.Fatal(err)
	}
	consent, _ := json.Marshal(types.ConsentConfig{MaxConcurrentJobs: 3})
	if _, err := st.db.Exec(`UPDATE workers SET consent_json=? WHERE id=?`, string(consent), w.ID); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		job := &types.Job{ID: fmt.Sprintf("gpu-%d", i), Family: types.FamilyCIDev, Name: "gpu", Spec: json.RawMessage(`{}`), Requirements: types.JobRequirements{RequireGPU: true}}
		if err := st.CreateJob(job, now); err != nil {
			t.Fatal(err)
		}
	}
	l, _, err := st.ClaimNextLeaseWithCapacity(w.ID, func(*types.Job) bool { return true }, now)
	if err != nil || l == nil {
		t.Fatalf("first GPU claim: %v", err)
	}
	l, _, err = st.ClaimNextLeaseWithCapacity(w.ID, func(*types.Job) bool { return true }, now)
	if err != nil {
		t.Fatal(err)
	}
	if l != nil {
		t.Fatal("second GPU job was assigned to same worker")
	}
}
