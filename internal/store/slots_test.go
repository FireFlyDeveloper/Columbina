package store

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"columbina/internal/types"
)

func TestClaimNextLeaseEnforcesConcurrentSlotsAtomically(t *testing.T) {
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
	consent, _ := json.Marshal(types.ConsentConfig{MaxConcurrentJobs: 2})
	if _, err := st.db.Exec(`UPDATE workers SET consent_json = ? WHERE id = ?`, string(consent), w.ID); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		job := &types.Job{ID: fmt.Sprintf("job-%d", i), Family: types.FamilyCIDev, Name: "test", Spec: json.RawMessage(`{}`)}
		if err := st.CreateJob(job, now); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	results := make(chan *types.Lease, 4)
	errs := make(chan error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			l, _, err := st.ClaimNextLeaseWithCapacity(w.ID, func(*types.Job) bool { return true }, now)
			results <- l
			errs <- err
		}()
	}
	wg.Wait()
	close(results)
	close(errs)
	count := 0
	for lease := range results {
		if lease != nil {
			count++
		}
	}
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if count != 2 {
		t.Fatalf("concurrent claims: got %d leases, want 2", count)
	}
}
