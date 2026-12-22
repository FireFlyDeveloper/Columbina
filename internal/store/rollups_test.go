package store

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"columbina/internal/types"
)

func TestQueueFamilyRollupsSeparateRunningWaitingAndPublishing(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "rollups.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	now := time.Now().UTC()
	for _, tc := range []struct {
		id     string
		family types.WorkloadFamily
		status types.JobStatus
	}{
		{"wait-a", types.FamilyAI, types.JobQueued},
		{"wait-b", types.FamilyAI, types.JobQueued},
		{"run-a", types.FamilyAI, types.JobRunning},
		{"pub-a", types.FamilyMedia, types.JobPromoting},
	} {
		job := &types.Job{ID: tc.id, Family: tc.family, Name: tc.id, Status: types.JobQueued, Spec: json.RawMessage(`{}`)}
		if err := st.CreateJob(job, now); err != nil {
			t.Fatal(err)
		}
		if tc.status != types.JobQueued {
			if _, err := st.db.Exec(`UPDATE jobs SET status=? WHERE id=?`, string(tc.status), tc.id); err != nil {
				t.Fatal(err)
			}
		}
	}
	got, err := st.QueueFamilyRollups()
	if err != nil {
		t.Fatal(err)
	}
	if got[string(types.FamilyAI)] != (types.QueueFamilyRollup{Waiting: 2, Running: 1}) {
		t.Fatalf("AI rollup = %+v", got[string(types.FamilyAI)])
	}
	if got[string(types.FamilyMedia)] != (types.QueueFamilyRollup{Publishing: 1}) {
		t.Fatalf("media rollup = %+v", got[string(types.FamilyMedia)])
	}
}
