package checkpoint

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestStoreLifecycleAndResume(t *testing.T) {
	dir := t.TempDir()
	plan := []SplitRecord{
		{ID: "split-0", Status: StatusPending, Payload: json.RawMessage(`{"idx":0}`)},
		{ID: "split-1", Status: StatusPending, Payload: json.RawMessage(`{"idx":1}`)},
		{ID: "split-2", Status: StatusPending, Payload: json.RawMessage(`{"idx":2}`)},
	}

	store := NewStore(dir, "job-1", true)
	pending, resumed, err := store.LoadOrInit("job-1", false, plan)
	if err != nil {
		t.Fatalf("LoadOrInit: %v", err)
	}
	if resumed {
		t.Fatal("expected resumed=false on fresh init")
	}
	if len(pending) != 3 {
		t.Fatalf("pending = %d, want 3", len(pending))
	}

	if err := store.MarkCommitted("split-0", 100, 1024); err != nil {
		t.Fatalf("MarkCommitted split-0: %v", err)
	}
	if err := store.MarkCommitted("split-2", 200, 2048); err != nil {
		t.Fatalf("MarkCommitted split-2: %v", err)
	}
	if err := store.MarkCommitted("missing", 1, 1); err == nil {
		t.Fatal("expected error for unknown split id")
	}

	// Reload with resume=true: only split-1 should remain pending.
	store2 := NewStore(dir, "job-1", true)
	pending2, resumed2, err := store2.LoadOrInit("job-1", true, plan)
	if err != nil {
		t.Fatalf("LoadOrInit resume: %v", err)
	}
	if !resumed2 {
		t.Fatal("expected resumed=true when state file exists")
	}
	if len(pending2) != 1 || pending2[0].ID != "split-1" {
		t.Fatalf("pending2 = %+v, want only split-1", pending2)
	}
}

func TestStoreCorruptStateFileFailsFast(t *testing.T) {
	dir := t.TempDir()
	stateFile := filepath.Join(dir, "job-corrupt.state.json")
	if err := os.WriteFile(stateFile, []byte("{corrupt"), 0o644); err != nil {
		t.Fatal(err)
	}

	store := NewStore(dir, "job-corrupt", true)
	if _, _, err := store.LoadOrInit("job-corrupt", true, nil); err == nil {
		t.Fatal("expected error for corrupt state file")
	}
}

func TestStoreDisabledWritesNoFiles(t *testing.T) {
	dir := t.TempDir()
	plan := []SplitRecord{{ID: "s0", Status: StatusPending}}
	store := NewStore(dir, "job-disabled", false)
	pending, resumed, err := store.LoadOrInit("job-disabled", true, plan)
	if err != nil {
		t.Fatalf("LoadOrInit disabled: %v", err)
	}
	if resumed || len(pending) != 1 {
		t.Fatalf("unexpected disabled result: resumed=%v pending=%d", resumed, len(pending))
	}
	if err := store.MarkCommitted("s0", 10, 80); err != nil {
		t.Fatalf("MarkCommitted disabled: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected no files written when disabled, found %d", len(entries))
	}
}
