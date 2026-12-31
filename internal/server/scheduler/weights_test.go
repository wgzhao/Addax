package scheduler

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

func TestNormalizeNodeWeights(t *testing.T) {
	canon, m, err := NormalizeNodeWeights("   ")
	if err != nil || canon != "{}" || len(m) != 0 {
		t.Fatalf("empty input expected {}, got %q %+v err=%v", canon, m, err)
	}

	canon, m, err = NormalizeNodeWeights(`{"worker-b": 0.5, "worker-a": 1, "worker-c": 0}`)
	if err != nil {
		t.Fatalf("valid weights failed: %v", err)
	}
	if canon != `{"worker-a":1,"worker-b":0.5,"worker-c":0}` {
		t.Fatalf("expected sorted canonical JSON, got %q", canon)
	}
	if m["worker-b"] != 0.5 || m["worker-c"] != 0 {
		t.Fatalf("unexpected parsed map: %+v", m)
	}

	for _, bad := range []string{
		`not-json`,
		`[0.5]`,
		`{"": 0.5}`,
		`{"node-a": "0.5"}`,
		`{"node-a": true}`,
		`{"node-a": -0.1}`,
		`{"node-a": 1.1}`,
		`{"node-a": null}`,
	} {
		if _, _, err := NormalizeNodeWeights(bad); err == nil {
			t.Errorf("expected error for invalid NODE_WEIGHTS %q", bad)
		}
	}
}

func TestEffectiveWorkerSlots(t *testing.T) {
	cases := []struct {
		base   int
		weight float64
		want   int
	}{
		{0, 0.5, 0},
		{10, 1.0, 10},
		{10, 0.5, 5},
		{10, 0.39, 3},
		{10, 0.0, 1},
		{10, -1.0, 1},
		{10, 2.0, 10},
	}
	for _, tc := range cases {
		if got := EffectiveWorkerSlots(tc.base, tc.weight); got != tc.want {
			t.Errorf("EffectiveWorkerSlots(%d, %v) = %d, want %d", tc.base, tc.weight, got, tc.want)
		}
	}
}

func TestSelectWorkerAppliesNodeWeightsAndLoadRatio(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "weights.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	sched := New(st, "", nil)
	defer sched.Close()

	sched.mu.Lock()
	sched.workers["w-a"] = &workerConn{info: WorkerInfo{WorkerID: "w-a", Hostname: "host-a", MaxSlots: 10, ActiveSlots: 2}}
	sched.workers["w-b"] = &workerConn{info: WorkerInfo{WorkerID: "w-b", Hostname: "host-b", MaxSlots: 4, ActiveSlots: 1}}
	sched.mu.Unlock()
	defer func() {
		sched.mu.Lock()
		clear(sched.workers)
		sched.mu.Unlock()
	}()

	ctx := context.Background()
	now := time.Now().UnixMilli()
	// host-a has weight 0.2 -> effectiveSlots=2, so activeSlots=2 means full!
	// host-b has weight 1.0 -> effectiveSlots=4, activeSlots=1 -> selected.
	if err := st.UpsertSysItem(ctx, &store.SysItem{
		DictCode:  store.DictCodeSystemConfig,
		ItemKey:   store.SettingNodeWeights,
		ItemValue: `{"host-a":0.2}`,
		UpdatedAt: now,
	}); err != nil {
		t.Fatalf("upsert NODE_WEIGHTS: %v", err)
	}
	sched.InvalidateConcurrencyConfig()

	workers := sched.ListWorkers()
	if workers[0].WorkerID != "w-a" || workers[0].Weight != 0.2 || workers[0].EffectiveSlots != 2 {
		t.Fatalf("unexpected w-a info: %+v", workers[0])
	}
	if workers[1].WorkerID != "w-b" || workers[1].Weight != 1.0 || workers[1].EffectiveSlots != 4 {
		t.Fatalf("unexpected w-b info: %+v", workers[1])
	}

	picked, err := sched.selectWorker(nil, true)
	if err != nil || picked.info.WorkerID != "w-b" {
		t.Fatalf("expected w-b when w-a hits weighted limit, got %+v err=%v", picked, err)
	}

	// Raise host-a weight to 1.0 -> load ratio w-a (2/10=20%) < w-b (1/4=25%) -> picks w-a.
	if err := st.UpsertSysItem(ctx, &store.SysItem{
		DictCode:  store.DictCodeSystemConfig,
		ItemKey:   store.SettingNodeWeights,
		ItemValue: `{"host-a":1.0}`,
		UpdatedAt: now + 1,
	}); err != nil {
		t.Fatalf("update NODE_WEIGHTS: %v", err)
	}
	sched.InvalidateConcurrencyConfig()

	picked, err = sched.selectWorker(nil, true)
	if err != nil || picked.info.WorkerID != "w-a" {
		t.Fatalf("expected w-a with lower load ratio (2/10 < 1/4), got %+v err=%v", picked, err)
	}

	// WorkerID fallback when hostname is not matched.
	if err := st.UpsertSysItem(ctx, &store.SysItem{
		DictCode:  store.DictCodeSystemConfig,
		ItemKey:   store.SettingNodeWeights,
		ItemValue: `{"w-a":0.2}`,
		UpdatedAt: now + 2,
	}); err != nil {
		t.Fatalf("update NODE_WEIGHTS by workerId: %v", err)
	}
	sched.InvalidateConcurrencyConfig()
	picked, err = sched.selectWorker(nil, true)
	if err != nil || picked.info.WorkerID != "w-b" {
		t.Fatalf("expected w-b when w-a throttled by workerId, got %+v err=%v", picked, err)
	}
}
