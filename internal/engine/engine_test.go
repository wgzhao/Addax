package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/config"
	"github.com/wgzhao/addax/internal/spi"
)

type mockReaderParam struct {
	Splits       int `json:"splits"`
	RowsPerSplit int `json:"rowsPerSplit"`
	BatchSize    int `json:"batchSize"`
	DelayMs      int `json:"delayMs"`
}

type mockReader struct {
	param  mockReaderParam
	schema *columnar.Schema
}

func (r *mockReader) Init(raw json.RawMessage) error {
	r.param = mockReaderParam{Splits: 4, RowsPerSplit: 100, BatchSize: 25}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &r.param); err != nil {
			return err
		}
	}
	r.schema = &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
			{Name: "payload", Type: columnar.TypeString},
		},
	}
	return nil
}

func (r *mockReader) Schema() *columnar.Schema { return r.schema }

func (r *mockReader) Plan(_ int) ([]spi.Split, error) {
	splits := make([]spi.Split, r.param.Splits)
	for i := range r.param.Splits {
		payload, _ := json.Marshal(map[string]int{"idx": i})
		splits[i] = spi.Split{
			ID:      fmt.Sprintf("split-%03d", i),
			Payload: payload,
		}
	}
	return splits, nil
}

func (r *mockReader) ReadSplit(ctx context.Context, sp spi.Split, pool *columnar.BoundedPool, sink spi.BatchSink) error {
	var p struct {
		Idx int `json:"idx"`
	}
	_ = json.Unmarshal(sp.Payload, &p)

	batchSize := r.param.BatchSize
	if batchSize <= 0 {
		batchSize = pool.BatchSize()
	}

	remaining := r.param.RowsPerSplit
	seq := int64(p.Idx * r.param.RowsPerSplit)
	for remaining > 0 {
		if r.param.DelayMs > 0 {
			select {
			case <-time.After(time.Duration(r.param.DelayMs) * time.Millisecond):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		b, err := pool.Acquire(ctx)
		if err != nil {
			return err
		}
		n := min(remaining, batchSize)
		for range n {
			b.Columns[0].AppendInt64(seq)
			b.Columns[1].AppendString("0123456789abcdef") // 16 bytes
			seq++
		}
		b.SplitID = sp.ID
		b.NumRows = n
		b.RecomputeBytes()
		if err := sink.Send(ctx, b); err != nil {
			pool.Release(b)
			return err
		}
		remaining -= n
	}
	return nil
}

func (r *mockReader) Close() error { return nil }

type mockWriterState struct {
	mu           sync.Mutex
	writtenRows  map[int64]int
	failEveryN   int64
	failOnSplit  string
	batchCounter atomic.Int64
	committed    []string
}

var (
	mockWriterMu     sync.Mutex
	mockWriterStates = map[string]*mockWriterState{}
)

func newMockWriterState(id string) *mockWriterState {
	st := &mockWriterState{writtenRows: make(map[int64]int)}
	mockWriterMu.Lock()
	mockWriterStates[id] = st
	mockWriterMu.Unlock()
	return st
}

func getMockWriterState(id string) *mockWriterState {
	mockWriterMu.Lock()
	defer mockWriterMu.Unlock()
	return mockWriterStates[id]
}

type mockWriterParam struct {
	StateKey string `json:"stateKey"`
}

type mockWriter struct {
	state *mockWriterState
}

func (w *mockWriter) Init(raw json.RawMessage, _ string) error {
	var p mockWriterParam
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &p); err != nil {
			return err
		}
	}
	if p.StateKey != "" {
		w.state = getMockWriterState(p.StateKey)
	}
	if w.state == nil {
		w.state = &mockWriterState{writtenRows: make(map[int64]int)}
	}
	return nil
}

func (w *mockWriter) Prepare(context.Context, *columnar.Schema) error { return nil }

func (w *mockWriter) OpenSplit(_ context.Context, splitID string) (spi.SplitWriter, error) {
	return &mockSplitWriter{splitID: splitID, state: w.state}, nil
}

func (w *mockWriter) CommitJob(_ context.Context, splitIDs []string) error {
	w.state.mu.Lock()
	defer w.state.mu.Unlock()
	w.state.committed = append([]string(nil), splitIDs...)
	return nil
}

func (w *mockWriter) Close() error { return nil }

type mockSplitWriter struct {
	splitID string
	state   *mockWriterState
	staged  []int64
}

func (sw *mockSplitWriter) WriteBatch(_ context.Context, b *columnar.Batch) error {
	if sw.state.failOnSplit != "" && sw.splitID == sw.state.failOnSplit {
		return errors.New("injected split failure")
	}
	idx := sw.state.batchCounter.Add(1)
	if sw.state.failEveryN > 0 && idx%sw.state.failEveryN == 0 {
		return errors.New("injected dirty batch")
	}
	for i := range b.NumRows {
		sw.staged = append(sw.staged, b.Columns[0].Int64s[i])
	}
	return nil
}

func (sw *mockSplitWriter) Commit(_ context.Context) error {
	sw.state.mu.Lock()
	defer sw.state.mu.Unlock()
	for _, id := range sw.staged {
		sw.state.writtenRows[id]++
	}
	sw.staged = nil
	return nil
}

func (sw *mockSplitWriter) Abort(_ context.Context) error {
	sw.staged = nil
	return nil
}

func init() {
	spi.RegisterReader("testmockreader", func() spi.Reader { return &mockReader{} })
	spi.RegisterWriter("testmockwriter", func() spi.Writer { return &mockWriter{} })
}

func makeMockJobConfig(stateKey string, rParam mockReaderParam, setting config.SettingSpec) *config.JobConfig {
	rb, _ := json.Marshal(rParam)
	wb, _ := json.Marshal(mockWriterParam{StateKey: stateKey})
	return &config.JobConfig{
		Job: config.JobSpec{
			Setting: setting,
			Content: config.ContentList{
				{
					Reader: config.PluginSpec{Name: "testmockreader", Parameter: rb},
					Writer: config.PluginSpec{Name: "testmockwriter", Parameter: wb},
				},
			},
		},
	}
}

func TestEngineRunCheckDryRunAndProgress(t *testing.T) {
	st := newMockWriterState("run-basic")
	cfg := makeMockJobConfig("run-basic", mockReaderParam{
		Splits: 4, RowsPerSplit: 40, BatchSize: 10, DelayMs: 15,
	}, config.SettingSpec{
		Parallelism: 2,
	})

	if err := Check(cfg, "chk-1"); err != nil {
		t.Fatalf("Check failed: %v", err)
	}
	dry, err := DryRun(cfg, "dry-1")
	if err != nil {
		t.Fatalf("DryRun failed: %v", err)
	}
	if len(dry.Splits) != 4 || len(dry.Schema.Fields) != 2 {
		t.Fatalf("unexpected DryRun result: %+v", dry)
	}

	var logBuf bytes.Buffer
	stats, err := Run(context.Background(), cfg, Options{
		BatchSize:      10,
		ReportInterval: 25 * time.Millisecond,
		LogWriter:      &logBuf,
	})
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if stats.TotalRows != 160 || stats.FailedRows != 0 || stats.ExecutedSplits != 4 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if len(st.writtenRows) != 160 {
		t.Fatalf("written unique rows = %d, want 160", len(st.writtenRows))
	}
	if !strings.Contains(logBuf.String(), "progress") ||
		!strings.Contains(logBuf.String(), ":: Addax version ::") ||
		!strings.Contains(logBuf.String(), "Job start  at") ||
		!strings.Contains(logBuf.String(), "waitWriter=") ||
		!strings.Contains(logBuf.String(), "waitReader=") ||
		!strings.Contains(logBuf.String(), "Wait writer") ||
		!strings.Contains(logBuf.String(), "Wait reader") {
		t.Fatalf("expected banner/progress/summary/wait-time log output, got: %q", logBuf.String())
	}
	if stats.WaitReaderTime <= 0 {
		t.Fatalf("expected positive WaitReaderTime with slow reader, got %v", stats.WaitReaderTime)
	}
}

func TestEngineSpeedRateLimit(t *testing.T) {
	newMockWriterState("rate-limit")
	// 200 rows at 400 rows/s (initial 1s burst = 400, so use 600 rows at 400 rows/s => wait >= 0.5s).
	cfg := makeMockJobConfig("rate-limit", mockReaderParam{
		Splits: 2, RowsPerSplit: 300, BatchSize: 50,
	}, config.SettingSpec{
		Parallelism: 2,
		RateLimit:   config.RateLimitConfig{RowsPerSec: 400},
	})

	start := time.Now()
	stats, err := Run(context.Background(), cfg, Options{
		BatchSize:      50,
		ReportInterval: -1,
	})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Run with rate limit failed: %v", err)
	}
	if stats.TotalRows != 600 {
		t.Fatalf("TotalRows = %d, want 600", stats.TotalRows)
	}
	// 600 rows with 400/s rate and 400 initial burst requires >= 0.5s.
	if elapsed < 350*time.Millisecond {
		t.Fatalf("rate limiter did not throttle: elapsed=%v", elapsed)
	}
}

func TestEngineErrorLimitDefaultFailFastAndTolerance(t *testing.T) {
	// 1. Default (no errorLimit): Fail-Fast immediately.
	st1 := newMockWriterState("err-failfast")
	st1.failEveryN = 2
	cfg1 := makeMockJobConfig("err-failfast", mockReaderParam{
		Splits: 1, RowsPerSplit: 40, BatchSize: 10,
	}, config.SettingSpec{Parallelism: 1})
	if _, err := Run(context.Background(), cfg1, Options{BatchSize: 10, ReportInterval: -1}); err == nil {
		t.Fatal("expected Fail-Fast error when errorLimit is unset")
	}

	// 2. Tolerate up to 20 dirty rows (4 batches of 10 rows, 2 batches fail => 20 failed rows, passes).
	st2 := newMockWriterState("err-tolerate")
	st2.failEveryN = 2
	limit20 := int64(20)
	cfg2 := makeMockJobConfig("err-tolerate", mockReaderParam{
		Splits: 1, RowsPerSplit: 40, BatchSize: 10,
	}, config.SettingSpec{
		Parallelism: 1,
		ErrorLimit:  config.ErrorLimitSpec{Record: &limit20},
	})
	stats2, err := Run(context.Background(), cfg2, Options{BatchSize: 10, ReportInterval: -1})
	if err != nil {
		t.Fatalf("expected run within errorLimit.record to succeed, got: %v", err)
	}
	if stats2.TotalRows != 20 || stats2.FailedRows != 20 {
		t.Fatalf("stats2 = rows:%d failed:%d, want 20/20", stats2.TotalRows, stats2.FailedRows)
	}

	// 3. Exceed errorLimit.record (limit=10, 20 fail => error).
	st3 := newMockWriterState("err-exceed-rec")
	st3.failEveryN = 2
	limit10 := int64(10)
	cfg3 := makeMockJobConfig("err-exceed-rec", mockReaderParam{
		Splits: 1, RowsPerSplit: 40, BatchSize: 10,
	}, config.SettingSpec{
		Parallelism: 1,
		ErrorLimit:  config.ErrorLimitSpec{Record: &limit10},
	})
	if _, err := Run(context.Background(), cfg3, Options{BatchSize: 10, ReportInterval: -1}); err == nil {
		t.Fatal("expected error when dirty records exceed errorLimit.record")
	}

	// 4. Exceed errorLimit.percentage (50% failed > 0.25 => error).
	st4 := newMockWriterState("err-exceed-pct")
	st4.failEveryN = 2
	pct25 := 0.25
	cfg4 := makeMockJobConfig("err-exceed-pct", mockReaderParam{
		Splits: 1, RowsPerSplit: 40, BatchSize: 10,
	}, config.SettingSpec{
		Parallelism: 1,
		ErrorLimit:  config.ErrorLimitSpec{Percentage: &pct25},
	})
	if _, err := Run(context.Background(), cfg4, Options{BatchSize: 10, ReportInterval: -1}); err == nil {
		t.Fatal("expected error when dirty percentage exceeds errorLimit.percentage")
	}
}

func TestEngineResumeIdempotencyAfterMidJobFailure(t *testing.T) {
	stateDir := t.TempDir()
	st := newMockWriterState("resume-test")
	// Fail on split-002 during the first attempt (channel=1 ensures split-000 & split-001 commit first).
	st.failOnSplit = "split-002"

	cfg := makeMockJobConfig("resume-test", mockReaderParam{
		Splits: 4, RowsPerSplit: 50, BatchSize: 25,
	}, config.SettingSpec{
		Parallelism: 1,
	})

	opts := Options{
		JobID:            "resume-job-1",
		StateDir:         stateDir,
		EnableCheckpoint: true,
		Resume:           false,
		BatchSize:        25,
		ReportInterval:   -1,
	}
	if _, err := Run(context.Background(), cfg, opts); err == nil {
		t.Fatal("expected first run to fail on split-002")
	}

	// Clear injected fault and resume.
	st.failOnSplit = ""
	opts.Resume = true
	stats, err := Run(context.Background(), cfg, opts)
	if err != nil {
		t.Fatalf("resumed run failed: %v", err)
	}
	if !stats.ResumedFromDisk {
		t.Fatal("expected ResumedFromDisk=true")
	}
	if stats.SkippedSplits != 2 || stats.ExecutedSplits != 2 {
		t.Fatalf("splits: skipped=%d executed=%d, want 2/2", stats.SkippedSplits, stats.ExecutedSplits)
	}

	// Verify exact-once idempotency: all 200 row IDs written exactly once (no loss, no duplicate).
	if len(st.writtenRows) != 200 {
		t.Fatalf("unique written rows = %d, want 200", len(st.writtenRows))
	}
	for id := int64(0); id < 200; id++ {
		if cnt := st.writtenRows[id]; cnt != 1 {
			t.Fatalf("row id %d written %d times, want 1", id, cnt)
		}
	}
}

func TestEstimateBatchKBAndCalcPoolSlots(t *testing.T) {
	narrow := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
		},
	}
	mixed := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
			{Name: "score", Type: columnar.TypeDouble},
			{Name: "active", Type: columnar.TypeBool},
			{Name: "dt", Type: columnar.TypeDate},
			{Name: "ts", Type: columnar.TypeTimestamp},
			{Name: "tstz", Type: columnar.TypeTimestampTZ},
			{Name: "name", Type: columnar.TypeString},
			{Name: "raw", Type: columnar.TypeBytes},
		},
	}
	wide := &columnar.Schema{
		Fields: make([]columnar.Field, 10),
	}
	for i := range wide.Fields {
		wide.Fields[i] = columnar.Field{Name: fmt.Sprintf("c%d", i), Type: columnar.TypeString}
	}

	if got := estimateBatchKB(narrow, 4096); got != 64 {
		t.Fatalf("narrow 4096 rows: got %d KB, want 64 KB floor", got)
	}
	// mixed = 5*8 + 1 + 2*64 = 169 B/row; 169 * 4096 = 692224 B = 676 KB.
	if got := estimateBatchKB(mixed, 4096); got != 676 {
		t.Fatalf("mixed 4096 rows: got %d KB, want 676 KB", got)
	}
	// wide = 10*64 = 640 B/row; 640 * 4096 = 2621440 B = 2560 KB.
	if got := estimateBatchKB(wide, 4096); got != 2560 {
		t.Fatalf("wide 4096 rows: got %d KB, want 2560 KB", got)
	}
	// nil schema falls back to 64 B/row -> 256 KB for 4096 rows.
	if got := estimateBatchKB(nil, 4096); got != 256 {
		t.Fatalf("nil schema 4096 rows: got %d KB, want 256 KB", got)
	}

	// Small MaxMemoryMB caps wide schema below concurrency*2 when no transformer is active.
	if got := calcPoolSlots(wide, 4, 4096, 8, false); got != 3 {
		t.Fatalf("wide 8MB concurrency=4 no-tx: got %d slots, want 3", got)
	}
	// Tiny MaxMemoryMB never drops below 2 slots (deadlock safety).
	if got := calcPoolSlots(wide, 4, 4096, 1, false); got != 2 {
		t.Fatalf("wide 1MB concurrency=4 no-tx: got %d slots, want 2", got)
	}
	// With transformer enabled, keep at least concurrency*2 slots.
	if got := calcPoolSlots(wide, 4, 4096, 8, true); got != 8 {
		t.Fatalf("wide 8MB concurrency=4 with-tx: got %d slots, want 8", got)
	}
	// Generous MaxMemoryMB uses concurrency*4.
	if got := calcPoolSlots(narrow, 4, 4096, 64, false); got != 16 {
		t.Fatalf("narrow 64MB concurrency=4: got %d slots, want 16", got)
	}
}

func TestApplyMemoryLimit(t *testing.T) {
	orig := debug.SetMemoryLimit(-1)
	defer debug.SetMemoryLimit(orig)

	t.Setenv("GOMEMLIMIT", "")
	restore := applyMemoryLimit(128)
	if got := debug.SetMemoryLimit(-1); got != 128<<20 {
		restore()
		t.Fatalf("SetMemoryLimit = %d, want %d", got, int64(128<<20))
	}
	restore()
	if got := debug.SetMemoryLimit(-1); got != orig {
		t.Fatalf("after restore, SetMemoryLimit = %d, want %d", got, orig)
	}

	// Floor enforcement avoids pathological GC thrashing for tiny caps.
	restoreFloor := applyMemoryLimit(1)
	if got := debug.SetMemoryLimit(-1); got != minGoMemoryLimitBytes {
		restoreFloor()
		t.Fatalf("floor SetMemoryLimit = %d, want %d", got, minGoMemoryLimitBytes)
	}
	restoreFloor()

	// Explicit GOMEMLIMIT env var takes precedence.
	t.Setenv("GOMEMLIMIT", "256MiB")
	restoreEnv := applyMemoryLimit(64)
	if got := debug.SetMemoryLimit(-1); got != orig {
		restoreEnv()
		t.Fatalf("expected GOMEMLIMIT env to skip SetMemoryLimit, got %d want %d", got, orig)
	}
	restoreEnv()
}

func TestErrorTrackerDirtyWarnLogCapping(t *testing.T) {
	var buf bytes.Buffer
	logger := newJobLogger(&buf, LevelInfo, false)
	limit := int64(100)
	et := newErrorTracker(config.ErrorLimitSpec{Record: &limit}, logger)

	totalCalls := int(maxDirtyWarnLogs) + 10
	for i := range totalCalls {
		if err := et.recordFailure(2, fmt.Errorf("bad row %d", i)); err != nil {
			t.Fatalf("call %d: unexpected error within limit: %v", i, err)
		}
	}
	wantFailed := int64(totalCalls * 2)
	if got := et.failed.Load(); got != wantFailed {
		t.Fatalf("failed count = %d, want %d", got, wantFailed)
	}

	rawLines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(rawLines) != int(maxDirtyWarnLogs) {
		t.Fatalf("warn line count = %d, want %d; output:\n%s", len(rawLines), maxDirtyWarnLogs, buf.String())
	}
	for i, line := range rawLines {
		if !strings.Contains(line, "WARN") || !strings.Contains(line, "tolerated dirty record(s):") {
			t.Fatalf("line %d missing expected WARN content: %q", i, line)
		}
	}
	if !strings.Contains(rawLines[len(rawLines)-1], "further dirty record warnings suppressed") {
		t.Fatalf("last WARN line missing suppression notice: %q", rawLines[len(rawLines)-1])
	}

	// Exceeding errorLimit.record returns an error without emitting an extra tolerated WARN.
	if err := et.recordFailure(50, errors.New("too many")); err == nil || !strings.Contains(err.Error(), "exceeds errorLimit.record") {
		t.Fatalf("expected errorLimit.record exceeded error, got: %v", err)
	}
	if got := strings.Count(buf.String(), "\n"); got != int(maxDirtyWarnLogs) {
		t.Fatalf("line count after limit exceeded = %d, want %d", got, maxDirtyWarnLogs)
	}

	// Nil logger remains safe.
	etNil := newErrorTracker(config.ErrorLimitSpec{Record: &limit}, nil)
	if err := etNil.recordFailure(1, errors.New("no logger")); err != nil {
		t.Fatalf("nil logger recordFailure returned unexpected error: %v", err)
	}

	// Fail-Fast mode returns the original error without logging a tolerated WARN.
	var ffBuf bytes.Buffer
	ffLogger := newJobLogger(&ffBuf, LevelInfo, false)
	etFF := newErrorTracker(config.ErrorLimitSpec{}, ffLogger)
	sentinel := errors.New("fail-fast error")
	if err := etFF.recordFailure(1, sentinel); !errors.Is(err, sentinel) {
		t.Fatalf("fail-fast error = %v, want %v", err, sentinel)
	}
	if ffBuf.Len() != 0 {
		t.Fatalf("expected no WARN log in fail-fast mode, got: %q", ffBuf.String())
	}
}
