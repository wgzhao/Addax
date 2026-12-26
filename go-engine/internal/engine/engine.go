package engine

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wgzhao/addax/go-engine/internal/checkpoint"
	"github.com/wgzhao/addax/go-engine/internal/columnar"
	"github.com/wgzhao/addax/go-engine/internal/config"
	"github.com/wgzhao/addax/go-engine/internal/plugin"
)

type Options struct {
	JobID            string
	StateDir         string
	EnableCheckpoint bool
	Resume           bool
	BatchSize        int
	MaxMemoryMB      int
}

type Stats struct {
	StartTime       time.Time
	EndTime         time.Time
	Duration        time.Duration
	TotalSplits     int
	SkippedSplits   int
	ExecutedSplits  int
	TotalRows       int64
	FailedRows      int64
	TotalBytes      int64
	RowsPerSec      float64
	MBPerSec        float64
	HeapAllocMB     float64
	SysMemMB        float64
	NumGC           uint32
	ResumedFromDisk bool
}

type channelSink struct {
	ch chan<- *columnar.Batch
}

func (s channelSink) Send(ctx context.Context, batch *columnar.Batch) error {
	select {
	case s.ch <- batch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Run executes a single offline batch job using bounded columnar batches,
// dynamic split scheduling (work stealing), and split-level checkpointing.
func Run(ctx context.Context, cfg *config.JobConfig, opts Options) (*Stats, error) {
	start := time.Now()
	content := cfg.Job.Content[0]
	concurrency := cfg.Job.Setting.Speed.Channel
	if concurrency <= 0 {
		concurrency = 1
	}
	if opts.BatchSize <= 0 {
		opts.BatchSize = 4096
	}
	if opts.JobID == "" {
		opts.JobID = fmt.Sprintf("job-%d", start.UnixNano())
	}

	reader, err := plugin.NewReader(content.Reader.Name)
	if err != nil {
		return nil, err
	}
	defer reader.Close()

	writer, err := plugin.NewWriter(content.Writer.Name)
	if err != nil {
		return nil, err
	}
	defer writer.Close()

	if err := reader.Init(content.Reader.Parameter); err != nil {
		return nil, fmt.Errorf("init reader %s: %w", content.Reader.Name, err)
	}
	if err := writer.Init(content.Writer.Parameter, opts.JobID); err != nil {
		return nil, fmt.Errorf("init writer %s: %w", content.Writer.Name, err)
	}

	schema := reader.Schema()
	if err := writer.Prepare(ctx, schema); err != nil {
		return nil, fmt.Errorf("prepare writer %s: %w", content.Writer.Name, err)
	}

	splits, err := reader.Plan(concurrency)
	if err != nil {
		return nil, fmt.Errorf("plan reader splits: %w", err)
	}

	planRecords := make([]checkpoint.SplitRecord, len(splits))
	allSplitIDs := make([]string, len(splits))
	for i, sp := range splits {
		planRecords[i] = checkpoint.SplitRecord{
			ID:      sp.ID,
			Status:  checkpoint.StatusPending,
			Payload: sp.Payload,
		}
		allSplitIDs[i] = sp.ID
	}

	store := checkpoint.NewStore(opts.StateDir, opts.JobID, opts.EnableCheckpoint)
	pendingRecords, resumed, err := store.LoadOrInit(opts.JobID, opts.Resume, planRecords)
	if err != nil {
		return nil, err
	}

	// Size the bounded batch pool from concurrency and optional MaxMemoryMB cap.
	poolSlots := concurrency * 4
	if opts.MaxMemoryMB > 0 {
		// Conservative estimate ~256 KB per 4096-row batch slot.
		estBatchKB := max((opts.BatchSize*64)/1024, 64)
		maxSlots := (opts.MaxMemoryMB * 1024) / estBatchKB
		if maxSlots < concurrency*2 {
			maxSlots = concurrency * 2
		}
		if poolSlots > maxSlots {
			poolSlots = maxSlots
		}
	}
	pool := columnar.NewBoundedPool(schema, poolSlots, opts.BatchSize)

	// Shared dynamic split queue: workers claim splits as they become free.
	splitQueue := make(chan plugin.Split, len(pendingRecords))
	for _, rec := range pendingRecords {
		splitQueue <- plugin.Split{ID: rec.ID, Payload: rec.Payload}
	}
	close(splitQueue)

	workerCount := concurrency
	if len(pendingRecords) < workerCount {
		workerCount = len(pendingRecords)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg        sync.WaitGroup
		errOnce   sync.Once
		firstErr  error
		totalRows atomic.Int64
		totalByte atomic.Int64
	)

	setErr := func(e error) {
		if e == nil {
			return
		}
		errOnce.Do(func() {
			firstErr = e
			cancel()
		})
	}

	for range workerCount {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for sp := range splitQueue {
				if runCtx.Err() != nil {
					return
				}
				rows, bytes, err := executeSplit(runCtx, sp, reader, writer, pool)
				if err != nil {
					setErr(fmt.Errorf("split %s failed: %w", sp.ID, err))
					return
				}
				if err := store.MarkCommitted(sp.ID, rows, bytes); err != nil {
					setErr(fmt.Errorf("checkpoint split %s: %w", sp.ID, err))
					return
				}
				totalRows.Add(rows)
				totalByte.Add(bytes)
			}
		}()
	}

	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}

	if err := writer.CommitJob(ctx, allSplitIDs); err != nil {
		return nil, fmt.Errorf("commit job: %w", err)
	}

	end := time.Now()
	elapsed := end.Sub(start)
	secs := elapsed.Seconds()
	if secs <= 0 {
		secs = 1e-9
	}

	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)

	rows := totalRows.Load()
	bytes := totalByte.Load()
	return &Stats{
		StartTime:       start,
		EndTime:         end,
		Duration:        elapsed,
		TotalSplits:     len(splits),
		SkippedSplits:   len(splits) - len(pendingRecords),
		ExecutedSplits:  len(pendingRecords),
		TotalRows:       rows,
		FailedRows:      0,
		TotalBytes:      bytes,
		RowsPerSec:      float64(rows) / secs,
		MBPerSec:        float64(bytes) / (1024 * 1024) / secs,
		HeapAllocMB:     float64(mem.HeapAlloc) / (1024 * 1024),
		SysMemMB:        float64(mem.Sys) / (1024 * 1024),
		NumGC:           mem.NumGC,
		ResumedFromDisk: resumed,
	}, nil
}

// executeSplit runs a Reader->Writer pipeline for one split with a bounded
// handoff channel so memory stays strictly capped and batches return to the pool.
func executeSplit(
	ctx context.Context,
	sp plugin.Split,
	reader plugin.Reader,
	writer plugin.Writer,
	pool *columnar.BoundedPool,
) (int64, int64, error) {
	sw, err := writer.OpenSplit(ctx, sp.ID)
	if err != nil {
		return 0, 0, err
	}

	batchCh := make(chan *columnar.Batch, 2)
	readErrCh := make(chan error, 1)

	go func() {
		defer close(batchCh)
		readErrCh <- reader.ReadSplit(ctx, sp, pool, channelSink{ch: batchCh})
	}()

	var (
		rows     int64
		bytes    int64
		writeErr error
	)

	for batch := range batchCh {
		if writeErr == nil {
			if err := sw.WriteBatch(ctx, batch); err != nil {
				writeErr = err
			} else {
				rows += int64(batch.NumRows)
				bytes += batch.Bytes
			}
		}
		pool.Release(batch)
	}

	readErr := <-readErrCh
	if writeErr != nil {
		_ = sw.Abort(ctx)
		return 0, 0, writeErr
	}
	if readErr != nil {
		_ = sw.Abort(ctx)
		return 0, 0, readErr
	}
	if err := sw.Commit(ctx); err != nil {
		return 0, 0, err
	}
	return rows, bytes, nil
}
