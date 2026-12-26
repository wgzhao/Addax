package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wgzhao/addax/internal/checkpoint"
	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/config"
	"github.com/wgzhao/addax/internal/spi"
	"github.com/wgzhao/addax/internal/transformer"
)

type Options struct {
	JobID            string
	Version          string
	StateDir         string
	EnableCheckpoint bool
	Resume           bool
	BatchSize        int
	MaxMemoryMB      int
	// ReportInterval controls periodic progress logs.
	// Zero inherits cfg.ReportInterval; negative disables periodic reporting.
	ReportInterval time.Duration
	LogWriter      io.Writer
	Quiet          bool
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

// DryRunResult summarizes the planned schema and splits without writing data.
type DryRunResult struct {
	ReaderName string
	WriterName string
	Channel    int
	Schema     *columnar.Schema
	Splits     []spi.Split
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

// Check validates that the configured reader and writer plugins exist and
// initialize cleanly without executing Prepare, Plan, or data transfer.
func Check(cfg *config.JobConfig, jobID string) error {
	if len(cfg.Job.Content) == 0 {
		return fmt.Errorf("job.content must not be empty")
	}
	if jobID == "" {
		jobID = "check"
	}
	content := cfg.Job.Content[0]

	reader, err := spi.NewReader(content.Reader.Name)
	if err != nil {
		return err
	}
	defer reader.Close()

	writer, err := spi.NewWriter(content.Writer.Name)
	if err != nil {
		return err
	}
	defer writer.Close()

	if err := reader.Init(content.Reader.Parameter); err != nil {
		return fmt.Errorf("init reader %s: %w", content.Reader.Name, err)
	}
	if err := writer.Init(content.Writer.Parameter, jobID); err != nil {
		return fmt.Errorf("init writer %s: %w", content.Writer.Name, err)
	}
	if _, err := transformer.NewChain(content.Transformer); err != nil {
		return fmt.Errorf("init transformer: %w", err)
	}
	return nil
}

// DryRun initializes reader/writer and executes Reader.Plan to display the
// resolved schema and split plan without calling Writer.Prepare or transferring data.
func DryRun(cfg *config.JobConfig, jobID string) (*DryRunResult, error) {
	if len(cfg.Job.Content) == 0 {
		return nil, fmt.Errorf("job.content must not be empty")
	}
	if jobID == "" {
		jobID = "dry-run"
	}
	content := cfg.Job.Content[0]
	concurrency := cfg.Job.Setting.Speed.Channel
	if concurrency <= 0 {
		concurrency = 1
	}

	reader, err := spi.NewReader(content.Reader.Name)
	if err != nil {
		return nil, err
	}
	defer reader.Close()

	writer, err := spi.NewWriter(content.Writer.Name)
	if err != nil {
		return nil, err
	}
	defer writer.Close()

	if err := reader.Init(content.Reader.Parameter); err != nil {
		return nil, fmt.Errorf("init reader %s: %w", content.Reader.Name, err)
	}
	if err := writer.Init(content.Writer.Parameter, jobID); err != nil {
		return nil, fmt.Errorf("init writer %s: %w", content.Writer.Name, err)
	}

	splits, err := reader.Plan(concurrency)
	if err != nil {
		return nil, fmt.Errorf("plan reader splits: %w", err)
	}

	return &DryRunResult{
		ReaderName: content.Reader.Name,
		WriterName: content.Writer.Name,
		Channel:    concurrency,
		Schema:     reader.Schema(),
		Splits:     splits,
	}, nil
}

type errorTracker struct {
	limit    config.ErrorLimitSpec
	tolerant bool
	failed   atomic.Int64
}

func newErrorTracker(el config.ErrorLimitSpec) *errorTracker {
	// Default is strict Fail-Fast; tolerance is only active when explicitly
	// configured with record > 0 or percentage > 0.
	tolerant := (el.Record != nil && *el.Record > 0) || (el.Percentage != nil && *el.Percentage > 0)
	return &errorTracker{
		limit:    el,
		tolerant: tolerant,
	}
}

func (et *errorTracker) recordFailure(batchRows int, err error) error {
	if !et.tolerant {
		return err
	}
	n := int64(batchRows)
	var dirtyErr spi.DirtyRecordError
	if errors.As(err, &dirtyErr) {
		n = dirtyErr.FailedRows()
	}
	if n <= 0 {
		n = 1
	}
	totalFailed := et.failed.Add(n)
	if et.limit.Record != nil && *et.limit.Record >= 0 && totalFailed > *et.limit.Record {
		return fmt.Errorf("dirty record count %d exceeds errorLimit.record %d (last error: %w)", totalFailed, *et.limit.Record, err)
	}
	return nil
}

func (et *errorTracker) checkFinalPercentage(successRows int64) error {
	if et.limit.Percentage == nil || *et.limit.Percentage <= 0 {
		return nil
	}
	failed := et.failed.Load()
	if failed == 0 {
		return nil
	}
	total := successRows + failed
	if total <= 0 {
		return nil
	}
	ratio := float64(failed) / float64(total)
	if ratio > *et.limit.Percentage {
		return fmt.Errorf("dirty record percentage %.4f (%d/%d) exceeds errorLimit.percentage %.4f", ratio, failed, total, *et.limit.Percentage)
	}
	return nil
}

type runCounters struct {
	totalRows       atomic.Int64
	totalBytes      atomic.Int64
	completedSplits atomic.Int64
}

// Run executes a single offline batch job using bounded columnar batches,
// dynamic split scheduling (work stealing), and split-level checkpointing.
func Run(ctx context.Context, cfg *config.JobConfig, opts Options) (*Stats, error) {
	start := time.Now()
	if len(cfg.Job.Content) == 0 {
		return nil, fmt.Errorf("job.content must not be empty")
	}
	content := cfg.Job.Content[0]
	concurrency := cfg.Job.Setting.Speed.Channel
	if concurrency <= 0 {
		concurrency = 1
	}
	if opts.BatchSize <= 0 {
		opts.BatchSize = 4096
	}
	if opts.MaxMemoryMB <= 0 {
		if cfg.MaxMemoryMB > 0 {
			opts.MaxMemoryMB = cfg.MaxMemoryMB
		} else {
			opts.MaxMemoryMB = 64
		}
	}
	if opts.JobID == "" {
		opts.JobID = fmt.Sprintf("job-%d", start.UnixNano())
	}
	logOut := opts.LogWriter
	if logOut == nil {
		logOut = os.Stderr
	}
	logger := newJobLogger(logOut, opts.Quiet)
	logger.PrintBanner(opts.Version)
	logger.PrintRedactedJob(config.RedactedJSON(cfg))
	logger.Info("main", "JobContainer", "The jobContainer begins to process the job.")

	reportInterval := opts.ReportInterval
	if reportInterval == 0 && cfg.ReportInterval > 0 {
		reportInterval = time.Duration(cfg.ReportInterval) * time.Millisecond
	}

	reader, err := spi.NewReader(content.Reader.Name)
	if err != nil {
		return nil, err
	}
	defer reader.Close()

	writer, err := spi.NewWriter(content.Writer.Name)
	if err != nil {
		return nil, err
	}
	defer writer.Close()

	if err := reader.Init(content.Reader.Parameter); err != nil {
		return nil, fmt.Errorf("init reader %s: %w", content.Reader.Name, err)
	}
	logger.Info("job-0", "JobContainer", "The Reader.Job [%s] initialized.", content.Reader.Name)

	if err := writer.Init(content.Writer.Parameter, opts.JobID); err != nil {
		return nil, fmt.Errorf("init writer %s: %w", content.Writer.Name, err)
	}
	logger.Info("job-0", "JobContainer", "The Writer.Job [%s] initialized.", content.Writer.Name)

	txChain, err := transformer.NewChain(content.Transformer)
	if err != nil {
		return nil, fmt.Errorf("init transformer: %w", err)
	}

	schema := reader.Schema()
	splits, err := reader.Plan(concurrency)
	if err != nil {
		return nil, fmt.Errorf("plan reader splits: %w", err)
	}
	logger.Info("job-0", "JobContainer", "Job set Channel-Number to %d channel(s).", concurrency)
	logger.Info("job-0", "JobContainer", "The Reader.Job [%s] is divided into [%d] split(s).", content.Reader.Name, len(splits))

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

	// If resuming a job whose CommitJob already succeeded, return idempotently
	// without re-running Writer.Prepare (which might truncate committed outputs).
	if resumed && store.IsJobCommitted() {
		logger.Info("job-0", "JobContainer", "Job [%s] already committed in checkpoint; skipping execution.", opts.JobID)
		end := time.Now()
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		stats := &Stats{
			StartTime:       start,
			EndTime:         end,
			Duration:        end.Sub(start),
			TotalSplits:     len(splits),
			SkippedSplits:   len(splits),
			ExecutedSplits:  0,
			HeapAllocMB:     float64(mem.HeapAlloc) / (1024 * 1024),
			SysMemMB:        float64(mem.Sys) / (1024 * 1024),
			NumGC:           mem.NumGC,
			ResumedFromDisk: true,
		}
		logger.PrintSummary(stats)
		return stats, nil
	}

	logger.Info("job-0", "JobContainer", "The Writer.Job [%s] perform prepare work.", content.Writer.Name)
	if err := writer.Prepare(ctx, schema); err != nil {
		return nil, fmt.Errorf("prepare writer %s: %w", content.Writer.Name, err)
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
	limiter := newSpeedLimiter(cfg.Job.Setting.Speed.Byte, cfg.Job.Setting.Speed.Record)
	errTracker := newErrorTracker(cfg.Job.Setting.ErrorLimit)

	if cfg.Job.Setting.Speed.Byte > 0 {
		logger.Info("taskGroup-0", "Channel", "The Channel set byte_speed_limit to %d bytes/s.", cfg.Job.Setting.Speed.Byte)
	} else {
		logger.Info("taskGroup-0", "Channel", "The Channel set byte_speed_limit to -1, No bps activated.")
	}
	if cfg.Job.Setting.Speed.Record > 0 {
		logger.Info("taskGroup-0", "Channel", "The Channel set record_speed_limit to %d records/s.", cfg.Job.Setting.Speed.Record)
	} else {
		logger.Info("taskGroup-0", "Channel", "The Channel set record_speed_limit to -1, No tps activated.")
	}

	// Shared dynamic split queue: workers claim splits as they become free.
	splitQueue := make(chan spi.Split, len(pendingRecords))
	for _, rec := range pendingRecords {
		splitQueue <- spi.Split{ID: rec.ID, Payload: rec.Payload}
	}
	close(splitQueue)

	workerCount := concurrency
	if len(pendingRecords) < workerCount {
		workerCount = len(pendingRecords)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
		counters runCounters
	)
	skippedSplits := len(splits) - len(pendingRecords)
	counters.completedSplits.Store(int64(skippedSplits))

	setErr := func(e error) {
		if e == nil {
			return
		}
		errOnce.Do(func() {
			firstErr = e
			cancel()
		})
	}

	var reportStop chan struct{}
	var reportWg sync.WaitGroup
	if reportInterval > 0 {
		reportStop = make(chan struct{})
		reportWg.Add(1)
		go func() {
			defer reportWg.Done()
			ticker := time.NewTicker(reportInterval)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					elapsed := time.Since(start).Seconds()
					if elapsed <= 0 {
						elapsed = 1e-9
					}
					rows := counters.totalRows.Load()
					bytes := counters.totalBytes.Load()
					failed := errTracker.failed.Load()
					doneSplits := counters.completedSplits.Load()
					pct := 0.0
					if len(splits) > 0 {
						pct = float64(doneSplits) * 100.0 / float64(len(splits))
					}
					logger.Info("job-0", "StandAloneJobContainerCommunicator",
						"Total %d records, %d bytes | Speed %.2fMB/s, %.0f records/s | Error %d records | Splits %d/%d | Percentage %.2f%%",
						rows, bytes,
						float64(bytes)/(1024*1024)/elapsed,
						float64(rows)/elapsed,
						failed,
						doneSplits, len(splits),
						pct,
					)
				case <-reportStop:
					return
				case <-runCtx.Done():
					return
				}
			}
		}()
	}

	logger.Info("taskGroup-0", "TaskGroupContainer", "The taskGroupId=[0] started [%d] channels for [%d] pending splits.", workerCount, len(pendingRecords))

	for range workerCount {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for sp := range splitQueue {
				if runCtx.Err() != nil {
					return
				}
				rows, bytes, err := executeSplit(runCtx, sp, reader, writer, pool, limiter, errTracker, txChain, &counters)
				if err != nil {
					setErr(fmt.Errorf("split %s failed: %w", sp.ID, err))
					return
				}
				if err := store.MarkCommitted(sp.ID, rows, bytes); err != nil {
					setErr(fmt.Errorf("checkpoint split %s: %w", sp.ID, err))
					return
				}
				counters.completedSplits.Add(1)
			}
		}()
	}

	wg.Wait()
	if reportStop != nil {
		close(reportStop)
		reportWg.Wait()
	}

	if firstErr != nil {
		logger.Error("job-0", "JobContainer", "Job failed: %v", firstErr)
		return nil, firstErr
	}
	logger.Info("job-0", "AbstractScheduler", "The scheduler has completed all splits.")

	rows := counters.totalRows.Load()
	bytes := counters.totalBytes.Load()
	if err := errTracker.checkFinalPercentage(rows); err != nil {
		logger.Error("job-0", "JobContainer", "Job failed: %v", err)
		return nil, err
	}

	logger.Info("job-0", "JobContainer", "The Writer.Job [%s] perform post work.", content.Writer.Name)
	if err := writer.CommitJob(ctx, allSplitIDs); err != nil {
		return nil, fmt.Errorf("commit job: %w", err)
	}
	if err := store.MarkJobCommitted(); err != nil {
		return nil, fmt.Errorf("checkpoint commit job: %w", err)
	}

	end := time.Now()
	elapsed := end.Sub(start)
	secs := elapsed.Seconds()
	if secs <= 0 {
		secs = 1e-9
	}

	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)

	stats := &Stats{
		StartTime:       start,
		EndTime:         end,
		Duration:        elapsed,
		TotalSplits:     len(splits),
		SkippedSplits:   skippedSplits,
		ExecutedSplits:  len(pendingRecords),
		TotalRows:       rows,
		FailedRows:      errTracker.failed.Load(),
		TotalBytes:      bytes,
		RowsPerSec:      float64(rows) / secs,
		MBPerSec:        float64(bytes) / (1024 * 1024) / secs,
		HeapAllocMB:     float64(mem.HeapAlloc) / (1024 * 1024),
		SysMemMB:        float64(mem.Sys) / (1024 * 1024),
		NumGC:           mem.NumGC,
		ResumedFromDisk: resumed,
	}
	logger.PrintSummary(stats)
	return stats, nil
}

// executeSplit runs a Reader->Writer pipeline for one split with a bounded
// handoff channel so memory stays strictly capped and batches return to the pool.
func executeSplit(
	ctx context.Context,
	sp spi.Split,
	reader spi.Reader,
	writer spi.Writer,
	pool *columnar.BoundedPool,
	limiter *speedLimiter,
	errTracker *errorTracker,
	txChain *transformer.Chain,
	counters *runCounters,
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
			if txChain != nil {
				transformed, err := txChain.Apply(ctx, batch, pool)
				if err != nil {
					writeErr = err
				} else {
					batch = transformed
				}
			}
		}
		if writeErr == nil && batch.NumRows > 0 {
			bRows := int64(batch.NumRows)
			bBytes := batch.Bytes
			if err := limiter.Wait(ctx, bRows, bBytes); err != nil {
				writeErr = err
			} else if err := sw.WriteBatch(ctx, batch); err != nil {
				if limitErr := errTracker.recordFailure(batch.NumRows, err); limitErr != nil {
					writeErr = limitErr
				}
			} else {
				rows += bRows
				bytes += bBytes
				counters.totalRows.Add(bRows)
				counters.totalBytes.Add(bBytes)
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
