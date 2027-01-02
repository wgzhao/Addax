package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wgzhao/addax/internal/checkpoint"
	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/config"
	"github.com/wgzhao/addax/internal/exitcode"
	"github.com/wgzhao/addax/internal/spi"
	"github.com/wgzhao/addax/internal/transformer"
)

type Options struct {
	JobID            string
	JobName          string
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
	LogFilePath    string
	LogLevel       LogLevel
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
	WaitWriterTime  time.Duration
	WaitReaderTime  time.Duration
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
	ch              chan<- *columnar.Batch
	waitWriterNanos *atomic.Int64
}

func (s channelSink) Send(ctx context.Context, batch *columnar.Batch) error {
	select {
	case s.ch <- batch:
		return nil
	default:
	}
	// Only pay for time.Now() when the reader actually blocks on backpressure.
	waitStart := time.Now()
	select {
	case s.ch <- batch:
		if s.waitWriterNanos != nil {
			s.waitWriterNanos.Add(time.Since(waitStart).Nanoseconds())
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Check validates that the configured reader and writer plugins exist and
// initialize cleanly without executing Prepare, Plan, or data transfer.
func Check(cfg *config.JobConfig, jobID string) error {
	if len(cfg.Job.Content) == 0 {
		return exitcode.Wrap(exitcode.ConfigError, fmt.Errorf("job.content must not be empty"))
	}
	if jobID == "" {
		jobID = "check"
	}
	content := cfg.Job.Content[0]

	reader, err := spi.NewReader(content.Reader.Name)
	if err != nil {
		return exitcode.Wrap(exitcode.PluginNotFound, err)
	}
	defer reader.Close()

	writer, err := spi.NewWriter(content.Writer.Name)
	if err != nil {
		return exitcode.Wrap(exitcode.PluginNotFound, err)
	}
	defer writer.Close()

	if err := reader.Init(content.Reader.Parameter); err != nil {
		return wrapSchemaOrCause(fmt.Errorf("init reader %s: %w", content.Reader.Name, err), exitcode.SourceSchemaError)
	}
	if err := writer.Init(content.Writer.Parameter, jobID); err != nil {
		return wrapSchemaOrCause(fmt.Errorf("init writer %s: %w", content.Writer.Name, err), exitcode.TargetSchemaError)
	}
	if _, err := transformer.NewChain(content.Transformer); err != nil {
		return exitcode.Wrap(exitcode.ConfigError, fmt.Errorf("init transformer: %w", err))
	}
	return nil
}

// DryRun initializes reader/writer and executes Reader.Plan to display the
// resolved schema and split plan without calling Writer.Prepare or transferring data.
func DryRun(cfg *config.JobConfig, jobID string) (*DryRunResult, error) {
	if len(cfg.Job.Content) == 0 {
		return nil, exitcode.Wrap(exitcode.ConfigError, fmt.Errorf("job.content must not be empty"))
	}
	if jobID == "" {
		jobID = "dry-run"
	}
	content := cfg.Job.Content[0]
	concurrency := cfg.Job.Setting.Parallelism
	if concurrency <= 0 {
		concurrency = 1
	}

	reader, err := spi.NewReader(content.Reader.Name)
	if err != nil {
		return nil, exitcode.Wrap(exitcode.PluginNotFound, err)
	}
	defer reader.Close()

	writer, err := spi.NewWriter(content.Writer.Name)
	if err != nil {
		return nil, exitcode.Wrap(exitcode.PluginNotFound, err)
	}
	defer writer.Close()

	if err := reader.Init(content.Reader.Parameter); err != nil {
		return nil, wrapSchemaOrCause(fmt.Errorf("init reader %s: %w", content.Reader.Name, err), exitcode.SourceSchemaError)
	}
	if err := writer.Init(content.Writer.Parameter, jobID); err != nil {
		return nil, wrapSchemaOrCause(fmt.Errorf("init writer %s: %w", content.Writer.Name, err), exitcode.TargetSchemaError)
	}

	splits, err := reader.Plan(concurrency)
	if err != nil {
		e := fmt.Errorf("plan reader splits: %w", err)
		return nil, exitcode.Wrap(exitcode.Classify(e, exitcode.PartitionError), e)
	}

	return &DryRunResult{
		ReaderName: content.Reader.Name,
		WriterName: content.Writer.Name,
		Channel:    concurrency,
		Schema:     reader.Schema(),
		Splits:     splits,
	}, nil
}

// maxDirtyWarnLogs caps per-job WARN messages for tolerated dirty records so
// high-volume dirty runs do not flood stderr or log files.
const maxDirtyWarnLogs int64 = 20

type errorTracker struct {
	limit    config.ErrorLimitSpec
	tolerant bool
	failed   atomic.Int64
	warned   atomic.Int64
	logger   *jobLogger
}

func newErrorTracker(el config.ErrorLimitSpec, logger *jobLogger) *errorTracker {
	// Default is strict Fail-Fast; tolerance is only active when explicitly
	// configured with record > 0 or percentage > 0.
	tolerant := (el.Record != nil && *el.Record > 0) || (el.Percentage != nil && *el.Percentage > 0)
	return &errorTracker{
		limit:    el,
		tolerant: tolerant,
		logger:   logger,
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
	if et.logger != nil {
		if count := et.warned.Add(1); count <= maxDirtyWarnLogs {
			if count == maxDirtyWarnLogs {
				et.logger.Warn("engine", "tolerated dirty record(s): failed=%d totalFailed=%d err=%v (further dirty record warnings suppressed)", n, totalFailed, err)
			} else {
				et.logger.Warn("engine", "tolerated dirty record(s): failed=%d totalFailed=%d err=%v", n, totalFailed, err)
			}
		}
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
	waitWriterNanos atomic.Int64
	waitReaderNanos atomic.Int64
}

// minGoMemoryLimitBytes prevents pathologically low soft limits from causing GC thrashing.
const minGoMemoryLimitBytes int64 = 16 << 20

// applyMemoryLimit wires maxMemoryMB into Go's runtime soft memory limit unless
// the user explicitly configured GOMEMLIMIT. It returns a restore function so
// embedded callers and tests do not leak global runtime state.
func applyMemoryLimit(maxMemoryMB int) func() {
	if maxMemoryMB <= 0 {
		return func() {}
	}
	if v, ok := os.LookupEnv("GOMEMLIMIT"); ok && strings.TrimSpace(v) != "" {
		return func() {}
	}
	limitBytes := int64(maxMemoryMB) << 20
	if limitBytes < minGoMemoryLimitBytes {
		limitBytes = minGoMemoryLimitBytes
	}
	prev := debug.SetMemoryLimit(limitBytes)
	return func() {
		debug.SetMemoryLimit(prev)
	}
}

// estimateBatchKB approximates the memory footprint (in KiB) of one columnar
// batch from its schema and batchSize, rounded up with a 64 KiB floor.
func estimateBatchKB(schema *columnar.Schema, batchSize int) int {
	if batchSize <= 0 {
		batchSize = 1
	}
	var bytesPerRow int64
	if schema != nil {
		for _, f := range schema.Fields {
			switch f.Type {
			case columnar.TypeLong, columnar.TypeDouble, columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
				bytesPerRow += 8
			case columnar.TypeBool:
				bytesPerRow += 1
			case columnar.TypeString, columnar.TypeBytes:
				bytesPerRow += 64
			default:
				bytesPerRow += 8
			}
		}
	}
	if bytesPerRow == 0 {
		bytesPerRow = 64
	}
	totalBytes := bytesPerRow * int64(batchSize)
	kb := int((totalBytes + 1023) / 1024)
	if kb < 64 {
		return 64
	}
	return kb
}

func calcPoolSlots(schema *columnar.Schema, concurrency, batchSize, maxMemoryMB int, hasTransformer bool) int {
	poolSlots := concurrency * 4
	if maxMemoryMB <= 0 {
		return max(poolSlots, 2)
	}
	estBatchKB := estimateBatchKB(schema, batchSize)
	maxSlots := (maxMemoryMB * 1024) / estBatchKB
	minSlots := 2
	if hasTransformer {
		// txChain.Apply acquires an output batch while still holding the input batch,
		// so keep at least the historical concurrency*2 floor to avoid starving writers.
		minSlots = max(concurrency*2, 2)
	}
	if maxSlots < minSlots {
		maxSlots = minSlots
	}
	if poolSlots > maxSlots {
		poolSlots = maxSlots
	}
	return max(poolSlots, 2)
}

// Run executes a single offline batch job using bounded columnar batches,
// dynamic split scheduling (work stealing), and split-level checkpointing.
func Run(ctx context.Context, cfg *config.JobConfig, opts Options) (*Stats, error) {
	start := time.Now()
	if len(cfg.Job.Content) == 0 {
		return nil, fmt.Errorf("job.content must not be empty")
	}
	content := cfg.Job.Content[0]
	concurrency := cfg.Job.Setting.Parallelism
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
	restoreMemLimit := applyMemoryLimit(opts.MaxMemoryMB)
	defer restoreMemLimit()
	if opts.JobID == "" {
		opts.JobID = fmt.Sprintf("job-%d", start.UnixNano())
	}
	logOut := opts.LogWriter
	if logOut == nil {
		logOut = os.Stderr
	}
	logger := newJobLogger(logOut, opts.LogLevel, opts.Quiet)
	logger.PrintBanner(opts.Version)
	logger.PrintRedactedJob(config.RedactedJSON(cfg))
	if opts.LogFilePath != "" {
		logger.Debug("log", "writing job log to %s", opts.LogFilePath)
	}
	logger.Debug("env", "os=%s/%s cpus=%d gomaxprocs=%d go=%s",
		runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.GOMAXPROCS(0), runtime.Version())
	if cfg.CoreConfigPath != "" {
		parallelism := 0
		if cfg.Core != nil {
			parallelism = cfg.Core.Parallelism
		}
		logger.Debug("config", "loaded core config %s (parallelism=%d reportInterval=%dms)",
			cfg.CoreConfigPath, parallelism, cfg.ReportInterval)
	}
	logger.Info("engine", "starting job=%s reader=%s writer=%s parallelism=%d batchSize=%d maxMemory=%dMB",
		opts.JobID, content.Reader.Name, content.Writer.Name, concurrency, opts.BatchSize, opts.MaxMemoryMB)

	reportInterval := opts.ReportInterval
	if reportInterval == 0 && cfg.ReportInterval > 0 {
		reportInterval = time.Duration(cfg.ReportInterval) * time.Millisecond
	}

	readerInitStart := time.Now()
	reader, err := spi.NewReader(content.Reader.Name)
	if err != nil {
		return nil, exitcode.Wrap(exitcode.PluginNotFound, err)
	}
	defer reader.Close()

	writerInitStart := time.Now()
	writer, err := spi.NewWriter(content.Writer.Name)
	if err != nil {
		return nil, exitcode.Wrap(exitcode.PluginNotFound, err)
	}
	defer writer.Close()

	if la, ok := reader.(spi.LogAware); ok {
		la.SetLogger(logger)
	}
	if la, ok := writer.(spi.LogAware); ok {
		la.SetLogger(logger)
	}

	if err := reader.Init(content.Reader.Parameter); err != nil {
		return nil, wrapSchemaOrCause(fmt.Errorf("init reader %s: %w", content.Reader.Name, err), exitcode.SourceSchemaError)
	}
	if err := writer.Init(content.Writer.Parameter, opts.JobID); err != nil {
		return nil, wrapSchemaOrCause(fmt.Errorf("init writer %s: %w", content.Writer.Name, err), exitcode.TargetSchemaError)
	}
	// Mirror Java JobContainer's "perform prepare work" milestone logs so a
	// plain INFO run shows how long plugin initialization/probing took.
	logger.Info("reader", "%s reader initialized in %s", content.Reader.Name, time.Since(readerInitStart).Round(time.Millisecond))
	logger.Info("writer", "%s writer initialized in %s", content.Writer.Name, time.Since(writerInitStart).Round(time.Millisecond))

	txChain, err := transformer.NewChain(content.Transformer)
	if err != nil {
		return nil, exitcode.Wrap(exitcode.ConfigError, fmt.Errorf("init transformer: %w", err))
	}
	if len(content.Transformer) > 0 {
		logger.Info("engine", "enabled %d built-in transformer(s)", len(content.Transformer))
	}

	schema := reader.Schema()
	splits, err := reader.Plan(concurrency)
	if err != nil {
		e := fmt.Errorf("plan reader splits: %w", err)
		return nil, exitcode.Wrap(exitcode.Classify(e, exitcode.PartitionError), e)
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
		return nil, exitcode.Wrap(exitcode.CheckpointError, err)
	}

	// If resuming a job whose CommitJob already succeeded, return idempotently
	// without re-running Writer.Prepare (which might truncate committed outputs).
	if resumed && store.IsJobCommitted() {
		logger.Info("checkpoint", "job=%s already committed; skipping execution (%d splits)", opts.JobID, len(splits))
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

	workerCount := min(concurrency, len(pendingRecords))
	logger.Info("plan", "columns=%d splits=%d pending=%d workers=%d skipped=%d resumed=%v",
		len(schema.Fields), len(splits), len(pendingRecords), workerCount, len(splits)-len(pendingRecords), resumed)
	if logger.Enabled(LevelDebug) {
		colDescs := make([]string, len(schema.Fields))
		for i, f := range schema.Fields {
			colDescs[i] = fmt.Sprintf("[%d]%s:%s", i, f.Name, f.Type.String())
		}
		logger.Debug("schema", "%s", strings.Join(colDescs, ", "))
		for i, sp := range splits {
			logger.Debug("plan", "split[%d] id=%s payload=%s", i, sp.ID, string(sp.Payload))
		}
	}

	prepStart := time.Now()
	if err := writer.Prepare(ctx, schema); err != nil {
		return nil, wrapSchemaOrCause(fmt.Errorf("prepare writer %s: %w", content.Writer.Name, err), exitcode.TargetSchemaError)
	}
	logger.Info("writer", "%s writer prepared in %s", content.Writer.Name, time.Since(prepStart).Round(time.Millisecond))

	// Size the bounded batch pool from schema width, concurrency, and MaxMemoryMB cap.
	poolSlots := calcPoolSlots(schema, concurrency, opts.BatchSize, opts.MaxMemoryMB, txChain != nil)
	pool := columnar.NewBoundedPool(schema, poolSlots, opts.BatchSize)
	logger.Debug("engine", "initialized poolSlots=%d batchSize=%d maxMemory=%dMB workers=%d",
		poolSlots, opts.BatchSize, opts.MaxMemoryMB, min(concurrency, len(pendingRecords)))
	limiter := newSpeedLimiter(cfg.Job.Setting.RateLimit.BytesPerSec, cfg.Job.Setting.RateLimit.RowsPerSec)
	errTracker := newErrorTracker(cfg.Job.Setting.ErrorLimit, logger)

	if cfg.Job.Setting.RateLimit.BytesPerSec > 0 || cfg.Job.Setting.RateLimit.RowsPerSec > 0 {
		logger.Info("engine", "rate limit active: byte=%d/s record=%d/s",
			cfg.Job.Setting.RateLimit.BytesPerSec, cfg.Job.Setting.RateLimit.RowsPerSec)
	} else {
		// Java Channel always announces the speed-limit state at INFO; keep the
		// same visibility so operators can confirm throttling is off at a glance.
		logger.Info("engine", "rate limit inactive: byte=unlimited record=unlimited")
	}

	// Shared dynamic split queue: workers claim splits as they become free.
	splitQueue := make(chan spi.Split, len(pendingRecords))
	for _, rec := range pendingRecords {
		splitQueue <- spi.Split{ID: rec.ID, Payload: rec.Payload}
	}
	close(splitQueue)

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
					waitWriter := time.Duration(counters.waitWriterNanos.Load()).Seconds()
					waitReader := time.Duration(counters.waitReaderNanos.Load()).Seconds()
					logger.Info("progress",
						"splits=%d/%d (%.1f%%) | rows=%d (failed=%d) | %.2f MB | %.0f rec/s | %.2f MB/s | waitWriter=%.3fs | waitReader=%.3fs",
						doneSplits, len(splits), pct,
						rows, failed,
						float64(bytes)/(1024*1024),
						float64(rows)/elapsed,
						float64(bytes)/(1024*1024)/elapsed,
						waitWriter, waitReader,
					)
				case <-reportStop:
					return
				case <-runCtx.Done():
					return
				}
			}
		}()
	}

	for range workerCount {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for sp := range splitQueue {
				if runCtx.Err() != nil {
					return
				}
				splitStart := time.Now()
				logger.Debug("split", "starting split=%s", sp.ID)
				rows, bytes, err := executeSplit(runCtx, sp, reader, writer, pool, limiter, errTracker, txChain, &counters)
				if err != nil {
					// Surface every split failure explicitly instead of letting
					// later splits silently vanish after context cancellation.
					logger.Error("split", "split=%s failed after %s: %v",
						sp.ID, time.Since(splitStart).Round(time.Millisecond), err)
					setErr(fmt.Errorf("split %s failed: %w", sp.ID, err))
					return
				}
				logger.Debug("split", "finished split=%s rows=%d bytes=%d took=%s",
					sp.ID, rows, bytes, time.Since(splitStart).Round(time.Millisecond))
				if err := store.MarkCommitted(sp.ID, rows, bytes); err != nil {
					setErr(exitcode.Wrap(exitcode.CheckpointError, fmt.Errorf("checkpoint split %s: %w", sp.ID, err)))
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
		logger.Error("engine", "job failed: %v", firstErr)
		return nil, exitcode.Wrap(exitcode.Classify(firstErr, exitcode.ExecutionError), firstErr)
	}

	rows := counters.totalRows.Load()
	bytes := counters.totalBytes.Load()
	if err := errTracker.checkFinalPercentage(rows); err != nil {
		logger.Error("engine", "job failed: %v", err)
		return nil, exitcode.Wrap(exitcode.DataError, err)
	}

	// Java's AbstractScheduler logs "The scheduler has completed all tasks"
	// before post-processing; keep the same milestone visibility here.
	logger.Info("engine", "all %d split(s) completed (executed=%d skipped=%d) in %s",
		len(splits), len(pendingRecords), skippedSplits, time.Since(start).Round(time.Millisecond))

	commitStart := time.Now()
	if err := writer.CommitJob(ctx, allSplitIDs); err != nil {
		e := fmt.Errorf("commit job: %w", err)
		return nil, exitcode.Wrap(exitcode.Classify(e, exitcode.ExecutionError), e)
	}
	logger.Info("writer", "%s writer committed in %s", content.Writer.Name, time.Since(commitStart).Round(time.Millisecond))
	if err := store.MarkJobCommitted(); err != nil {
		return nil, exitcode.Wrap(exitcode.CheckpointError, fmt.Errorf("checkpoint commit job: %w", err))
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
		WaitWriterTime:  time.Duration(counters.waitWriterNanos.Load()),
		WaitReaderTime:  time.Duration(counters.waitReaderNanos.Load()),
		HeapAllocMB:     float64(mem.HeapAlloc) / (1024 * 1024),
		SysMemMB:        float64(mem.Sys) / (1024 * 1024),
		NumGC:           mem.NumGC,
		ResumedFromDisk: resumed,
	}
	reportJobStatistics(ctx, cfg, opts, stats, logger)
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
		readErrCh <- reader.ReadSplit(ctx, sp, pool, channelSink{
			ch:              batchCh,
			waitWriterNanos: &counters.waitWriterNanos,
		})
	}()

	var (
		rows     int64
		bytes    int64
		writeErr error
	)

	for {
		var batch *columnar.Batch
		var ok bool
		select {
		case batch, ok = <-batchCh:
		default:
			// Only pay for time.Now() when the writer actually waits for a batch.
			waitStart := time.Now()
			batch, ok = <-batchCh
			counters.waitReaderNanos.Add(time.Since(waitStart).Nanoseconds())
		}
		if !ok {
			break
		}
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

func wrapSchemaOrCause(err error, schemaCode int) error {
	if err == nil {
		return nil
	}
	code := exitcode.Classify(err, exitcode.ExecutionError)
	if code == exitcode.ExecutionError {
		lower := strings.ToLower(err.Error())
		if strings.Contains(lower, "does not exist") ||
			strings.Contains(lower, "no such table") ||
			strings.Contains(lower, "no such column") ||
			strings.Contains(lower, "unknown column") ||
			strings.Contains(lower, "table ") ||
			strings.Contains(lower, "column ") ||
			strings.Contains(lower, "schema") ||
			strings.Contains(lower, "ddl") {
			code = schemaCode
		}
	}
	return exitcode.Wrap(code, err)
}
