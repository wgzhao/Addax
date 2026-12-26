package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/wgzhao/addax/go-engine/internal/config"
	"github.com/wgzhao/addax/go-engine/internal/engine"

	// Register built-in plugins.
	_ "github.com/wgzhao/addax/go-engine/internal/plugins/mysql"
	_ "github.com/wgzhao/addax/go-engine/internal/plugins/postgresql"
	_ "github.com/wgzhao/addax/go-engine/internal/plugins/streamreader"
	_ "github.com/wgzhao/addax/go-engine/internal/plugins/streamwriter"
	_ "github.com/wgzhao/addax/go-engine/internal/plugins/txtfilewriter"
)

func main() {
	var (
		jobID      = flag.String("job-id", "", "deterministic job id for checkpoint/resume")
		stateDir   = flag.String("state-dir", "", "directory to persist split-level checkpoint state")
		resume     = flag.Bool("resume", false, "resume from existing checkpoint state for --job-id")
		batchSize  = flag.Int("batch-size", 4096, "rows per columnar batch")
		maxMemMB   = flag.Int("max-memory", 64, "soft/bounded batch pool memory cap in MB")
		channelOvr = flag.Int("channel", 0, "override job.setting.speed.channel if > 0")
	)
	flag.Parse()

	if flag.NArg() < 1 {
		fmt.Fprintf(os.Stderr, "Usage: addax-go [flags] <job.json>\n")
		flag.PrintDefaults()
		os.Exit(2)
	}

	jobPath := flag.Arg(0)
	cfg, err := config.LoadFile(jobPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "ERROR: %v\n", err)
		os.Exit(1)
	}
	if *channelOvr > 0 {
		cfg.Job.Setting.Speed.Channel = *channelOvr
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	stats, err := engine.Run(ctx, cfg, engine.Options{
		JobID:            *jobID,
		StateDir:         *stateDir,
		EnableCheckpoint: *stateDir != "" && *jobID != "",
		Resume:           *resume,
		BatchSize:        *batchSize,
		MaxMemoryMB:      *maxMemMB,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "JOB FAILED: %v\n", err)
		os.Exit(1)
	}

	printStats(stats)
}

func printStats(s *engine.Stats) {
	const timeLayout = "2006-01-02 15:04:05"
	tookStr := fmt.Sprintf("%.3fs", s.Duration.Seconds())
	bpsStr := fmt.Sprintf("%.2fMB/s", s.MBPerSec)
	rpsStr := fmt.Sprintf("%.0frec/s", s.RowsPerSec)
	memStr := fmt.Sprintf("%.2fMB/%.2fMB (gc=%d)", s.HeapAllocMB, s.SysMemMB, s.NumGC)
	splitStr := fmt.Sprintf("%d (exec=%d skip=%d)", s.TotalSplits, s.ExecutedSplits, s.SkippedSplits)

	fmt.Fprintf(os.Stderr, "\n")
	fmt.Fprintf(os.Stderr, "%-25s : %19s\n", "Job start  at", s.StartTime.Format(timeLayout))
	fmt.Fprintf(os.Stderr, "%-25s : %19s\n", "Job end    at", s.EndTime.Format(timeLayout))
	fmt.Fprintf(os.Stderr, "%-25s : %19s\n", "Job took secs", tookStr)
	fmt.Fprintf(os.Stderr, "%-25s : %19d\n", "Total   bytes", s.TotalBytes)
	fmt.Fprintf(os.Stderr, "%-25s : %19s\n", "Average   bps", bpsStr)
	fmt.Fprintf(os.Stderr, "%-25s : %19s\n", "Average   rps", rpsStr)
	fmt.Fprintf(os.Stderr, "%-25s : %19d\n", "Number of rec", s.TotalRows)
	fmt.Fprintf(os.Stderr, "%-25s : %19d\n", "Failed record", s.FailedRows)
	fmt.Fprintf(os.Stderr, "%-25s : %19s\n", "Splits", splitStr)
	fmt.Fprintf(os.Stderr, "%-25s : %19s\n", "Memory (heap/sys)", memStr)
}
