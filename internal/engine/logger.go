package engine

import (
	"fmt"
	"io"
	"sync"
	"time"
)

const addaxBanner = `
  ___      _     _            
 / _ \    | |   | |           
/ /_\ \ __| | __| | __ ___  __
|  _  |/ _` + "`" + ` |/ _` + "`" + ` |/ _` + "`" + ` \ \/ /
| | | | (_| | (_| | (_| |>  < 
\_| |_/\__,_|\__,_|\__,_/_/\_\
:: Addax version ::    (%s)`

// jobLogger formats runtime messages to match Java Addax's logback layout:
//
//	2026-12-26 16:35:01.110 [        main] INFO  Engine               - <msg>
type jobLogger struct {
	mu    sync.Mutex
	w     io.Writer
	quiet bool
}

func newJobLogger(w io.Writer, quiet bool) *jobLogger {
	return &jobLogger{w: w, quiet: quiet}
}

func (l *jobLogger) logf(thread, level, component, format string, args ...any) {
	if l == nil || l.quiet || l.w == nil {
		return
	}
	msg := fmt.Sprintf(format, args...)
	ts := time.Now().Format("2006-01-02 15:04:05.000")
	l.mu.Lock()
	defer l.mu.Unlock()
	fmt.Fprintf(l.w, "%s [%12s] %-5s %-20s - %s\n", ts, thread, level, component, msg)
}

func (l *jobLogger) Info(thread, component, format string, args ...any) {
	l.logf(thread, "INFO", component, format, args...)
}

func (l *jobLogger) Warn(thread, component, format string, args ...any) {
	l.logf(thread, "WARN", component, format, args...)
}

func (l *jobLogger) Error(thread, component, format string, args ...any) {
	l.logf(thread, "ERROR", component, format, args...)
}

func (l *jobLogger) PrintBanner(version string) {
	if version == "" {
		version = "next-dev"
	}
	l.Info("main", "Engine", addaxBanner, version)
}

func (l *jobLogger) PrintRedactedJob(redactedJSON string) {
	l.Info("main", "Engine", "\n%s\n", redactedJSON)
}

func (l *jobLogger) PrintSummary(s *Stats) {
	if l == nil || l.quiet || l.w == nil {
		return
	}
	const timeLayout = "2006-01-02 15:04:05"
	tookStr := fmt.Sprintf("%.3fs", s.Duration.Seconds())
	bpsStr := fmt.Sprintf("%.2fMB/s", s.MBPerSec)
	rpsStr := fmt.Sprintf("%.0frec/s", s.RowsPerSec)
	memStr := fmt.Sprintf("%.2fMB/%.2fMB (gc=%d)", s.HeapAllocMB, s.SysMemMB, s.NumGC)
	splitStr := fmt.Sprintf("%d (exec=%d skip=%d)", s.TotalSplits, s.ExecutedSplits, s.SkippedSplits)

	l.Info("job-0", "StandAloneJobContainerCommunicator",
		"Total %d records, %d bytes | Speed %s, %.0f records/s | Error %d records | Percentage 100.00%%",
		s.TotalRows, s.TotalBytes, bpsStr, s.RowsPerSec, s.FailedRows,
	)

	summary := fmt.Sprintf("\n"+
		"%-25s : %19s\n"+
		"%-25s : %19s\n"+
		"%-25s : %19s\n"+
		"%-25s : %19d\n"+
		"%-25s : %19s\n"+
		"%-25s : %19s\n"+
		"%-25s : %19d\n"+
		"%-25s : %19d\n"+
		"%-25s : %19s\n"+
		"%-25s : %19s",
		"Job start  at", s.StartTime.Format(timeLayout),
		"Job end    at", s.EndTime.Format(timeLayout),
		"Job took secs", tookStr,
		"Total   bytes", s.TotalBytes,
		"Average   bps", bpsStr,
		"Average   rps", rpsStr,
		"Number of rec", s.TotalRows,
		"Failed record", s.FailedRows,
		"Splits", splitStr,
		"Memory (heap/sys)", memStr,
	)
	l.Info("job-0", "JobContainer", "%s", summary)
}
