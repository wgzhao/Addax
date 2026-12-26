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

// jobLogger emits concise, timestamped runtime logs with high signal-to-noise.
type jobLogger struct {
	mu    sync.Mutex
	w     io.Writer
	quiet bool
}

func newJobLogger(w io.Writer, quiet bool) *jobLogger {
	return &jobLogger{w: w, quiet: quiet}
}

func (l *jobLogger) logf(level, component, format string, args ...any) {
	if l == nil || l.quiet || l.w == nil {
		return
	}
	msg := fmt.Sprintf(format, args...)
	ts := time.Now().Format("2006-01-02 15:04:05.000")
	l.mu.Lock()
	defer l.mu.Unlock()
	fmt.Fprintf(l.w, "%s %-5s %-10s - %s\n", ts, level, component, msg)
}

func (l *jobLogger) Info(component, format string, args ...any) {
	l.logf("INFO", component, format, args...)
}

func (l *jobLogger) Warn(component, format string, args ...any) {
	l.logf("WARN", component, format, args...)
}

func (l *jobLogger) Error(component, format string, args ...any) {
	l.logf("ERROR", component, format, args...)
}

func (l *jobLogger) PrintBanner(version string) {
	if version == "" {
		version = "next-dev"
	}
	l.Info("addax", addaxBanner, version)
}

func (l *jobLogger) PrintRedactedJob(redactedJSON string) {
	l.Info("config", "resolved job configuration (secrets masked):\n%s\n", redactedJSON)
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
	l.Info("summary", "%s", summary)
}
